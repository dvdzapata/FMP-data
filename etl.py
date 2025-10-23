#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ETL compacto y robusto: FMP -> Postgres (ejecución segura y verificación)
- .env support (FMP_API_KEY, PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD)
- Rate limiting, session with retries/backoff, save raw responses
- Mapping a columnas en minúsculas (match con tu esquema)
- INSERT ... ON CONFLICT (symbol) DO UPDATE ... (psycopg2.sql seguro)
- Verificación SELECT posterior; logs detallados (SQL, params, mismatches)
- Uso: python etl_etf_v2_final.py --symbols SPY NUAG ...
"""
from __future__ import annotations
import os
import sys
import time
import json
import logging
import argparse
import hashlib
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from decimal import Decimal, ROUND_HALF_UP, InvalidOperation
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import psycopg2
import psycopg2.extras
from psycopg2 import sql
import datetime as dt

ROOT = Path(os.getcwd())
RAW_DIR = ROOT / "logs" / "raw_responses"
RAW_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = ROOT / "etl_etf_v2_final.log"

# ---------- Logging ----------
logger = logging.getLogger("etl_etf_v2_final")
logger.setLevel(logging.DEBUG)
fh = logging.FileHandler(LOG_FILE, mode="w", encoding="utf-8")
fh.setLevel(logging.DEBUG)
formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
fh.setFormatter(formatter)
logger.addHandler(fh)
ch = logging.StreamHandler(sys.stdout)
ch.setLevel(logging.INFO)
ch.setFormatter(formatter)
logger.addHandler(ch)

# ---------- Env helpers ----------
def load_env_file():
    env_path = ROOT / ".env"
    if env_path.exists():
        logger.info("Loading .env from %s", env_path)
        with open(env_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))

def env_get(key: str, default: Optional[str] = None) -> Optional[str]:
    return os.environ.get(key, default)

# ---------- DB helpers ----------
def get_db_conn():
    cfg = {
        "host": env_get("PGHOST", "localhost"),
        "port": int(env_get("PGPORT", "5432") or 5432),
        "dbname": env_get("PGDATABASE", ""),
        "user": env_get("PGUSER", ""),
        "password": env_get("PGPASSWORD", ""),
    }
    return psycopg2.connect(**cfg)

def get_table_columns(conn, table: str) -> set:
    with conn.cursor() as cur:
        cur.execute("""
            SELECT column_name FROM information_schema.columns
            WHERE table_name = %s;
        """, (table,))
        return {r[0] for r in cur.fetchall()}

# ---------- HTTP client ----------
class RateLimiter:
    def __init__(self, rps: int = 20):
        self.min_interval = 1.0 / max(1, rps)
        self._last = 0.0
    def wait(self):
        now = time.time()
        delta = now - self._last
        if delta < self.min_interval:
            time.sleep(self.min_interval - delta)
        self._last = time.time()

def make_session(max_retries: int = 4, backoff_factor: float = 0.5) -> requests.Session:
    s = requests.Session()
    retries = Retry(total=max_retries, backoff_factor=backoff_factor,
                    status_forcelist=(429,500,502,503,504),
                    allowed_methods=frozenset(["GET"]))
    adapter = HTTPAdapter(max_retries=retries, pool_connections=10, pool_maxsize=10)
    s.mount("http://", adapter); s.mount("https://", adapter)
    s.headers.update({"User-Agent":"etl-etf-v2-final/1.0"})
    return s

def save_raw(symbol: str, kind: str, payload: Any):
    ts = dt.datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    path = RAW_DIR / f"{symbol}.{kind}.{ts}.json"
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        logger.debug("Saved raw %s for %s -> %s", kind, symbol, path)
    except Exception:
        logger.exception("Failed to save raw payload for %s %s", symbol, kind)

# ---------- API calls ----------
class FmpClient:
    def __init__(self, api_key: str, rate: RateLimiter, session: Optional[requests.Session] = None):
        self.api_key = api_key
        self.rate = rate
        self.session = session or make_session()
    def _get(self, url: str, params: dict) -> Tuple[int, Any]:
        self.rate.wait()
        try:
            r = self.session.get(url, params=params, timeout=20)
            status = r.status_code
            try:
                data = r.json()
            except Exception:
                data = {"raw": r.text}
            return status, data
        except Exception as e:
            logger.exception("HTTP error %s %s", url, e)
            return 0, {"error": str(e)}
    def get_info(self, symbol: str):
        return self._get("https://financialmodelingprep.com/stable/etf/info", {"symbol": symbol, "apikey": self.api_key})
    def get_profile(self, symbol: str):
        return self._get("https://financialmodelingprep.com/stable/profile", {"symbol": symbol, "apikey": self.api_key})
    def info_batch(self, symbols: List[str]):
        return self._get("https://financialmodelingprep.com/stable/etf/info", {"symbol": ",".join(symbols), "apikey": self.api_key})
    def profile_batch(self, symbols: List[str]):
        return self._get("https://financialmodelingprep.com/stable/profile", {"symbol": ",".join(symbols), "apikey": self.api_key})

# ---------- mapping ----------
def normalize_key_map(d: Dict[str,Any]) -> Dict[str,Any]:
    return {k.lower(): v for k,v in d.items()} if isinstance(d, dict) else {}

def map_info_to_row(id_val:int, symbol:str, info:Dict[str,Any]) -> Dict[str,Any]:
    # map to lowercase column names in DB
    return {
        "id": id_val,
        "symbol": symbol,
        "name": info.get("name") or symbol,
        "description": info.get("description"),
        "website": info.get("website"),
        "etfcompany": info.get("etfCompany") or info.get("etfcompany"),
        "expenseratio": to_decimal_safe(info.get("expenseRatio"), "0.0001"),
        "avgvolume": to_int_safe(info.get("avgVolume")),
        "nav": to_decimal_safe(info.get("nav"), "0.0001"),
        "moneda": (info.get("navCurrency") or info.get("navcurrency")),
        "holdings": to_int_safe(info.get("holdingsCount")),
        "lanzamiento": to_date_safe(info.get("inceptionDate")),
        "total_acciones_propiedad": to_int_safe(info.get("assetsUnderManagement")),
    }

def map_profile_to_row(profile:Dict[str,Any]) -> Dict[str,Any]:
    out = {
        "beta": to_decimal_safe(profile.get("beta"), "0.0001"),
        "range": profile.get("range"),
        "exchangefullname": profile.get("exchangeFullName") or profile.get("exchangefullname"),
        "exchange": profile.get("exchange"),
        "industry": profile.get("industry"),
        "sector": profile.get("sector"),
        "country": profile.get("country"),
        "image": profile.get("image"),
        "website": profile.get("website"),
    }
    if profile.get("lastDividend") is not None:
        ld = to_decimal_safe(profile.get("lastDividend"), "0.000001")
        out["lastdividend"] = ld if ld is not None else str(profile.get("lastDividend"))
    return out

def to_decimal_safe(val, quant=None):
    if val is None:
        return None
    try:
        d = Decimal(str(val))
        if quant:
            d = d.quantize(Decimal(quant), rounding=ROUND_HALF_UP)
        return d
    except (InvalidOperation, ValueError, TypeError):
        return None

def to_int_safe(val):
    if val is None:
        return None
    try:
        return int(Decimal(str(val)).to_integral_value())
    except Exception:
        return None

def to_date_safe(val):
    if val is None:
        return None
    try:
        return str(dt.date.fromisoformat(str(val)[:10]).isoformat())
    except Exception:
        return None

# ---------- verify and upsert ----------
def verify_row(cur, table: str, where: Dict[str,Any], expected: Dict[str,Any]) -> Tuple[bool, List[Tuple[str,Any,Any]]]:
    where_clause = " AND ".join([f"{k} = %s" for k in where.keys()])
    params = list(where.values())
    cur.execute(sql.SQL("SELECT * FROM {} WHERE " + where_clause).format(sql.Identifier(table)), params)
    row = cur.fetchone()
    if not row:
        return False, [("missing_row", None, expected)]
    cols = [d[0] for d in cur.description]
    db = dict(zip(cols, row))
    mismatches = []
    for k,v in expected.items():
        if k not in db:
            continue
        # compare tolerant
        dbv = db[k]
        if isinstance(v, Decimal):
            try:
                if Decimal(str(dbv)) != v:
                    mismatches.append((k, dbv, v))
            except Exception:
                mismatches.append((k, dbv, v))
        elif isinstance(v, str) and re.match(r"^\d{4}-\d{2}-\d{2}$", v):
            if str(dbv)[:10] != v:
                mismatches.append((k, dbv, v))
        else:
            if dbv is None and v is None:
                pass
            elif str(dbv) != str(v):
                mismatches.append((k, dbv, v))
    return (len(mismatches) == 0, mismatches)

def upsert_perfil(cur, table_cols:set, data:Dict[str,Any]) -> Tuple[bool,int,List[Tuple[str,Any,Any]]]:
    symbol = data.get("symbol")
    usable = {k:v for k,v in data.items() if k in table_cols}
    if not usable:
        logger.warning("%s: nothing usable to write (keys=%s)", symbol, list(data.keys()))
        return False, 0, [("no_usable", None, None)]
    cols = list(usable.keys()); vals = [usable[c] for c in cols]
    cols_sql = sql.SQL(", ").join([sql.Identifier(c) for c in cols])
    vals_sql = sql.SQL(", ").join([sql.Placeholder() for _ in cols])
    upd_cols = [c for c in cols if c not in ("id","symbol")]
    if upd_cols:
        assign = sql.SQL(", ").join([sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(c), sql.Identifier(c)) for c in upd_cols])
        q = sql.SQL("INSERT INTO etf_perfil ({cols}) VALUES ({vals}) ON CONFLICT (symbol) DO UPDATE SET {assign};").format(cols=cols_sql, vals=vals_sql, assign=assign)
    else:
        q = sql.SQL("INSERT INTO etf_perfil ({cols}) VALUES ({vals}) ON CONFLICT (symbol) DO NOTHING;").format(cols=cols_sql, vals=vals_sql)
    try:
        # log SQL preview (mogrify)
        try:
            q_text = cur.mogrify(q.as_string(cur), tuple(vals))
        except Exception:
            q_text = str(q)
        logger.debug("SQL perfil: %s", q_text)
        logger.debug("Params: %s", vals)
        cur.execute(q, vals)
        rc = cur.rowcount
        logger.info("%s: executed perfil upsert rowcount=%s", symbol, rc)
        ok, mismatches = verify_row(cur, "etf_perfil", {"symbol": symbol}, usable)
        if ok:
            logger.info("%s: perfil verification OK", symbol)
            return True, rc, []
        else:
            logger.error("%s: perfil verification FAILED mismatches=%s", symbol, mismatches)
            return False, rc, mismatches
    except Exception as e:
        logger.exception("%s: perfil upsert exception: %s", symbol, e)
        raise

def upsert_sectors(cur, table_cols:set, id_val:int, symbol:str, sectors:List[Dict[str,Any]]) -> Tuple[int,int,List[Tuple[str,Any,Any]]]:
    confirmations=[]
    if not sectors:
        return 0,0,confirmations
    norm=[]
    total=Decimal("0")
    for s in sectors:
        ind = s.get("industry")
        exp = to_decimal_safe(s.get("exposure"), "0.01")
        if ind is None or exp is None:
            logger.debug("%s: skip invalid sector %s", symbol, s)
            continue
        norm.append((ind, exp))
        total += (exp or Decimal("0"))
    if not norm:
        return 0,0,confirmations
    if total == Decimal("0"):
        logger.warning("%s: sectors sum zero -> skipping to avoid zeros", symbol)
        for ind,_ in norm:
            confirmations.append((ind,"skipped_zero",None))
        return 0,len(norm),confirmations
    if not {"id","symbol","industry","weight_percentage"}.issubset(table_cols):
        logger.warning("exposicion table missing columns")
        return 0,0,confirmations
    changed=0; skipped=0
    for ind,exp in norm:
        if exp == Decimal("0"):
            confirmations.append((ind,"skipped_zero",None)); skipped+=1; continue
        try:
            q = sql.SQL("""
                INSERT INTO etf_exposicion_industria (id, symbol, industry, weight_percentage)
                VALUES (%s,%s,%s,%s)
                ON CONFLICT (id, symbol, industry) DO UPDATE SET weight_percentage = EXCLUDED.weight_percentage;
            """)
            params = (id_val, symbol, ind, exp)
            try:
                q_text = cur.mogrify(q.as_string(cur), params)
            except Exception:
                q_text = str(q)
            logger.debug("SQL sector: %s params=%s", q_text, params)
            cur.execute(q, params)
            rc = cur.rowcount
            ok, dbv = verify_row(cur, "etf_exposicion_industria", {"id": id_val, "symbol": symbol, "industry": ind}, {"weight_percentage": exp})
            confirmations.append((ind, ok, dbv if dbv else None))
            logger.info("%s: sector upsert %s rc=%s ok=%s", symbol, ind, rc, ok)
            changed+=1
        except Exception as e:
            logger.exception("%s: sector upsert failed %s", symbol, e)
            confirmations.append((ind, False, str(e))); skipped+=1
    return changed, skipped, confirmations

# ---------- main processing ----------
def process_symbol(conn, client:FmpClient, symbol_row, table_cols_cache:set):
    symbol = symbol_row.symbol; id_val = symbol_row.id
    logger.info("Processing %s (id=%s)", symbol, id_val)
    st_info, info = client.get_info(symbol)
    save_raw(symbol, "info", info)
    if st_info != 200:
        logger.error("%s: info status %s payload=%s", symbol, st_info, info)
        return {"symbol":symbol, "ok":False, "reason":"info_failed", "status":st_info}
    st_prof, prof = client.get_profile(symbol)
    save_raw(symbol, "profile", prof)
    if st_prof != 200:
        logger.warning("%s: profile status %s; continue with empty profile", symbol, st_prof)
        prof = {}

    # Normalize if list-wrapped
    if isinstance(info, list) and info:
        info_obj = info[0]
    elif isinstance(info, dict):
        info_obj = info
    else:
        info_obj = {}

    if isinstance(prof, list) and prof:
        prof_obj = prof[0]
    elif isinstance(prof, dict):
        prof_obj = prof
    else:
        prof_obj = {}

    mapped_info = map_info_to_row(id_val, symbol, info_obj or {})
    mapped_prof = map_profile_to_row(prof_obj or {})

    # merge prefering info.website
    merged = mapped_info.copy()
    for k,v in mapped_prof.items():
        if v is not None:
            if k == "website" and merged.get("website"):
                continue
            merged[k] = v

    logger.debug("%s: merged fields %s", symbol, list(merged.keys()))
    # upsert profile
    if "etf_perfil" not in table_cols_cache:
        table_cols_cache["etf_perfil"] = get_table_columns(conn, "etf_perfil")
    if "etf_exposicion_industria" not in table_cols_cache:
        table_cols_cache["etf_exposicion_industria"] = get_table_columns(conn, "etf_exposicion_industria")
    tcols_perfil = table_cols_cache["etf_perfil"]
    tcols_expo = table_cols_cache["etf_exposicion_industria"]

    with conn.cursor() as cur:
        try:
            changed, rc, mismatches = upsert_perfil(cur, tcols_perfil, merged)
            if mismatches:
                logger.error("%s: perfil mismatches %s", symbol, mismatches)
            else:
                logger.info("%s: perfil upsert OK rc=%s changed=%s", symbol, rc, changed)
            # sectors
            sectors = info_obj.get("sectorsList") if isinstance(info_obj, dict) else None
            if sectors is not None:
                e_changed, e_skipped, e_conf = upsert_sectors(cur, tcols_expo, id_val, symbol, sectors)
                logger.info("%s: sectors upsert changed=%s skipped=%s", symbol, e_changed, e_skipped)
            # do not commit here: caller can commit per-batch
            return {"symbol":symbol,"ok":True}
        except Exception as e:
            logger.exception("%s: processing exception %s", symbol, e)
            return {"symbol":symbol,"ok":False,"reason":"processing_exception","error":str(e)}

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="*", help="Symbols to process (if omitted will process all from etf_symbols)")
    parser.add_argument("--batch-size", type=int, default=50)
    parser.add_argument("--rps", type=int, default=20)
    parser.add_argument("--force-refresh", action="store_true")
    args = parser.parse_args()

    load_env_file()
    api_key = env_get("FMP_API_KEY")
    if not api_key:
        logger.error("FMP_API_KEY missing. Set in env or .env")
        sys.exit(1)

    rate = RateLimiter(rps=args.rps)
    session = make_session()
    client = FmpClient(api_key, rate, session)

    conn = get_db_conn()
    table_cols_cache={}
    # get symbols list
    if args.symbols:
        with conn.cursor() as cur:
            rows=[]
            for s in args.symbols:
                cur.execute("SELECT id, symbol FROM etf_symbols WHERE symbol = %s;", (s,))
                r = cur.fetchone()
                if r:
                    rows.append(type("R",(object,),{"id":r[0],"symbol":r[1]})())
                else:
                    logger.error("Symbol %s not found in etf_symbols; skipping", s)
            symbols = rows
    else:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT id, symbol FROM etf_symbols WHERE symbol IS NOT NULL ORDER BY id;")
            rows = cur.fetchall()
            symbols = [type("R",(object,),{"id":r["id"],"symbol":r["symbol"]})() for r in rows]

    logger.info("Got %d symbols to process", len(symbols))
    # process in batches and commit per-batch
    for i in range(0, len(symbols), args.batch_size):
        batch = symbols[i:i+args.batch_size]
        logger.info("Processing batch %d..%d (%d symbols)", i+1, i+len(batch), len(batch))
        results=[]
        for sym in batch:
            r = process_symbol(conn, client, sym, table_cols_cache)
            results.append(r)
        try:
            conn.commit()
            logger.info("Batch committed")
        except Exception:
            conn.rollback()
            logger.exception("Batch commit failed - rolled back")
        # show summary
        oks = sum(1 for r in results if r.get("ok"))
        fails = len(results)-oks
        logger.info("Batch summary: ok=%d failed=%d", oks, fails)
    conn.close()
    logger.info("ETL run finished")

if __name__ == "__main__":
    main()
