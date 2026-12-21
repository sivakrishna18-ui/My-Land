import os
import sqlite3
import io
from datetime import datetime
from typing import Optional
import pandas as pd
import requests
from fastapi import FastAPI, UploadFile, File, Form, HTTPException, Query
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware

try:
    import libsql_client
except ImportError:
    libsql_client = None

app = FastAPI(title="AP Land Records Hub (WL1 vs WL2 + Bhunaksha)")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

DB_PATH = "ap_land_records.db"
TURSO_URL = os.getenv("TURSO_DATABASE_URL", "").strip()
TURSO_TOKEN = os.getenv("TURSO_AUTH_TOKEN", "").strip()
USE_TURSO = bool(TURSO_URL and TURSO_TOKEN and libsql_client is not None)

BHUNAKSHA_API = "https://bhunaksha.ap.gov.in/bhunakshalpm/rest/Reports/SinglePlotReportPDFUrl"


def _turso_http_url(url: str) -> str:
    if url.startswith("libsql://"):
        return "https://" + url[len("libsql://"):]
    return url


def execute_sql(sql: str, params=()):
    if USE_TURSO:
        client = libsql_client.create_client_sync(
            url=_turso_http_url(TURSO_URL),
            auth_token=TURSO_TOKEN,
        )
        try:
            rs = client.execute(sql, list(params))
            return [dict(zip(rs.columns, row)) for row in rs.rows] if rs.columns else []
        finally:
            client.close()
    else:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        try:
            cur = conn.execute(sql, params)
            if cur.description:
                rows = [dict(r) for r in cur.fetchall()]
            else:
                rows = []
            conn.commit()
            return rows
        finally:
            conn.close()


def execute_many_sql(sql: str, records: list):
    if not records:
        return
    if USE_TURSO:
        client = libsql_client.create_client_sync(
            url=_turso_http_url(TURSO_URL),
            auth_token=TURSO_TOKEN,
        )
        try:
            stmts = [libsql_client.Statement(sql, list(r)) for r in records]
            # Batch in chunks of 500 for safe Turso limits
            for i in range(0, len(stmts), 500):
                client.batch(stmts[i:i + 500])
        finally:
            client.close()
    else:
        conn = sqlite3.connect(DB_PATH)
        try:
            conn.executemany(sql, records)
            conn.commit()
        finally:
            conn.close()


def init_db():
    statements = [
        """
        CREATE TABLE IF NOT EXISTS village_upload_log (
            village_code TEXT PRIMARY KEY,
            district TEXT,
            mandal TEXT,
            village_name TEXT,
            giscode TEXT,
            wl1_record_count INTEGER DEFAULT 0,
            wl1_total_extent REAL DEFAULT 0,
            wl1_updated_at DATETIME,
            wl2_updated_at DATETIME
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS webland1_adangal (
            village_code TEXT,
            old_survey_no TEXT,
            khata_no TEXT,
            pattadar_name TEXT,
            father_name TEXT,
            old_extent REAL,
            PRIMARY KEY (village_code, old_survey_no, khata_no)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS webland2_adangal (
            village_code TEXT,
            lpm_no TEXT,
            khata_no TEXT,
            pattadar_name TEXT,
            father_name TEXT,
            new_extent REAL,
            PRIMARY KEY (village_code, lpm_no, khata_no)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS lpm_survey_correlation (
            village_code TEXT,
            lpm_no TEXT,
            old_survey_no TEXT,
            correlated_extent REAL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_wl1_sy ON webland1_adangal (village_code, old_survey_no)",
        "CREATE INDEX IF NOT EXISTS idx_wl1_khata ON webland1_adangal (village_code, khata_no)",
        "CREATE INDEX IF NOT EXISTS idx_wl2_lpm ON webland2_adangal (village_code, lpm_no)",
        "CREATE INDEX IF NOT EXISTS idx_corr_lpm ON lpm_survey_correlation (village_code, lpm_no)",
        "CREATE INDEX IF NOT EXISTS idx_corr_sy ON lpm_survey_correlation (village_code, old_survey_no)",
    ]
    for s in statements:
        execute_sql(s)


init_db()


def format_diff(diff: float) -> str:
    diff = round(diff, 3)
    if diff > 0:
        return f"+{diff:.3f}"
    elif diff < 0:
        return f"{diff:.3f}"
    return "0.000"


# ---------------------------------------------------------
# 0. ROOT HEALTH CHECK
# ---------------------------------------------------------
@app.get("/")
def root():
    return {
        "status": "ok",
        "service": "AP Land Records Hub API",
        "database": "turso" if USE_TURSO else "local_sqlite"
    }


# ---------------------------------------------------------
# 1. CHECK VILLAGE STATUS
# ---------------------------------------------------------
@app.get("/api/village/status/{village_code}")
def check_village_status(village_code: str):
    rows = execute_sql(
        "SELECT * FROM village_upload_log WHERE village_code = ?",
        (village_code,)
    )
    if not rows:
        return {
            "exists": False,
            "message": "Ee village Webland 1 data database lo ledhu. Dayachesi okkasari Excel/CSV upload cheyandi."
        }
    return {"exists": True, "data": rows[0]}


# ---------------------------------------------------------
# 2. CROWD-SOURCED UPLOAD: WEBLAND 1 EXCEL/CSV
# ---------------------------------------------------------
@app.post("/api/upload/webland1")
async def upload_webland1(
    village_code: str = Form(...),
    district: str = Form(...),
    mandal: str = Form(...),
    village_name: str = Form(...),
    giscode: Optional[str] = Form(None),
    file: UploadFile = File(...)
):
    contents = await file.read()
    try:
        if file.filename and file.filename.lower().endswith(".csv"):
            df = pd.read_csv(io.BytesIO(contents))
        else:
            df = pd.read_excel(io.BytesIO(contents))
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"File read error: {str(e)}")

    df.columns = [str(c).strip().lower().replace(" ", "_") for c in df.columns]
    required = {"old_survey_no", "khata_no", "pattadar_name", "old_extent"}
    if not required.issubset(set(df.columns)):
        raise HTTPException(
            status_code=400,
            detail=f"Missing required columns. Required: {list(required)}"
        )

    df["old_survey_no"] = df["old_survey_no"].astype(str).str.strip()
    df["khata_no"] = df["khata_no"].astype(str).str.strip()
    df["pattadar_name"] = df["pattadar_name"].astype(str).str.strip()
    if "father_name" in df.columns:
        df["father_name"] = df["father_name"].fillna("").astype(str).str.strip()
    else:
        df["father_name"] = ""
    df["old_extent"] = pd.to_numeric(df["old_extent"], errors="coerce").fillna(0.0).round(3)

    records = [
        (
            village_code,
            row["old_survey_no"],
            row["khata_no"],
            row["pattadar_name"],
            row["father_name"],
            float(row["old_extent"])
        )
        for _, row in df.iterrows()
    ]

    execute_many_sql("""
        INSERT OR REPLACE INTO webland1_adangal
        (village_code, old_survey_no, khata_no, pattadar_name, father_name, old_extent)
        VALUES (?, ?, ?, ?, ?, ?)
    """, records)

    total_ext = round(float(df["old_extent"].sum()), 3)
    now = datetime.now().isoformat()

    execute_sql("""
        INSERT INTO village_upload_log
        (village_code, district, mandal, village_name, giscode, wl1_record_count, wl1_total_extent, wl1_updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(village_code) DO UPDATE SET
            wl1_record_count = excluded.wl1_record_count,
            wl1_total_extent = excluded.wl1_total_extent,
            wl1_updated_at = excluded.wl1_updated_at,
            giscode = COALESCE(excluded.giscode, village_upload_log.giscode)
    """, (village_code, district, mandal, village_name, giscode, len(records), total_ext, now))

    return {
        "status": "SUCCESS",
        "database": "turso" if USE_TURSO else "local_sqlite",
        "village_code": village_code,
        "records_saved": len(records),
        "total_extent": total_ext,
        "updated_at": now
    }


# ---------------------------------------------------------
# 3. INSTANT 1B GENERATOR (From Adangal via Khata No.)
# ---------------------------------------------------------
@app.get("/api/1b/{village_code}/{khata_no}")
def generate_1b(village_code: str, khata_no: str, source: str = Query("wl1")):
    if source not in ("wl1", "wl2"):
        raise HTTPException(status_code=400, detail="source must be 'wl1' or 'wl2'")

    if source == "wl1":
        data = execute_sql("""
            SELECT old_survey_no AS parcel_no, pattadar_name, father_name, old_extent AS extent
            FROM webland1_adangal
            WHERE village_code = ? AND khata_no = ?
        """, (village_code, khata_no))
    else:
        data = execute_sql("""
            SELECT lpm_no AS parcel_no, pattadar_name, father_name, new_extent AS extent
            FROM webland2_adangal
            WHERE village_code = ? AND khata_no = ?
        """, (village_code, khata_no))

    total_extent = round(sum(item["extent"] for item in data), 3)

    return {
        "village_code": village_code,
        "khata_no": khata_no,
        "source": source,
        "total_parcels": len(data),
        "total_extent": total_extent,
        "entries": data
    }


# ---------------------------------------------------------
# 4. CORRELATION SEARCH: Old Survey No. -> All LPMs
# ---------------------------------------------------------
@app.get("/api/correlation/by-survey")
def get_lpms_by_survey(village_code: str, old_survey_no: str):
    rows = execute_sql("""
        SELECT DISTINCT c.old_survey_no, c.lpm_no, c.correlated_extent,
                        w2.khata_no, w2.pattadar_name, w2.new_extent
        FROM lpm_survey_correlation c
        LEFT JOIN webland2_adangal w2
          ON c.village_code = w2.village_code AND c.lpm_no = w2.lpm_no
        WHERE c.village_code = ? AND c.old_survey_no LIKE ?
    """, (village_code, f"{old_survey_no.strip()}%"))

    return {
        "village_code": village_code,
        "search_survey": old_survey_no,
        "total_matches": len(rows),
        "correlated_lpms": rows
    }


# ---------------------------------------------------------
# 5. RECONCILIATION: LP Search -> WL1 vs WL2 (+ or - Diff)
# ---------------------------------------------------------
@app.get("/api/reconcile/by-lpm")
def reconcile_lpm(village_code: str, lpm_no: str):
    wl2_list = execute_sql("""
        SELECT lpm_no, khata_no, pattadar_name, new_extent
        FROM webland2_adangal
        WHERE village_code = ? AND lpm_no = ?
    """, (village_code, lpm_no))

    wl1_list = execute_sql("""
        SELECT DISTINCT w1.old_survey_no, w1.khata_no, w1.pattadar_name, w1.old_extent
        FROM lpm_survey_correlation c
        JOIN webland1_adangal w1
          ON c.village_code = w1.village_code AND c.old_survey_no = w1.old_survey_no
        WHERE c.village_code = ? AND c.lpm_no = ?
    """, (village_code, lpm_no))

    total_new = round(sum(r["new_extent"] for r in wl2_list), 3)
    total_old = round(sum(r["old_extent"] for r in wl1_list), 3)
    diff = round(total_new - total_old, 3)

    return {
        "village_code": village_code,
        "lpm_no": lpm_no,
        "summary": {
            "total_old_extent_wl1": total_old,
            "total_new_extent_wl2": total_new,
            "difference_value": diff,
            "difference_display": format_diff(diff),
            "status": "EXCESS" if diff > 0 else ("SHORTAGE" if diff < 0 else "EXACT_MATCH")
        },
        "webland1_correlated_entries": wl1_list,
        "webland2_entries": wl2_list
    }


# ---------------------------------------------------------
# 6. BHUNAKSHA LP MAP PDF PROXY
# ---------------------------------------------------------
@app.get("/api/lp-map/{giscode}/{plotno}")
def fetch_bhunaksha_pdf(giscode: str, plotno: str, state: str = "28"):
    params = {"giscode": giscode, "state": state, "plotno": plotno}
    try:
        resp = requests.get(BHUNAKSHA_API, params=params, timeout=25)
        if resp.status_code != 200:
            raise HTTPException(status_code=502, detail="Bhunaksha server error")

        return StreamingResponse(
            io.BytesIO(resp.content),
            media_type="application/pdf",
            headers={"Content-Disposition": f"inline; filename=LP_{giscode}_{plotno}.pdf"}
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to fetch LP Map: {str(e)}")
