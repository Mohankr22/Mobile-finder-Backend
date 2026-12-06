"""
spoc_hub.py  -  SPOC Finder Hub  (one dashboard + worker, many systems, one MySQL database)
=========================================================================================
PROCESS DASHBOARD VERSION:  select date -> START -> the run is created and every machine starts.
Run the SAME file on every system. All of them connect to the CASPA database
(sfjbstra_traniningcrm) and share one work queue there.

HOW IT WORKS
  1. Open the dashboard, pick Date From / Date To (call status date, tbl_spoc_list_b2i.updated_at).
  2. Click START. START itself creates the run (tasks 'pending', run 'running'); nothing starts on date change.
  3. Every worker connected to the database claims the pending tasks automatically.
  4. College website = tbl_b2i_icp_info_30_06_2026.website_url  (spoc.clientid = icp.id). It is used directly;
     website discovery runs only when that column is empty.
  5. Verified mobile / landline / email are uploaded to tbl_spoc_list_b2i (PROCESS_UPLOAD, default replace).
  Saving the same dates while that run is running/stopped returns the existing run (no duplicate).

The old background AUTO mode is OFF by default (set AUTO_MODE=1 in .env to bring it back).

Needs spoc_engine.py (copy of spoc_finder v6) in the same folder.

Install once on every system:
    pip install pymysql fastapi uvicorn requests beautifulsoup4 lxml pandas openpyxl pdfplumber

Set up once on every system: copy .env.example to .env next to this file and fill in the database login.
Optional .env keys:  PROCESS_CALL_STATUSES (default: Data Correction Required, No, Number Not Available, Switched Off Number, Wrong Number, Switch Off, Switched Off, Connected - Not Relevant), PROCESS_UPLOAD (replace|fill|off),
                     PROCESS_PAGES (default 300), AUTO_MODE (0/1)

Frontend: the dashboard is a separate Next.js app in ../frontend (npm run dev -> http://localhost:3000).
          It proxies /api/* to this server, so this file is now an API + worker only.

Start:
    python spoc_finder.py              API (http://127.0.0.1:8770) + worker
    python spoc_finder.py --worker-only   worker only, no browser (server)
    python spoc_finder.py --no-worker     dashboard only
"""
import argparse
import base64
import hashlib
import hmac
import datetime
import csv
import faulthandler
import getpass
import io
import json
import os
import re
import socket
import subprocess
import sys
import threading
import time
import uuid
import webbrowser
from typing import Dict, List, Optional

BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BASE)
HUB_VERSION = "2.0 process dashboard (2026-10-07)"


# ============================================================================= .env
def load_env():
    env = {}
    p = os.path.join(BASE, ".env")
    if os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip("\"'")
    return env


ENV = load_env()


def env(k, d=""):
    v = ENV.get(k) or os.environ.get(k)
    return v if v not in (None, "") else d


try:
    import pymysql
    import pymysql.cursors
except ImportError:
    raise SystemExit("pymysql is missing:  pip install pymysql")

if not os.path.exists(os.path.join(BASE, "spoc_engine.py")):
    raise SystemExit("spoc_engine.py must be in the same folder as this file (" + BASE + ")")

import pandas as pd
import spoc_engine as sf  # the search engine (copy of spoc_finder v6)
import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel

# ============================================================================= config
SPOC_TABLE = env("SPOC_TABLE", "tbl_spoc_list_b2i")
ICP_TABLE = env("ICP_TABLE", "tbl_b2i_icp_info_30_06_2026")
# field -> column of tbl_spoc_list_b2i (same mapping as view_b2i_spoc_finder.php SPF_COLS)
CFG_COL = {
    "id": "id", "institute": "institute_name", "state": "s_state", "district": "s_district",
    "name": "s_name", "designation": "s_designation", "email": "s_email", "mobile": "s_mobile1",
    "landline": "s_mobile2", "spoc_status": "sales_status1", "call_status": "call_status",
    "emp": "updated_by", "clientid": "clientid",
}
# field -> column of the ICP table (SPF_ICP_COLS)
CFG_ICP = {
    "id": "id", "name": "institute_name", "website": "website_url", "email": "institute_email",
    "email2": "institute_email1", "mobile": "institute_mobile", "mobile2": "institute_mobile1",
    "state": "state", "district": "district",
}
# where verified values are uploaded (SPF_SAVE_COLS)
CFG_SAVE = {"mobile": "s_mobile1", "email": "s_email", "landline": "s_mobile2"}
# extra pick-list filters of the CASPA panel: key -> (group, label, table 's' = SPOC / 'i' = ICP, column)
EXTRA_FILTERS = {
    "college_type": ("Institute", "College type", "i", "college_type"),
    "institute_type": ("Institute", "Institute type", "i", "institute_type"),
    "accreditation": ("Institute", "Accreditation", "i", "acred_type"),
    "approval_type": ("Institute", "Approval type", "i", "approval_type"),
    "region": ("Institute", "Region", "i", "region"),
    "state_region": ("Institute", "State region", "i", "state_region"),
    "pincode": ("Institute", "Institute pincode", "i", "institute_pincode"),
    "approx_distance": ("Institute", "Approx distance", "i", "approx_distance"),
    "country": ("Course", "Country", "i", "c_country"),
    "programme": ("Course", "Programme", "i", "program"),
    "university": ("Course", "University", "i", "university"),
    "level": ("Course", "Level", "i", "level"),
    "course": ("Course", "Course", "i", "course"),
    "course_type": ("Course", "Course type", "i", "ug_pg"),
    "intake": ("Course", "Intake", "i", "in_take"),
    "shift": ("Course", "Shift", "i", "shift"),
    "role": ("SPOC", "Role", "s", "s_role"),
    "category": ("SPOC", "Category", "s", "category"),
    "grade": ("SPOC", "Grade", "s", "grade"),
    "type": ("SPOC", "Type", "s", "type"),
    "gender": ("SPOC", "Gender", "s", "gender"),
    "appointment_type": ("SPOC", "Appointment type", "s", "appointment_type"),
    "year": ("SPOC", "Year", "s", "year"),
    "assigned_sales": ("Call & activity", "Assigned sales", "i", "assign_sales"),
    "assigned_emp": ("Call & activity", "Assigned emp", "i", "assign_emp"),
    "last_activity_by": ("Call & activity", "Last activity by", "s", "updated_by"),
}
# columns CASPA keeps for "when was this record corrected, and which fields": date, time, comma list of columns
CFG_DEV = {"date": "dev_u_date", "time": "dev_u_time", "fields": "dev_corrected_fields"}
CALL_DATE_COL = "updated_at"      # SPOC column behind "Call status from / to"
UNVERIFIED_UPLOAD = env("UNVERIFIED_UPLOAD", "fill")     # fill | off : may results that are not 'Verified' fill EMPTY CASPA fields?
# Unverified statuses that may FILL EMPTY CASPA fields (never replace, never Low confidence, never a value shared by several SPOCs
# of the same institute - that is an office line, not this person's contact).
UNVERIFIED_OK = ("Contact found, designation not confirmed", "Designation mismatch",
                 "Name mismatch - designation holder found", "Found by designation (name invalid)")
MOBILE_FORMAT = env("MOBILE_FORMAT", "10")         # '10' = 9876543210, '+91' = +919876543210
MAX_SPOCS_PER_RUN = int(env("MAX_SPOCS_PER_RUN", "20000"))
STALE_SECONDS = 180          # a machine silent this long is offline; its SPOCs go back to the queue
HEARTBEAT = 5
PORT = int(env("HUB_PORT", "8770"))

# ---- old fully automatic mode (OFF by default: only the SAVE button starts a run) ----
AUTO_ON = env("AUTO_MODE", "0") == "1"
AUTO_STATUSES = [s.strip() for s in env(
    "AUTO_CALL_STATUSES",
    "Data Correction Required,No,Number Not Available,Switched Off Number,Wrong Number").split(",") if s.strip()]
AUTO_UPLOAD = env("AUTO_UPLOAD", "replace")            # replace | fill
AUTO_PAGES = int(env("AUTO_PAGES", "300"))
AUTO_RECHECK_DAYS = int(env("AUTO_RECHECK_DAYS", "30"))
AUTO_CHECK_SECONDS = int(env("AUTO_CHECK_SECONDS", "60"))
AUTO_DATE_FROM = env("AUTO_DATE_FROM", "")             # YYYY-MM-DD, optional
AUTO_DATE_TO = env("AUTO_DATE_TO", "")

# ---- process dashboard (SAVE button) ----
PROCESS_STATUSES = [s.strip() for s in env("PROCESS_CALL_STATUSES", "Data Correction Required,No,Number Not Available,Switched Off Number,Wrong Number,Switch Off,Switched Off,Connected - Not Relevant").split(",") if s.strip()]   # default = these 8 statuses
PROCESS_UPLOAD = env("PROCESS_UPLOAD", "replace")      # replace | fill | off  (what happens to Verified results)
PROCESS_PAGES = int(env("PROCESS_PAGES", "300"))
START_SECONDS = int(env("WORKER_START_SECONDS", "240"))       # a new crawler process may take this long to send its first heartbeat
FREEZE_SECONDS = int(env("WORKER_FREEZE_SECONDS", "480"))     # silence of this many seconds = frozen worker -> restarted

T_RUNS, T_TASKS, T_WORKERS, T_LOG, T_UP = ("spf_hub_runs", "spf_hub_tasks", "spf_hub_workers",
                                           "spf_hub_log", "spf_hub_uploads")
HOST = env("MACHINE_NAME") or socket.gethostname()      # name shown on the dashboard
try:
    USER = getpass.getuser()
except Exception:
    USER = "user"
ME = "{} on {}".format(USER, HOST)
BLANKS = ("", "-", "--", "0", "na", "n/a", "nil", "null", "none")

DBCFG = dict(host=env("DB_HOST", "127.0.0.1"), port=int(env("DB_PORT", "3306")), user=env("DB_USER"),
             password=env("DB_PASSWORD", env("DB_PASS")), database=env("DB_NAME"), charset="utf8mb4",
             autocommit=True, cursorclass=pymysql.cursors.DictCursor, connect_timeout=15,
             read_timeout=120, write_timeout=120)

# ============================================================================= database
_tl = threading.local()


class Link:
    """One MySQL connection with a lock. The worker and its heartbeat each get their own;
    every dashboard request shares one - so a machine never uses more than 3 connections."""

    def __init__(self):
        self.c, self.t, self.lock = None, 0.0, threading.RLock()

    def run(self, fn):
        with self.lock:
            for attempt in (0, 1):
                try:
                    if self.c is not None and time.time() - self.t > 30:
                        try:
                            self.c.ping(reconnect=True)
                        except Exception:
                            self.c = None
                    if self.c is None:
                        self.c = pymysql.connect(**DBCFG)
                    self.t = time.time()
                    with self.c.cursor() as cur:
                        return fn(cur)
                except (pymysql.err.OperationalError, pymysql.err.InterfaceError):
                    try:
                        self.c.close()
                    except Exception:
                        pass
                    self.c = None
                    if attempt:
                        raise


SHARED = Link()


def own_link():
    _tl.link = Link()


def _run(fn):
    return (getattr(_tl, "link", None) or SHARED).run(fn)


def q(sql, args=None):
    return _run(lambda cur: (cur.execute(sql, args), list(cur.fetchall()))[1])


def x(sql, args=None):
    return _run(lambda cur: cur.execute(sql, args))


def xid(sql, args=None):
    return _run(lambda cur: (cur.execute(sql, args), cur.lastrowid)[1])


def xmany(sql, rows):
    if rows:
        _run(lambda cur: cur.executemany(sql, rows))


def qi(n):
    return "`" + str(n).replace("`", "") + "`"


def chunks(a, n):
    for i in range(0, len(a), n):
        yield a[i:i + n]


SCHEMA_SQL = [
    """CREATE TABLE IF NOT EXISTS spf_hub_runs (
        id INT AUTO_INCREMENT PRIMARY KEY,
        run_code VARCHAR(40) NOT NULL,
        title VARCHAR(255) NOT NULL DEFAULT '',
        status VARCHAR(12) NOT NULL DEFAULT 'running',
        options TEXT,
        total INT NOT NULL DEFAULT 0,
        created_by VARCHAR(120) NOT NULL DEFAULT '',
        created_at DATETIME NULL,
        changed_by VARCHAR(120) NOT NULL DEFAULT '',
        changed_at DATETIME NULL,
        finished_at DATETIME NULL,
        KEY ix_status (status)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
    """CREATE TABLE IF NOT EXISTS spf_hub_tasks (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        run_id INT NOT NULL,
        spoc_id VARCHAR(40) NOT NULL,
        clientid VARCHAR(40) NOT NULL DEFAULT '',
        inst_key VARCHAR(191) NOT NULL DEFAULT '',
        institute VARCHAR(255) NOT NULL DEFAULT '',
        state VARCHAR(120) NOT NULL DEFAULT '',
        district VARCHAR(120) NOT NULL DEFAULT '',
        spoc_name VARCHAR(255) NOT NULL DEFAULT '',
        designation VARCHAR(255) NOT NULL DEFAULT '',
        email VARCHAR(255) NOT NULL DEFAULT '',
        mobile VARCHAR(60) NOT NULL DEFAULT '',
        call_status VARCHAR(120) NOT NULL DEFAULT '',
        website VARCHAR(255) NOT NULL DEFAULT '',
        inst_email VARCHAR(255) NOT NULL DEFAULT '',
        inst_mobile VARCHAR(120) NOT NULL DEFAULT '',
        status VARCHAR(12) NOT NULL DEFAULT 'pending',
        worker VARCHAR(120) NULL,
        claimed_at DATETIME NULL,
        found_name VARCHAR(255) NOT NULL DEFAULT '',
        matched_by VARCHAR(120) NOT NULL DEFAULT '',
        found_mobile VARCHAR(60) NOT NULL DEFAULT '',
        found_landline VARCHAR(60) NOT NULL DEFAULT '',
        found_email VARCHAR(255) NOT NULL DEFAULT '',
        found_designation VARCHAR(255) NOT NULL DEFAULT '',
        verification VARCHAR(80) NOT NULL DEFAULT '',
        confidence VARCHAR(12) NOT NULL DEFAULT '',
        source_url TEXT,
        official_site VARCHAR(255) NOT NULL DEFAULT '',
        site_found_by VARCHAR(255) NOT NULL DEFAULT '',
        inst_contact VARCHAR(255) NOT NULL DEFAULT '',
        checked_at DATETIME NULL,
        error TEXT,
        uploaded VARCHAR(60) NOT NULL DEFAULT '',
        KEY ix_run_status (run_id, status),
        KEY ix_run_inst (run_id, inst_key),
        KEY ix_spoc (spoc_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
    """CREATE TABLE IF NOT EXISTS spf_hub_workers (
        worker_id VARCHAR(120) PRIMARY KEY,
        host VARCHAR(120) NOT NULL DEFAULT '',
        user_name VARCHAR(120) NOT NULL DEFAULT '',
        state VARCHAR(40) NOT NULL DEFAULT '',
        run_id INT NULL,
        institute VARCHAR(255) NOT NULL DEFAULT '',
        done INT NOT NULL DEFAULT 0,
        command VARCHAR(20) NOT NULL DEFAULT '',
        version VARCHAR(40) NOT NULL DEFAULT '',
        started_at DATETIME NULL,
        last_seen DATETIME NULL
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
    """CREATE TABLE IF NOT EXISTS spf_hub_log (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        run_id INT NULL,
        host VARCHAR(120) NOT NULL DEFAULT '',
        at DATETIME NULL,
        level VARCHAR(8) NOT NULL DEFAULT '',
        msg VARCHAR(600) NOT NULL DEFAULT '',
        KEY ix_run (run_id, id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
    """CREATE TABLE IF NOT EXISTS spf_hub_settings (
        k VARCHAR(40) PRIMARY KEY,
        v VARCHAR(255) NOT NULL DEFAULT '',
        changed_by VARCHAR(120) NOT NULL DEFAULT '',
        changed_at DATETIME NULL
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
    """CREATE TABLE IF NOT EXISTS spf_hub_uploads (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        run_id INT NULL,
        task_id BIGINT NULL,
        spoc_id VARCHAR(40) NOT NULL,
        field VARCHAR(20) NOT NULL,
        col VARCHAR(64) NOT NULL,
        old_value VARCHAR(255) NOT NULL DEFAULT '',
        new_value VARCHAR(255) NOT NULL DEFAULT '',
        mode VARCHAR(20) NOT NULL DEFAULT '',
        by_user VARCHAR(120) NOT NULL DEFAULT '',
        at DATETIME NULL,
        undone_at DATETIME NULL,
        undone_by VARCHAR(120) NOT NULL DEFAULT '',
        KEY ix_task (task_id),
        KEY ix_run (run_id),
        KEY ix_spoc (spoc_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""",
]

S = {"col": {}, "icp": {}, "save": {}, "join": False, "problems": []}


def table_cols(t):
    try:
        rows = q("SHOW COLUMNS FROM " + qi(t))
    except pymysql.MySQLError:
        return None
    return {r["Field"].lower(): r["Field"] for r in rows}


def setup_database():
    if not DBCFG["user"] or not DBCFG["database"]:
        raise SystemExit("No database login. Copy .env.example to .env next to spoc_hub.py and fill DB_HOST, "
                         "DB_PORT, DB_USER, DB_PASS, DB_NAME.")
    try:
        x("SELECT 1")
    except Exception as e:
        raise SystemExit("Could not connect to MySQL at {}:{} - {}\nIf the database is on the CASPA server, "
                         "allow this system's IP under cPanel > Remote MySQL.".format(DBCFG["host"], DBCFG["port"], e))
    for sql in SCHEMA_SQL:
        try:
            x(sql)
        except pymysql.MySQLError as e:
            raise SystemExit("Could not create the hub tables ({}). Run spf_hub_tables.sql once in phpMyAdmin, "
                             "then start again.".format(e))
    sc = table_cols(SPOC_TABLE)
    if sc is None:
        raise SystemExit("Table {} not found in database {}".format(SPOC_TABLE, DBCFG["database"]))
    S["col"] = {k: sc.get(v.lower()) for k, v in CFG_COL.items() if v and sc.get(v.lower())}
    for k in ("id", "name", "designation"):
        if k not in S["col"]:
            raise SystemExit("{} has no column '{}' (set CFG_COL['{}'] in spoc_hub.py)".format(SPOC_TABLE, CFG_COL[k], k))
    for k, v in CFG_COL.items():
        if k not in S["col"]:
            S["problems"].append("{}.{} not found - '{}' is not used".format(SPOC_TABLE, v, k))
    ic = table_cols(ICP_TABLE)
    if ic:
        S["icp"] = {k: ic.get(v.lower()) for k, v in CFG_ICP.items() if v and ic.get(v.lower())}
    S["join"] = bool(ic and "id" in S["icp"] and "clientid" in S["col"])
    if not S["join"]:
        S["problems"].append("ICP table {} not linked - college websites will be looked up on the web".format(ICP_TABLE))
    if ic and "website" not in S["icp"]:
        S["problems"].append("{}.{} not found - the ICP website cannot be used".format(ICP_TABLE, CFG_ICP["website"]))
    S["save"] = {k: sc[v.lower()] for k, v in CFG_SAVE.items() if v and v.lower() in sc}
    S["flt"] = {}
    for k, (_g, _l, tb, col) in EXTRA_FILTERS.items():
        have = sc if tb == "s" else (ic if ic and S["join"] else {})
        if col.lower() in have:
            S["flt"][k] = "{}.{}".format(tb, qi(have[col.lower()]))
        else:
            S["problems"].append("filter '{}' not available - column {} not found".format(k, col))
    S["dev"] = {k: sc[v.lower()] for k, v in CFG_DEV.items() if v.lower() in sc}
    if len(S["dev"]) < 3:
        S["problems"].append("CASPA date/time/corrected-fields columns not all found - uploads will not stamp them")
    S["calldate"] = "s." + qi(sc[CALL_DATE_COL]) if CALL_DATE_COL in sc else None
    try:
        x("DELETE FROM spf_hub_log WHERE at < NOW() - INTERVAL 30 DAY")
        x("DELETE FROM spf_hub_workers WHERE last_seen < NOW() - INTERVAL 7 DAY")
    except pymysql.MySQLError:
        pass


def hub_log(msg, run_id=None, level=""):
    try:
        x("INSERT INTO spf_hub_log (run_id, host, at, level, msg) VALUES (%s,%s,NOW(),%s,%s)",
          (run_id, HOST, level, str(msg)[:600]))
    except Exception:
        pass


# ============================================================================= SPOC table queries
def scol(k):
    c = S["col"].get(k)
    return "s." + qi(c) if c else None


def icol(k):
    c = S["icp"].get(k)
    return "i." + qi(c) if (c and S["join"]) else None


def coalesce(*exprs):
    parts = ["NULLIF(TRIM({}),'')".format(e) for e in exprs if e]
    return "COALESCE({}, '')".format(", ".join(parts)) if parts else "''"


def from_sql():
    s = "FROM {} s".format(qi(SPOC_TABLE))
    if S["join"]:
        s += " LEFT JOIN {} i ON i.{} = s.{}".format(qi(ICP_TABLE), qi(S["icp"]["id"]), qi(S["col"]["clientid"]))
    return s


def present_sql(e):
    return "(LOWER(COALESCE(TRIM({}),'')) NOT IN ({}))".format(e, ",".join("'" + b + "'" for b in BLANKS))


def E(k):
    """SQL expression of a field: the SPOC row first, the ICP row as fallback."""
    if k in ("institute", "state", "district"):
        return coalesce(scol(k), icol("name" if k == "institute" else k))
    return scol(k) or "''"


class Filters(BaseModel):
    q: str = ""
    ids: str = ""
    states: List[str] = []
    districts: List[str] = []
    call_status: List[str] = []
    spoc_status: List[str] = []
    designation: str = ""
    has_mobile: str = ""
    has_email: str = ""
    institutes: List[str] = []
    multi: Dict[str, List[str]] = {}
    call_from: str = ""
    call_to: str = ""
    sales: str = ""                 # one assigned-sales id; the column may hold several ("4201,3371")
    called: bool = False            # only SPOCs that were really called (call status filled in)
    found: str = ""                 # "mobile" / "email" / "landline" = the finder found it, "uploaded" = a value was uploaded to CASPA


def parse_ids(txt):
    return list(dict.fromkeys(t for t in re.split(r"[\s,;]+", txt or "") if re.match(r"^[A-Za-z0-9_\-.]{1,40}$", t)))


BIG_IDS = 3000      # above this many SPOCs per sales person SQL joins are used instead of an id list


def sales_ids(sales):
    """SPOC ids assigned to one sales person (the column may hold several ids: "4201,3371"). Cached for 2 minutes: the dashboard
    asks for the same person many times a second, and FIND_IN_SET over the joined tables is slow."""
    sales = (sales or "").strip()
    def load():
        return [str(r["i"]) for r in q("SELECT {} i {} WHERE FIND_IN_SET(%s, REPLACE(TRIM({}), ' ', '')) > 0".format(
            scol("id"), from_sql(), S["flt"]["assigned_sales"]), [sales])]
    return cached("sid|" + sales, 120, load)


def build_where(f):
    w, a = [], []
    ids = parse_ids(f.ids)
    if ids:
        w.append("{} IN ({})".format(scol("id"), ",".join(["%s"] * len(ids))))
        a += ids
    if f.q.strip():
        like = "%" + f.q.strip().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        w.append("({} LIKE %s OR {} LIKE %s OR {} = %s)".format(E("institute"), scol("name"), scol("id")))
        a += [like, like, f.q.strip()]
    for key, field in (("states", "state"), ("districts", "district"), ("call_status", "call_status"),
                       ("spoc_status", "spoc_status")):
        vals = [v for v in getattr(f, key) if isinstance(v, str)][:500]
        if vals and (field in ("state", "district") or scol(field)):
            w.append("{} IN ({})".format(E(field), ",".join(["%s"] * len(vals))))
            a += vals
    insts = [v for v in f.institutes if isinstance(v, str)][:2000]
    if insts:
        w.append("{} IN ({})".format(E("institute"), ",".join(["%s"] * len(insts))))
        a += insts
    for key, vs in f.multi.items():
        expr = S["flt"].get(key)
        vs = [v for v in vs if isinstance(v, str)][:500]
        if expr and vs:
            w.append("TRIM({}) IN ({})".format(expr, ",".join(["%s"] * len(vs))))
            a += vs
    for val, op in ((f.call_from, ">="), (f.call_to, "<=")):
        if S.get("calldate") and re.match(r"^\d{4}-\d{2}-\d{2}$", val or ""):
            w.append("DATE({}) {} %s".format(S["calldate"], op))
            a.append(val)
    if f.sales.strip() and S["flt"].get("assigned_sales"):
        ids = sales_ids(f.sales)
        if len(ids) > BIG_IDS:
            w.append("FIND_IN_SET(%s, REPLACE(TRIM({}), ' ', '')) > 0".format(S["flt"]["assigned_sales"]))
            a.append(f.sales.strip())
        else:
            w.append("{} IN ({})".format(scol("id"), ",".join(["%s"] * len(ids))) if ids else "1=0")
            a += ids
    if f.called and scol("call_status"):
        w.append(present_sql(scol("call_status")))
    if f.found in ("mobile", "email", "landline"):
        w.append("{} IN (SELECT CAST(t.spoc_id AS UNSIGNED) FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id "
                 "WHERE r.status<>'closed' AND t.found_{}<>'')".format(scol("id"), f.found))
    elif f.found == "uploaded":
        w.append("{} IN (SELECT CAST(u.spoc_id AS UNSIGNED) FROM spf_hub_uploads u WHERE u.undone_at IS NULL)".format(scol("id")))
    if f.designation.strip():
        w.append("{} LIKE %s".format(scol("designation")))
        a.append("%" + f.designation.strip() + "%")
    for key, field in (("has_mobile", "mobile"), ("has_email", "email")):
        v = getattr(f, key)
        if v in ("yes", "no") and scol(field):
            w.append(present_sql(scol(field)) if v == "yes" else "NOT " + present_sql(scol(field)))
    return (" WHERE " + " AND ".join(w)) if w else "", a


def select_sql():
    parts = [
        "{} AS spoc_id".format(scol("id")),
        "{} AS clientid".format(scol("clientid") or "''"),
        "{} AS institute".format(E("institute")), "{} AS state".format(E("state")),
        "{} AS district".format(E("district")),
        "{} AS spoc_name".format(E("name")), "{} AS designation".format(E("designation")),
        "{} AS email".format(E("email")), "{} AS mobile".format(E("mobile")),
        "{} AS call_status".format(E("call_status")),
        "{} AS website".format(icol("website") or "''"),
        "{} AS inst_email".format(coalesce(icol("email"), icol("email2"))),
        "{} AS inst_mobile".format(coalesce(icol("mobile"), icol("mobile2"))),
    ]
    return "SELECT " + ", ".join(parts) + " " + from_sql()


def email_domain(txt):
    for d in re.findall(r"[A-Za-z0-9._%+\-]+@([A-Za-z0-9.\-]+\.[A-Za-z]{2,})", txt or ""):
        d = d.lower().strip(".")
        if any(fm in d for fm in sf.FREE_MAIL) or re.sub(r"[^a-z]", "", d.split(".")[0]) in sf.GENERIC_STEMS:
            continue
        return d
    return ""


def s_(v):
    return re.sub(r"\s+", " ", str(v if v is not None else "")).strip()


# ============================================================================= uploads to tbl_spoc_list_b2i
def clean_value(field, v):
    v = str(v or "").strip()
    if not v:
        return "", "empty"
    if field == "mobile":
        d = re.sub(r"\D", "", v)
        if len(d) >= 12 and d.startswith("91"):
            d = d[2:]
        if len(d) == 11 and d.startswith("0"):
            d = d[1:]
        if not re.match(r"^[6-9]\d{9}$", d):
            return "", "not a valid Indian mobile number"
        return ("+91" + d if MOBILE_FORMAT == "+91" else d), ""
    if field == "email":
        v = v.lower()
        if not re.match(r"^[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}$", v):
            return "", "not a valid email address"
        return v, ""
    d = re.sub(r"[^\d\-\s/()+]", "", v).strip()
    if len(re.sub(r"\D", "", d)) < 6:
        return "", "not a valid landline number"
    return d, ""


def cmp_key(field, v):
    v = str(v or "").strip().lower()
    if field in ("mobile", "landline"):
        d = re.sub(r"\D", "", v)
        return d[-10:] if field == "mobile" else d.lstrip("0")
    return v


def current_values(spoc_ids):
    cols = S["save"]
    out = {}
    if not cols:
        return out
    ids = list(dict.fromkeys(str(i) for i in spoc_ids))
    sel = ", ".join("{} AS {}".format(qi(c), qi("k_" + k)) for k, c in cols.items())
    for ch in chunks(ids, 500):
        for r in q("SELECT {} AS k__id, {} FROM {} WHERE {} IN ({})".format(
                qi(S["col"]["id"]), sel, qi(SPOC_TABLE), qi(S["col"]["id"]), ",".join(["%s"] * len(ch))), ch):
            out[str(r["k__id"])] = {k: s_(r["k_" + k]) for k in cols}
    return out


def make_plan(cur, fields, mode):
    """cur = values in the SPOC table now. mode 'replace' overwrites, 'fill' writes empty fields only."""
    plan, errs = {}, []
    for k, v in fields.items():
        if k not in S["save"] or not str(v or "").strip():
            continue
        val, err = clean_value(k, v)
        if err:
            errs.append("{}: {}".format(k, err))
            continue
        old = cur.get(k, "")
        same = cmp_key(k, old) == cmp_key(k, val)
        skip = mode == "fill" and old.lower() not in BLANKS and not same
        plan[k] = {"col": S["save"][k], "old": old, "new": val, "same": same, "skip": skip}
    return plan, errs


def new_counts():
    """Field counters shared by single and bulk upload. matched = already equal in CASPA (not written),
    kept = differs but fill mode keeps the existing value (not written), inserted = was empty, updated = was
    different, failed = invalid value / SPOC gone / write error. unchanged = same as matched (already equal, not written).
    spocs_skipped = SPOCs with nothing to write."""
    return {"matched": 0, "kept": 0, "inserted": 0, "updated": 0, "failed": 0, "spocs_changed": 0, "spocs_skipped": 0,
            "unverified_changed": 0, "not_eligible": 0, "unchanged": 0}


def count_plan(cnt, plan, errs=()):
    """Add one SPOC's plan to cnt (same rules the write uses). Returns True if anything will be written."""
    cnt["failed"] += len(errs)
    writes = 0
    for p in plan.values():
        if p["same"]:
            cnt["matched"] += 1
            cnt["unchanged"] += 1
        elif p["skip"]:
            cnt["kept"] += 1
        else:
            writes += 1
            cnt["inserted" if p["old"].lower() in BLANKS else "updated"] += 1
    if writes:
        cnt["spocs_changed"] += 1
    elif plan or not errs:                    # a SPOC whose every value was invalid is "failed", not "skipped"
        cnt["spocs_skipped"] += 1
    return bool(writes)


UP_LOCK = threading.Lock()          # one compare-and-write at a time on this machine: no double write when the worker and a bulk job meet
AUTO_UP = dict(new_counts(), processed=0)    # live totals of the automatic upload (worker, "auto_upload" runs) since this machine started


def upload_policy(verification, confidence, mode):
    """Which mode may be used for a result? Returns (mode, why_not).
    Verified: the requested mode, unchanged. UNVERIFIED_OK statuses (not Low confidence): fill only - empty CASPA fields are
    filled, existing values are never replaced. Anything else is not uploaded automatically."""
    v = (verification or "").strip()
    if v == "Verified":
        return mode, ""
    if UNVERIFIED_UPLOAD != "fill":
        return None, "'{}' is unverified (unverified upload is off)".format(v or "no status")
    if v in UNVERIFIED_OK:
        if (confidence or "").strip().lower() == "low":
            return None, "'{}' with Low confidence".format(v)
        return "fill", ""
    return None, "'{}' is not an uploadable status".format(v or "no status")


def drop_shared(task, vals):
    """Unverified results only: a value that was found for another SPOC of the same institute in this run is an office line,
    not this person's contact - leave it out. Returns (vals_without_shared, [dropped fields])."""
    out, dropped = dict(vals), []
    for k, v in vals.items():
        v = str(v or "").strip()
        if not v or not task.get("run_id") or not task.get("inst_key"):
            continue
        n = q("SELECT COUNT(*) n FROM spf_hub_tasks WHERE run_id=%s AND inst_key=%s AND id<>%s AND status='done' AND {}=%s".format(
            FOUND_COL[k]), (task["run_id"], task["inst_key"], task.get("id") or 0, v))
        if n and int0(n[0]["n"]):
            out[k] = ""
            dropped.append(k)
    return out, dropped


def _same_key(field, value):
    """Comparable form of a contact: last 10 digits of a phone number (ignores +91, 0, spaces, brackets), lower-case e-mail."""
    s = str(value or "").strip()
    if field == "email":
        return s.lower()
    d = re.sub(r"\D", "", s)
    return d[-10:] if len(d) >= 10 else d


def drop_dup_uploads(task, vals):
    """A number / e-mail that was already uploaded to ANOTHER SPOC (upload not undone) is not uploaded again.
    Returns (vals_without_duplicates, {field: value that was dropped})."""
    out, dup = dict(vals), {}
    for k, v in vals.items():
        key = _same_key(k, v)
        if not key:
            continue
        for u in q("SELECT u.new_value FROM spf_hub_uploads u JOIN spf_hub_tasks t ON t.id=u.task_id "
                   "WHERE u.field=%s AND u.undone_at IS NULL AND t.spoc_id<>%s", (k, task["spoc_id"])):
            if _same_key(k, u["new_value"]) == key:
                out[k] = ""
                dup[k] = str(v).strip()
                break
    return out, dup


CORE_FIELDS = ("mobile", "email")            # uploaded whatever the verification status says (see plan_for)
CONTACT_ANY_STATUS = env("CONTACT_UPLOAD_ANY_STATUS", "1") == "1"    # 0 = back to the status rules of upload_policy for every field


def plan_for(task, cur, vals, mode, force=False):
    """The upload plan for one SPOC. Returns (plan, errs, note).
    mobile / email: the verification status is NOT a condition - empty CASPA field -> inserted, different value -> updated,
    same value -> unchanged (not written). landline (and everything when CONTACT_UPLOAD_ANY_STATUS=0): upload_policy rules
    (Verified = requested mode, other statuses fill-only, never Low confidence, never a value shared with other SPOCs)."""
    v = (task.get("verification") or "").strip()
    eff, no = upload_policy(v, task.get("confidence"), mode)
    if force:
        eff, no = mode, ""
    core = {k: x for k, x in vals.items() if CONTACT_ANY_STATUS and k in CORE_FIELDS}
    rest = {k: x for k, x in vals.items() if k not in core}
    note = ""
    if any(str(x_ or "").strip() for x_ in rest.values()):
        if eff is None:
            rest, note = {}, no
        elif v != "Verified" and not force:
            try:
                rest, dropped = drop_shared(task, rest)
                if dropped:
                    note = "same contact found for other SPOCs of this institute (office line)"
            except Exception:
                pass                            # cannot check -> go on; fill-only still protects existing values
    plan, errs = make_plan(cur, core, mode if force else "replace") if core else ({}, [])   # force = explicit choice of a person: honour their mode
    p2, e2 = make_plan(cur, rest, eff) if rest else ({}, [])
    plan.update(p2)
    return plan, errs + e2, note


def upload_spoc(task, vals, mode, by, tag, cnt, dry=False, force=False):
    """Automatic upload of one SPOC: read CASPA now, compare each field (plan_for), write ONLY the new/different ones.
    Unchanged values are never written; all unchanged = no UPDATE at all. Never raises. Adds this SPOC to the counters in cnt
    (incl. cnt['reasons'] = why SPOCs were not written). Returns (changed_fields, problem_text, skip_reason)."""
    tmp, changed, why, skip = new_counts(), [], "", ""
    v = (task.get("verification") or "").strip()
    unv = v != "Verified"
    if not any(str(x_ or "").strip() for x_ in vals.values()):
        tmp["spocs_skipped"] += 1
        skip = "no useful contact data"
    else:
        try:
            with UP_LOCK:
                cur = current_values([task["spoc_id"]]).get(str(task["spoc_id"]))
                if cur is None:
                    tmp["failed"] += 1
                    why = skip = "SPOC #{} is no longer in {}".format(task["spoc_id"], SPOC_TABLE)
                else:
                    dup = {}
                    if not force:               # a person's explicit choice in the dashboard (force) is honoured
                        vals, dup = drop_dup_uploads(task, vals)
                    plan, errs, note = plan_for(task, cur, vals, mode, force)
                    if errs:
                        why = " / ".join(errs)
                    if count_plan(tmp, plan, errs):
                        if dry:                 # preview: same decisions, nothing is written
                            changed = [k for k, p in plan.items() if not p["same"] and not p["skip"]]
                        else:
                            changed = apply_plan(task, plan, by, (tag + "-all" if force else tag + "-unv") if unv else tag)
                        if unv:
                            tmp["unverified_changed"] += 1
                    elif not plan and dup:
                        tmp["not_eligible"] += 1
                        skip = "same {} already uploaded for another SPOC - not uploaded again".format("/".join(dup))
                    elif not plan and note:
                        tmp["not_eligible"] += 1
                        skip = note
                    elif errs and not plan:
                        skip = "invalid value: " + why
                    elif all(p["same"] for p in plan.values()):
                        skip = "already matches CASPA"
                    else:
                        skip = "CASPA already has a different value (fill mode keeps it)"
        except Exception as e:                  # DB hiccup etc.: count it as failed, carry on with the next SPOC
            tmp["failed"] += tmp["inserted"] + tmp["updated"] or 1
            tmp["inserted"] = tmp["updated"] = tmp["spocs_changed"] = tmp["unverified_changed"] = 0
            changed, why, skip = [], str(e)[:200], "database error: " + str(e)[:100]
    if skip and not changed:
        r = cnt.setdefault("reasons", {})
        r[skip] = r.get(skip, 0) + 1
    for k, n in tmp.items():
        cnt[k] = cnt.get(k, 0) + n
    if "processed" in cnt:
        cnt["processed"] += 1
    return changed, why, skip


def fmt_time(t):
    if t is None:
        return ""
    if isinstance(t, datetime.timedelta):
        sec = int(t.total_seconds()) % 86400
        return "{:02d}:{:02d}:{:02d}".format(sec // 3600, sec % 3600 // 60, sec % 60)
    return str(t)


def dev_merge(spoc_id, cols):
    """dev_corrected_fields as it will be: what CASPA already has, plus the columns changed now (no duplicates)."""
    d = S.get("dev") or {}
    cur = ""
    if d.get("fields"):
        r = q("SELECT {} AS v FROM {} WHERE {}=%s".format(qi(d["fields"]), qi(SPOC_TABLE), qi(S["col"]["id"])), (spoc_id,))
        cur = s_(r[0]["v"]) if r else ""
    have = [c.strip() for c in cur.split(",") if c.strip()]
    for c in cols:
        if c not in have:
            have.append(c)
    return ",".join(have)


def dev_preview(spoc_id, plan):
    d = S.get("dev") or {}
    cols = [p["col"] for p in plan.values() if not p["same"] and not p["skip"]]
    if not d or not cols:
        return None
    now = datetime.datetime.now()      # this machine's clock (local time), like the CASPA web app - not the DB server's
    return {"date": now.strftime("%Y-%m-%d"), "time": now.strftime("%H:%M:%S"), "fields": dev_merge(spoc_id, cols) if d.get("fields") else ""}


def apply_plan(task, plan, by, mode):
    sets = [(k, p) for k, p in plan.items() if not p["same"] and not p["skip"]]
    if not sets:
        return []
    d = S.get("dev") or {}
    stamp, stamp_args = [], []
    now = datetime.datetime.now()      # local time of this machine
    if d.get("date"):
        stamp.append(qi(d["date"]) + " = %s")
        stamp_args.append(now.strftime("%Y-%m-%d"))
    if d.get("time"):
        stamp.append(qi(d["time"]) + " = %s")
        stamp_args.append(now.strftime("%H:%M:%S"))
    if d.get("fields"):
        stamp.append(qi(d["fields"]) + " = %s")
        stamp_args.append(dev_merge(task["spoc_id"], [p["col"] for _, p in sets]))
    x("UPDATE {} SET {} WHERE {} = %s LIMIT 1".format(
        qi(SPOC_TABLE), ", ".join([qi(p["col"]) + " = %s" for _, p in sets] + stamp), qi(S["col"]["id"])),
        [p["new"] for _, p in sets] + stamp_args + [task["spoc_id"]])
    xmany("INSERT INTO spf_hub_uploads (run_id, task_id, spoc_id, field, col, old_value, new_value, mode, by_user, at) "
          "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())",
          [(task.get("run_id"), task.get("id"), task["spoc_id"], k, p["col"], p["old"][:255], p["new"][:255], mode, by)
           for k, p in sets])
    if task.get("id"):
        up = set(filter(None, (task.get("uploaded") or "").split(","))) | {k for k, _ in sets}
        x("UPDATE spf_hub_tasks SET uploaded=%s WHERE id=%s", (",".join(sorted(up)), task["id"]))
        task["uploaded"] = ",".join(sorted(up))
    return [k for k, _ in sets]


FOUND_COL = {"mobile": "found_mobile", "email": "found_email", "landline": "found_landline"}


# ============================================================================= worker
class Worker:
    """Takes one institute at a time from the shared queue, crawls it with spoc_finder.py, writes results."""

    def __init__(self):
        self.id = self.pick_id()
        self.info = {"state": "starting", "run_id": None, "institute": "", "done": 0}
        r = q("SELECT done FROM spf_hub_workers WHERE worker_id=%s", (self.id,))
        self.info["done"] = int(r[0]["done"] or 0) if r else 0
        self.exit = threading.Event()
        self.paused = False
        self.run_id = None
        self._sc = (0.0, False)
        self._buf, self._lock = [], threading.Lock()
        self._ph_run = None
        self._reap_t = 0

    @staticmethod
    def pick_id():
        """Same id after every restart (one card per machine). A 2nd copy running on the same machine gets '-2'."""
        base = re.sub(r"[^A-Za-z0-9_.\-]", "", HOST)[:100] or "machine"
        for n in range(1, 10):
            wid = base if n == 1 else "{}-{}".format(base, n)
            r = q("SELECT TIMESTAMPDIFF(SECOND, last_seen, NOW()) ago, state FROM spf_hub_workers WHERE worker_id=%s", (wid,))
            if not r or r[0]["state"] == "offline" or r[0]["ago"] is None or r[0]["ago"] > 3 * HEARTBEAT:
                x("UPDATE spf_hub_tasks SET status='pending', worker=NULL, claimed_at=NULL WHERE status='working' AND worker=%s",
                  (wid,))                      # left over from a crash of this machine
                x("UPDATE spf_hub_workers SET command='' WHERE worker_id=%s AND command<>'pause'", (wid,))
                return wid
        return "{}-{}".format(base, uuid.uuid4().hex[:4])

    # ---- log + heartbeat (own thread, own DB connection) ----
    def log(self, msg):
        msg = str(msg)
        print(msg)
        lvl = "warn" if re.search(r"(^|\s)!|ERROR|blocked|could not|failed", msg) else ""
        with self._lock:
            for line in msg.splitlines():
                if line.strip():
                    self._buf.append((self.run_id, HOST, time.strftime("%Y-%m-%d %H:%M:%S"), lvl, line.strip()[:600]))

    def flush(self):
        with self._lock:
            rows, self._buf = self._buf, []
        if rows:
            try:
                xmany("INSERT INTO spf_hub_log (run_id, host, at, level, msg) VALUES (%s,%s,%s,%s,%s)", rows)
            except Exception:
                with self._lock:
                    self._buf = rows[-300:] + self._buf

    def beat(self):
        i = self.info
        x("INSERT INTO spf_hub_workers (worker_id, host, user_name, state, run_id, institute, done, version, started_at, last_seen) "
          "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,NOW(),NOW()) ON DUPLICATE KEY UPDATE host=VALUES(host), user_name=VALUES(user_name), state=VALUES(state), run_id=VALUES(run_id), "
          "institute=VALUES(institute), done=VALUES(done), last_seen=NOW()",
          (self.id, HOST, USER, i["state"], i["run_id"], (i["institute"] or "")[:255], i["done"], HUB_VERSION))
        r = q("SELECT command FROM spf_hub_workers WHERE worker_id=%s", (self.id,))
        self.paused = bool(r and r[0]["command"] == "pause")

    def reap(self):
        """SPOCs held by a machine that went silent go back to the queue."""
        if time.time() - self._reap_t < 60:
            return
        self._reap_t = time.time()
        n = x("UPDATE spf_hub_tasks t LEFT JOIN spf_hub_workers w ON w.worker_id = t.worker "
              "SET t.status='pending', t.worker=NULL, t.claimed_at=NULL "
              "WHERE t.status='working' AND (w.worker_id IS NULL OR w.last_seen < NOW() - INTERVAL %s SECOND)",
              (STALE_SECONDS,))
        if n:
            hub_log("{} SPOC(s) from a machine that went offline are back in the queue".format(n), None, "warn")

    def heartbeat_loop(self):
        own_link()
        while not self.exit.is_set():
            try:
                if BEAT_FILE:                                  # first, and without the database: "this process is alive and running"
                    try:
                        with open(BEAT_FILE + ".tmp", "w") as bf:
                            bf.write(str(time.time()))
                        os.replace(BEAT_FILE + ".tmp", BEAT_FILE)      # atomic: the watchdog never reads a half-written file
                    except OSError:
                        pass
                if FAULT_FH:
                    faulthandler.dump_traceback_later(40, file=FAULT_FH)      # re-armed on every heartbeat; fires only if they stop
                self.beat()
                self.flush()
                self.reap()
            except Exception as e:
                print("   ! heartbeat:", e)
            self.exit.wait(HEARTBEAT)

    # ---- stop switch, read from the database ----
    def should_stop(self):
        if self.exit.is_set() or self.paused:
            return True
        now = time.time()
        if now - self._sc[0] < 1:
            return self._sc[1]
        try:
            r = q("SELECT status FROM spf_hub_runs WHERE id=%s", (self.run_id,))
            stop = (not r) or r[0]["status"] != "running"
        except Exception:
            stop = False
        self._sc = (now, stop)
        return stop

    def release(self, ids):
        ids = list(ids)
        self.info.update(state="stopping", institute="")
        for ch in chunks(ids, 500):
            x("UPDATE spf_hub_tasks SET status='pending', worker=NULL, claimed_at=NULL "
              "WHERE id IN ({}) AND status='working' AND worker=%s".format(",".join(["%s"] * len(ch))), ch + [self.id])

    def release_all(self):
        try:
            x("UPDATE spf_hub_tasks SET status='pending', worker=NULL, claimed_at=NULL WHERE status='working' AND worker=%s",
              (self.id,))
        except Exception:
            pass

    # ---- queue ----
    def claim(self):
        # every running date gets its share: the date with the fewest SPOCs being worked on right now is served first
        # (ties by id), so two running dates are processed side by side instead of one after the other
        for run in q("SELECT r.id, r.options FROM spf_hub_runs r WHERE r.status='running' "
                     "ORDER BY (SELECT COUNT(*) FROM spf_hub_tasks w WHERE w.run_id=r.id AND w.status='working'), r.id"):
            for _ in range(6):
                r = q("SELECT inst_key FROM spf_hub_tasks WHERE run_id=%s AND status='pending' ORDER BY id LIMIT 1",
                      (run["id"],))
                if not r:
                    break
                n = x("UPDATE spf_hub_tasks SET status='working', worker=%s, claimed_at=NOW() "
                      "WHERE run_id=%s AND status='pending' AND inst_key=%s", (self.id, run["id"], r[0]["inst_key"]))
                if n:
                    return run, r[0]["inst_key"]
            self.try_finish(run["id"])
        return None

    def try_finish(self, run_id):
        n = x("UPDATE spf_hub_runs SET status='finished', finished_at=NOW() WHERE id=%s AND status='running' "
              "AND NOT EXISTS (SELECT 1 FROM spf_hub_tasks WHERE run_id=%s AND status IN ('pending','working'))",
              (run_id, run_id))
        if n:
            self.log("Run finished - every SPOC is checked")
            self.flush()

    def placeholders(self, run_id):
        if self._ph_run == run_id:
            return
        rows = q("SELECT institute AS Institute, email AS Email FROM spf_hub_tasks WHERE run_id=%s", (run_id,))
        df = pd.DataFrame(rows, columns=["Institute", "Email"])
        fake = sf.detect_placeholder_domains(df)
        if fake:
            self.log("Ignoring placeholder email domains: " + ", ".join(sorted(fake)))
        self._ph_run = run_id

    def save(self, t, res, site, how, contact):
        return x("UPDATE spf_hub_tasks SET status='done', found_name=%s, matched_by=%s, found_mobile=%s, found_landline=%s, "
                 "found_email=%s, found_designation=%s, verification=%s, confidence=%s, source_url=%s, official_site=%s, "
                 "site_found_by=%s, inst_contact=%s, checked_at=NOW(), error=NULL "
                 "WHERE id=%s AND status='working' AND worker=%s",
                 (s_(res.get("Found Name"))[:255], s_(res.get("Matched By"))[:120], s_(res.get("Found Mobile"))[:60],
                  s_(res.get("Found Landline"))[:60], s_(res.get("Found Email"))[:255],
                  s_(res.get("Found Designation"))[:255], s_(res.get("Verification Status"))[:80],
                  s_(res.get("Confidence"))[:12], s_(res.get("Source URL")), (site or "")[:255], (how or "")[:255],
                  (contact or "")[:255], t["id"], self.id))

    def interruptible(self, fn):
        """Run fn in a helper thread and watch the stop switch every second -> (result, aborted).
        A Stop / Pause makes the worker walk away from a slow crawl or search at once."""
        box = {}

        def target():
            try:
                box["v"] = fn()
            except Exception as e:
                box["e"] = e
        th = threading.Thread(target=target, daemon=True)
        th.start()
        while th.is_alive():
            th.join(1)
            if self.should_stop():
                return None, True
        if "e" in box:
            raise box["e"]
        return box.get("v"), False

    def work(self, run, key):
        opts = json.loads(run.get("options") or "{}")
        self.run_id, self._sc = run["id"], (0.0, False)
        tasks = q("SELECT * FROM spf_hub_tasks WHERE run_id=%s AND inst_key=%s AND status='working' AND worker=%s "
                  "ORDER BY id", (run["id"], key, self.id))
        if not tasks:
            return
        self.placeholders(run["id"])
        sf.NO_SEARCH = bool(opts.get("no_search"))
        sf.SKIP_SEARCH_CACHE = bool(opts.get("recheck") or opts.get("recrawl"))
        t0 = tasks[0]
        inst, dist, st = t0["institute"], t0["district"], t0["state"]
        self.info.update(state="finding website", run_id=run["id"], institute=inst)
        self.log("[{}]  {} SPOC(s)".format(inst, len(tasks)))
        # website = ICP website_url (copied into spf_hub_tasks.website when the run was created)
        website = next((sf.clean_website(t["website"]) for t in tasks if sf.clean_website(t["website"])), None)
        emails = []
        for t in tasks:
            emails += sf.EMAIL_RE.findall("{} {}".format(t["email"], t["inst_email"]))
        if opts.get("recrawl"):
            sf.forget_site(None, inst, dist, st)
        if website:      # ICP website_url is authoritative - never replaced by a guessed / searched website
            site = website if re.match(r"^https?://", website, re.I) else "https://" + website
            how = "ICP website_url"
        else:            # fallback only when the ICP row has no usable website_url
            site, how = sf.find_official_site(inst, dist, st, emails, website)
        if site and opts.get("recrawl"):
            sf.forget_site(site, inst, dist, st)
        self.log("   site: {}  [{}]".format(site or "NOT FOUND", how))
        if self.should_stop():
            self.release(t["id"] for t in tasks)
            self.log("   stopped - {} SPOC(s) back in the queue".format(len(tasks)))
            return
        pages = []
        if site:
            self.info["state"] = "crawling"
            try:
                pages, _aborted = self.interruptible(lambda: list(sf.crawl_site(site, int(opts.get("pages") or sf.DEFAULT_MAX_PAGES))))
                pages = pages or []
            except Exception as e:
                self.log("   ! crawl error ({}) - using pages read so far".format(e))
                cached = sf.load_crawl(site)
                pages = list(cached["pages"]) if cached else []
        if self.should_stop():
            self.release(t["id"] for t in tasks)
            self.log("   stopped - pages read so far are kept on {}; {} SPOC(s) back in the queue".format(HOST, len(tasks)))
            return
        self.info["state"] = "matching SPOCs"
        sf.use_site(pages)
        contact = sf.institute_contact(pages) or "; ".join(dict.fromkeys(v for v in (t0["inst_mobile"], t0["inst_email"]) if v))
        site_failed = ((not site) and str(how).startswith("could not open")) or \
                      (bool(site) and not pages and how == "ICP website_url")
        auto = opts.get("auto_upload") or "off"
        for n, t in enumerate(tasks):
            if self.should_stop():
                left = [x_["id"] for x_ in tasks[n:]]
                self.release(left)
                self.log("   stopped - {} SPOC(s) back in the queue".format(len(left)))
                return
            try:
                res, _aborted = self.interruptible(lambda: sf.find_contact_for_row(
                    {"SPOC Name": t["spoc_name"], "Designation": t["designation"]}, pages,
                    inst, bool(opts.get("no_search")), site=site))
                if _aborted:
                    left = [x_["id"] for x_ in tasks[n:]]
                    self.release(left)
                    self.log("   stopped - {} SPOC(s) back in the queue".format(len(left)))
                    return
            except Exception as e:
                x("UPDATE spf_hub_tasks SET status='error', error=%s, checked_at=NOW() WHERE id=%s AND worker=%s",
                  (str(e)[:2000], t["id"], self.id))
                self.log("   ! error on {}: {}".format(t["spoc_name"], e))
                continue
            if site_failed and res.get("Verification Status") in ("Not found on official site", ""):
                res["Verification Status"] = "Website could not be opened"
            if not self.save(t, res, site, how, contact):
                continue                                   # taken back meanwhile (machine marked offline)
            self.info["done"] += 1
            line = "   {}: {} | {} | {} | {}".format(res.get("Clean Name") or t["spoc_name"], res.get("Found Mobile") or "-",
                                                   res.get("Found Landline") or "-", res.get("Found Email") or "-",
                                                   res.get("Verification Status"))
            if auto in ("fill", "replace"):
                t.update(found_mobile=res.get("Found Mobile") or "", found_email=res.get("Found Email") or "",
                         found_landline=res.get("Found Landline") or "", verification=res.get("Verification Status") or "",
                         confidence=res.get("Confidence") or "")
                changed, why, skip = upload_spoc(t, {k: t[c] for k, c in FOUND_COL.items()}, auto,
                                                 "auto ({})".format(HOST), "auto-" + auto, AUTO_UP)
                if changed:
                    line += "  -> uploaded " + ", ".join(changed) + ("  [unverified: fill only]" if t["verification"] != "Verified" else "")
                elif why:
                    line += "  (! upload failed: {})".format(why)
                elif skip and skip != "no useful contact data":
                    line += "  (not uploaded: {})".format(skip)
            self.log(line)
        self.flush()
        self.try_finish(run["id"])

    def loop(self):
        own_link()
        sf.LOG_HOOK = self.log
        sf.STOP_HOOK = self.should_stop
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()
        self.log("Worker {} ready (spoc_finder {})".format(self.id, sf.SCRIPT_VERSION.split(" ")[0]))
        while not self.exit.is_set():
            if self.paused:
                self.info.update(state="paused", institute="")
                self.exit.wait(5)
                continue
            try:
                job = self.claim()
            except Exception as e:
                self.info["state"] = "database error"
                print("   ! queue:", e)
                self.exit.wait(10)
                continue
            if not job:
                self.info.update(state="idle", institute="", run_id=None)
                self.run_id = None
                self.exit.wait(6)
                continue
            try:
                self.work(*job)
            except Exception as e:
                self.log("   ! {} - its SPOCs go back to the queue".format(e))
                self.release_all()
                self.exit.wait(3)
        self.shutdown()

    def shutdown(self):
        self.exit.set()
        self.release_all()
        try:
            self.flush()
            x("UPDATE spf_hub_workers SET state='offline', institute='', last_seen=NOW() WHERE worker_id=%s", (self.id,))
        except Exception:
            pass


WORKER = None

# ============================================================================= dashboard API
app = FastAPI(title="SPOC Finder Hub API")
# The Next.js frontend normally proxies /api/* to this server (see frontend/next.config.mjs), so CORS is only
# needed when the browser calls this API directly (NEXT_PUBLIC_API_URL set). Allowed origins come from .env.
FRONTEND_URL = env("FRONTEND_URL", "http://localhost:3000")
CORS_ORIGINS = [o.strip() for o in env("FRONTEND_ORIGINS", "http://localhost:3000,http://127.0.0.1:3000").split(",") if o.strip()]
# ---- sign-in and role-based access ----
# A signed token (HMAC) is issued by /api/login and checked on EVERY /api call: the admin may call everything, a sales user only
# the endpoints in SALES_PATHS and only for their own sales id (see own_sales). Set SPOC_AUTH_SECRET in .env for your own secret.
AUTH_SECRET = (env("SPOC_AUTH_SECRET") or hashlib.sha256(
    ("spf-auth|{}|{}".format(env("DB_PASSWORD", env("DB_PASS")), env("DB_NAME"))).encode()).hexdigest()).encode()
TOKEN_HOURS = int(env("SPOC_TOKEN_HOURS", "12"))
SALES_PATHS = ("/api/mine", "/api/mine/run", "/api/mine/reports", "/api/mine/statuses", "/api/mine/export.csv", "/api/mine/control")
FAILS = {}                                       # ip -> [time of each wrong login]


def make_token(role, uid):
    body = base64.urlsafe_b64encode(json.dumps({"r": role, "i": uid, "e": int(time.time()) + TOKEN_HOURS * 3600}).encode()).decode()
    return body + "." + hmac.new(AUTH_SECRET, body.encode(), hashlib.sha256).hexdigest()


def read_token(tok):
    try:
        body, sig = (tok or "").split(".", 1)
        if not hmac.compare_digest(sig, hmac.new(AUTH_SECRET, body.encode(), hashlib.sha256).hexdigest()):
            return None
        u = json.loads(base64.urlsafe_b64decode(body.encode()))
        return u if u.get("e", 0) > time.time() and u.get("r") in ("admin", "sales") else None
    except Exception:
        return None


def own_sales(request, sid):
    """A sales user may only ask for their own sales id; the admin for any."""
    u = request.state.user
    if u["r"] != "admin" and str(u["i"]) != (sid or "").strip():
        raise HTTPException(403, "You can only see your own data.")


@app.middleware("http")
async def auth_mw(request: Request, call_next):
    path = request.url.path
    if request.method == "OPTIONS" or not path.startswith("/api/") or path == "/api/login":
        return await call_next(request)
    head = request.headers.get("authorization", "")
    u = read_token(head[7:] if head.lower().startswith("bearer ") else request.query_params.get("token", ""))   # ?token= for CSV download links
    if not u:
        return JSONResponse({"detail": "Please sign in."}, status_code=401)
    if u["r"] != "admin" and path.rstrip("/") not in SALES_PATHS:
        return JSONResponse({"detail": "This is for the admin only."}, status_code=403)
    request.state.user = u
    return await call_next(request)


app.add_middleware(CORSMiddleware, allow_origins=CORS_ORIGINS, allow_credentials=False,
                   allow_methods=["GET", "POST"], allow_headers=["Content-Type", "Authorization"])
_cache = {}
BULK = {"running": False, "run_id": None, "done": 0, "total": 0, "changed": 0, "msg": "", "counts": {}, "last_error": ""}


def cached(key, ttl, fn):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    v = fn()
    _cache[key] = (time.time(), v)
    return v


def int0(v):
    try:
        return int(v or 0)
    except (TypeError, ValueError):
        return 0


@app.get("/")
def index():
    return {"app": "SPOC Finder Hub API", "version": HUB_VERSION, "machine": HOST, "frontend": FRONTEND_URL}


@app.get("/api/state")
def api_state(run: str = "", since: int = 0):
    workers = q("SELECT worker_id, host, user_name, state, run_id, institute, done, command, version, "
                "TIMESTAMPDIFF(SECOND, last_seen, NOW()) AS ago FROM spf_hub_workers "
                "WHERE last_seen > NOW() - INTERVAL 1 DAY ORDER BY host, worker_id")
    for w in workers:
        w["online"] = w["ago"] is not None and w["ago"] < 60 and w["state"] != "offline"
        w["me"] = bool(WORKER and w["worker_id"] == WORKER.id)
    runs = q("SELECT id, run_code, title, status, total, created_by, created_at, changed_by, changed_at, finished_at "
             "FROM spf_hub_runs ORDER BY id DESC LIMIT 40")
    if runs:
        ids = [r["id"] for r in runs]
        cnt = {}
        for c in q("SELECT run_id, status, COUNT(*) n FROM spf_hub_tasks WHERE run_id IN ({}) GROUP BY run_id, status"
                   .format(",".join(["%s"] * len(ids))), ids):
            cnt.setdefault(c["run_id"], {})[c["status"]] = int(c["n"])
        for r in runs:
            c = cnt.get(r["id"], {})
            r["done"] = c.get("done", 0) + c.get("error", 0)
            r["working"] = c.get("working", 0)
            r["pending"] = c.get("pending", 0)
    sel = None
    rid = int0(run)
    if not rid and runs:
        rid = next((r["id"] for r in runs if r["status"] == "running"), runs[0]["id"])
    if rid:
        sel = next((dict(r) for r in runs if r["id"] == rid), None)
        if sel is None:
            got = q("SELECT * FROM spf_hub_runs WHERE id=%s", (rid,))
            sel = got[0] if got else None
    if sel:
        sel["options"] = json.loads(q("SELECT options FROM spf_hub_runs WHERE id=%s", (rid,))[0]["options"] or "{}")
        groups = q("SELECT CASE WHEN status='done' THEN COALESCE(NULLIF(verification,''),'Done') WHEN status='error' "
                   "THEN 'Error' WHEN status='working' THEN 'Being checked' WHEN status='cancelled' THEN 'Cancelled' "
                   "ELSE 'Waiting' END AS v, COUNT(*) n, SUM(found_mobile<>'') m, SUM(found_email<>'') e, "
                   "SUM(found_landline<>'') l FROM spf_hub_tasks WHERE run_id=%s GROUP BY v", (rid,))
        sel["groups"] = [{"v": g["v"], "n": int0(g["n"])} for g in groups]
        sel["total"] = sum(int0(g["n"]) for g in groups)
        sel["mobiles"] = sum(int0(g["m"]) for g in groups)
        sel["emails"] = sum(int0(g["e"]) for g in groups)
        sel["landlines"] = sum(int0(g["l"]) for g in groups)
        sel["uploaded"] = int0(q("SELECT COUNT(DISTINCT task_id) n FROM spf_hub_uploads WHERE run_id=%s AND undone_at IS NULL",
                                 (rid,))[0]["n"])
        sel["by_machine"] = [{"host": r["mhost"] or "?", "n": int0(r["n"])} for r in q(
            "SELECT COALESCE(w.host, t.worker) mhost, COUNT(*) n FROM spf_hub_tasks t "
            "LEFT JOIN spf_hub_workers w ON w.worker_id=t.worker WHERE t.run_id=%s AND t.status IN ('done','error') "
            "AND t.worker IS NOT NULL GROUP BY mhost ORDER BY n DESC", (rid,))]
        sel["working_on"] = [{"host": r["mhost"] or "?", "institute": r["inst"], "n": int0(r["n"])} for r in q(
            "SELECT COALESCE(w.host, t.worker) mhost, t.institute inst, COUNT(*) n FROM spf_hub_tasks t "
            "LEFT JOIN spf_hub_workers w ON w.worker_id=t.worker WHERE t.run_id=%s AND t.status='working' "
            "GROUP BY mhost, inst", (rid,))]
    if since <= 0:
        log = list(reversed(q("SELECT id, run_id, host, at, level, msg FROM spf_hub_log ORDER BY id DESC LIMIT 250")))
    else:
        log = q("SELECT id, run_id, host, at, level, msg FROM spf_hub_log WHERE id > %s ORDER BY id LIMIT 500", (since,))
    return {"me": {"host": HOST, "user": USER, "worker": WORKER.id if WORKER else None,
                   "paused": bool(WORKER and WORKER.paused), "version": HUB_VERSION},
            "db": {"name": DBCFG["database"], "host": DBCFG["host"], "problems": S["problems"],
                   "can_upload": bool(S["save"]), "save_cols": S["save"]},
            "workers": workers, "runs": runs, "run": sel, "log": log, "bulk": BULK, "auto_upload": AUTO_UP}


# ---- control: these are what every system obeys ----
def set_run_status(rid, new, allowed):
    n = x("UPDATE spf_hub_runs SET status=%s, changed_by=%s, changed_at=NOW() WHERE id=%s AND status IN ({})"
          .format(",".join(["%s"] * len(allowed))), [new, ME, rid] + list(allowed))
    return n


def release_working(rid):
    """Stop = every SPOC being checked goes back to the queue at once; a worker that is still finishing it
    can no longer save or upload it (its save needs status='working')."""
    return x("UPDATE spf_hub_tasks SET status='pending', worker=NULL, claimed_at=NULL WHERE run_id=%s AND status='working'", (rid,))


@app.post("/api/stop_all")
def api_stop_all():
    running = q("SELECT id FROM spf_hub_runs WHERE status='running'")
    for r in running:
        set_run_status(r["id"], "stopped", ["running"])
        release_working(r["id"])
        hub_log("STOPPED EVERYWHERE by {}".format(ME), r["id"], "warn")
    return {"ok": True, "stopped": len(running)}


def paused_ids():
    got = q("SELECT v FROM spf_hub_settings WHERE k='paused_ids'")
    try:
        return [int(i) for i in json.loads(got[0]["v"])] if got else []
    except (ValueError, TypeError):
        return []


def store_paused(ids):
    x("INSERT INTO spf_hub_settings (k, v, changed_by, changed_at) VALUES ('paused_ids',%s,%s,NOW()) "
      "ON DUPLICATE KEY UPDATE v=VALUES(v), changed_by=VALUES(changed_by), changed_at=NOW()", (json.dumps(ids), ME))


def pause_others(keep_ids, why):
    """Only the date(s) in keep_ids may run: every other running date is paused (its unfinished SPOCs go back to the queue)."""
    keep, n = set(keep_ids), 0
    for r in q("SELECT id FROM spf_hub_runs WHERE status='running'"):
        if r["id"] not in keep and set_run_status(r["id"], "stopped", ["running"]):
            release_working(r["id"])
            hub_log("PAUSED - {}".format(why), r["id"], "warn")
            n += 1
    return n


class PauseReq(BaseModel):
    run: int = 0
    runs: List[int] = []


@app.post("/api/pause_all")
def api_pause_all(req: Optional[PauseReq] = None, keep: int = 1):
    """PAUSE: with run/runs given only those dates stop (on every machine, unfinished SPOCs go back to the queue) and every other
    running date carries on. With none given, every running date stops.
    keep=0: do not remember them for the RESUME button."""
    want = set((req.runs if req else []) or ([req.run] if req and req.run else []))
    done = []
    for r in q("SELECT id FROM spf_hub_runs WHERE status='running'"):
        if want and r["id"] not in want:
            continue
        if set_run_status(r["id"], "stopped", ["running"]):
            release_working(r["id"])
            hub_log("PAUSED by {}".format(ME) if want else "PAUSED EVERYWHERE by {}".format(ME), r["id"], "warn")
            done.append(r["id"])
    if done and keep:
        store_paused(sorted(set(paused_ids()) | set(done)))
    return {"ok": True, "paused": len(done)}


class ResumeReq(BaseModel):
    run: int = 0
    runs: List[int] = []


@app.post("/api/resume_all")
def api_resume_all(req: ResumeReq):
    """RESUME: the date(s) being shown carry on; other running dates are left alone. Only when no date is given do the
    dates that PAUSE stopped carry on. The remembered paused list keeps the other dates, so a later resume-all still works."""
    ids = req.runs or ([req.run] if req.run else []) or paused_ids()
    n = 0
    for rid in ids:
        if set_run_status(rid, "running", ["stopped"]):
            x("UPDATE spf_hub_runs SET finished_at=NULL WHERE id=%s", (rid,))
            hub_log("RESUMED on every system by {}".format(ME), rid)
            n += 1
    store_paused([i for i in paused_ids() if i not in set(ids)])
    restarted = ensure_worker() if n else False
    return {"ok": True, "resumed": n, "paused_others": 0, "worker_restarted": restarted}


@app.post("/api/run/{rid}/{action}")
def api_run_action(rid: int, action: str):
    if action == "stop":
        if set_run_status(rid, "stopped", ["running"]):
            release_working(rid)
            hub_log("STOPPED EVERYWHERE by {}".format(ME), rid, "warn")
    elif action == "resume":
        if set_run_status(rid, "running", ["stopped", "finished"]):
            x("UPDATE spf_hub_runs SET finished_at=NULL WHERE id=%s", (rid,))
            hub_log("RESUMED on every system by {}".format(ME), rid)
    elif action == "retry_errors":
        n = x("UPDATE spf_hub_tasks SET status='pending', worker=NULL, error=NULL WHERE run_id=%s AND status='error'", (rid,))
        if n:
            set_run_status(rid, "running", ["stopped", "finished"])
            hub_log("{} SPOC(s) with errors queued again by {}".format(n, ME), rid)
    elif action == "close":
        set_run_status(rid, "closed", ["running", "stopped", "finished"])
        n = x("UPDATE spf_hub_tasks SET status='cancelled', worker=NULL WHERE run_id=%s AND status IN ('pending','working')",
              (rid,))
        hub_log("Run closed by {} - {} unchecked SPOC(s) cancelled".format(ME, n), rid)
    elif action == "delete":
        got = q("SELECT status FROM spf_hub_runs WHERE id=%s", (rid,))
        if not got:
            raise HTTPException(404, "Job not found")
        if got[0]["status"] == "running":
            raise HTTPException(409, "This job is running - press PAUSE first, then delete it.")
        restored, kept = 0, []
        for u in q("SELECT * FROM spf_hub_uploads WHERE run_id=%s AND undone_at IS NULL ORDER BY id DESC", (rid,)):   # newest first
            ok, why = revert_upload_row(u)
            if ok:
                restored += 1
            else:
                kept.append("SPOC #{} {}: {}".format(u["spoc_id"], u["field"], why))
        x("DELETE FROM spf_hub_tasks WHERE run_id=%s", (rid,))
        x("DELETE FROM spf_hub_log WHERE run_id=%s", (rid,))
        x("DELETE FROM spf_hub_runs WHERE id=%s", (rid,))          # spf_hub_uploads rows stay as the history (marked undone)
        hub_log("Job #{} deleted by {} - {} uploaded value(s) put back in CASPA{}".format(
            rid, ME, restored, ", {} left as they were changed after the upload".format(len(kept)) if kept else ""), None)
        return {"ok": True, "restored": restored, "kept": len(kept), "kept_list": kept[:20]}
    else:
        raise HTTPException(400, "Unknown action")
    return {"ok": True}


@app.post("/api/worker/{wid}/{cmd}")
def api_worker(wid: str, cmd: str):
    if cmd not in ("pause", "resume"):
        raise HTTPException(400, "Unknown command")
    x("UPDATE spf_hub_workers SET command=%s WHERE worker_id=%s", ("pause" if cmd == "pause" else "", wid))
    host = (q("SELECT host FROM spf_hub_workers WHERE worker_id=%s", (wid,)) or [{"host": wid}])[0]["host"]
    hub_log("{} {} by {}".format(host, "paused" if cmd == "pause" else "resumed", ME), None)
    if WORKER and wid == WORKER.id:
        WORKER.paused = cmd == "pause"
    return {"ok": True}


# ---- run creation helpers (kept for the worker queue, the process API and the old endpoints) ----
@app.get("/api/options")
def api_options():
    def load():
        fr = from_sql()
        out = {"states": [{"v": r["v"], "n": int0(r["n"])} for r in q(
            "SELECT {} v, COUNT(*) n {} GROUP BY v ORDER BY v LIMIT 300".format(E("state"), fr)) if r["v"]]}
        for key in ("call_status", "spoc_status"):
            out[key] = [{"v": r["v"], "n": int0(r["n"])} for r in q(
                "SELECT {} v, COUNT(*) n FROM {} s GROUP BY v ORDER BY n DESC LIMIT 300".format(
                    scol(key), qi(SPOC_TABLE))) if r["v"]] if scol(key) else []
        out["has"] = {k: bool(scol(k)) for k in ("call_status", "spoc_status", "mobile", "email")}
        out["extra"] = [{"k": k, "group": EXTRA_FILTERS[k][0], "label": EXTRA_FILTERS[k][1]} for k in S["flt"]]
        out["call_date"] = bool(S.get("calldate"))
        return out
    return cached("options", 600, load)


@app.get("/api/institutes")
def api_institutes():
    def load():
        return [{"v": r["v"], "n": int0(r["n"])} for r in q(
            "SELECT {0} v, COUNT(*) n {1} GROUP BY v ORDER BY n DESC, v LIMIT 60000".format(E("institute"), from_sql())) if r["v"]]
    return cached("institutes", 600, load)


@app.get("/api/fvals")
def api_fvals(k: str):
    expr = S["flt"].get(k)
    if not expr:
        raise HTTPException(404, "Unknown filter")
    def load():
        return [{"v": r["v"], "n": int0(r["n"])} for r in q(
            "SELECT TRIM({0}) v, COUNT(*) n {1} GROUP BY v ORDER BY v LIMIT 1500".format(expr, from_sql()))
            if r["v"] and r["v"].lower() not in BLANKS]
    return cached("fv_" + k, 600, load)


class DistReq(BaseModel):
    states: List[str] = []


@app.post("/api/districts")
def api_districts(req: DistReq):
    st = [s for s in req.states if isinstance(s, str)][:200]
    w, a = ("", [])
    if st:
        w, a = " WHERE {} IN ({})".format(E("state"), ",".join(["%s"] * len(st))), st
    rows = q("SELECT {} v, COUNT(*) n {}{} GROUP BY v ORDER BY v LIMIT 1500".format(E("district"), from_sql(), w), a)
    return [{"v": r["v"], "n": int0(r["n"])} for r in rows if r["v"]]


@app.post("/api/preview")
def api_preview(f: Filters):
    where, a = build_where(f)
    total = int0(q("SELECT COUNT(*) n " + from_sql() + where, a)[0]["n"])
    rows = q(select_sql() + where + " ORDER BY institute, spoc_id LIMIT 30", a) if total else []
    return {"total": total, "rows": rows, "max": MAX_SPOCS_PER_RUN}


class NewRun(BaseModel):
    filters: Filters
    title: str = ""
    pages: int = 300
    no_search: bool = False
    recheck: bool = False
    recrawl: bool = False
    auto_upload: str = "off"


@app.post("/api/run")
def api_new_run(req: NewRun):
    return create_run(req, ME)


def make_tasks(rows, busy):
    """SPOC rows -> queue tuples. SPOCs already waiting in another job (busy) are skipped."""
    tasks, skipped_busy, no_inst = [], 0, 0
    for r in rows:
        sid = str(r["spoc_id"])
        if sid in busy:
            skipped_busy += 1
            continue
        website = sf.clean_website(r["website"]) or ""     # r["website"] = ICP website_url (join clientid = icp.id)
        inst = s_(r["institute"])
        status, verification = "pending", ""
        if not inst:
            dom = (re.sub(r"^www\.", "", re.sub(r"^[a-z]+://", "", website.lower()).split("/")[0]) if website
                   else email_domain("{} {}".format(r["email"], r["inst_email"])))
            if dom:
                inst = dom
                website = website or dom
            else:
                status, verification = "done", sf.NO_INSTITUTE
                no_inst += 1
        tasks.append((sid, s_(r["clientid"])[:40], inst.lower()[:191], inst[:255], s_(r["state"])[:120],
                      s_(r["district"])[:120], s_(r["spoc_name"])[:255], s_(r["designation"])[:255],
                      s_(r["email"])[:255], s_(r["mobile"])[:60], s_(r["call_status"])[:120], website[:255],
                      s_(r["inst_email"])[:255], s_(r["inst_mobile"])[:120], status, verification))
    return tasks, skipped_busy, no_inst


def create_run(req, by, exclude_days=0, cap=False, extra_opts=None, takeover=False):
    where, a = build_where(req.filters)
    if exclude_days:       # skip SPOCs already checked recently (used by auto mode)
        where += (" AND " if where else " WHERE ") + (
            "NOT EXISTS (SELECT 1 FROM spf_hub_tasks z WHERE z.spoc_id = {} AND z.status IN ('done','error') "
            "AND z.checked_at > NOW() - INTERVAL %s DAY)".format(scol("id")))
        a = a + [int(exclude_days)]
    rows = q(select_sql() + where + " ORDER BY institute, spoc_id LIMIT %s", a + [MAX_SPOCS_PER_RUN + 1])
    if not rows:
        raise HTTPException(400, "No SPOCs match these filters.")
    if len(rows) > MAX_SPOCS_PER_RUN:
        if not cap:
            raise HTTPException(400, "More than {:,} SPOCs match - narrow the filters.".format(MAX_SPOCS_PER_RUN))
        rows = rows[:MAX_SPOCS_PER_RUN]
    skipped_done = 0
    if takeover:
        have = set()
        all_ids = [str(r["spoc_id"]) for r in rows]
        for ch in chunks(all_ids, 2000):
            for t in q("SELECT t.spoc_id FROM spf_hub_tasks t JOIN (SELECT t2.spoc_id sid, MAX(t2.id) mid FROM spf_hub_tasks t2 "
                       "JOIN spf_hub_runs r2 ON r2.id=t2.run_id WHERE r2.status<>'closed' GROUP BY t2.spoc_id) m ON m.mid=t.id "
                       "WHERE t.status='done' AND t.spoc_id IN ({})".format(",".join(["%s"] * len(ch))), ch):
                have.add(str(t["spoc_id"]))
        skipped_done = len(have)
        rows = [r for r in rows if str(r["spoc_id"]) not in have]
        if not rows:
            raise HTTPException(400, "All {} matching SPOCs are already completed.".format(len(all_ids)))
    # takeover (a sales person's Run): SPOCs only WAITING in another job move into this run, so exactly the filtered SPOCs
    # are executed; only SPOCs being checked right now stay where they are. Normal runs skip everything already waiting.
    busy = {str(r["spoc_id"]) for r in q(
        "SELECT DISTINCT t.spoc_id FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id "
        "WHERE t.status IN ({}) AND r.status IN ('running','stopped')".format("'working'" if takeover else "'pending','working'"))}
    tasks, skipped_busy, no_inst = make_tasks(rows, busy)
    if not tasks:
        raise HTTPException(400, "All {} matching SPOCs are {}.".format(
            len(rows), "being checked right now" if takeover else "already waiting in another run"))
    code = "RUN_" + time.strftime("%Y%m%d_%H%M%S")
    auto = req.auto_upload if req.auto_upload in ("off", "fill", "replace") else "off"
    opts = {"pages": max(10, min(int(req.pages), 5000)), "no_search": req.no_search, "recheck": req.recheck,
            "recrawl": req.recrawl, "auto_upload": auto}
    opts.update(extra_opts or {})
    insts = len({t[2] for t in tasks})
    title = req.title.strip()[:200] or "{:,} SPOCs, {:,} institutes".format(len(tasks), insts)
    rid = xid("INSERT INTO spf_hub_runs (run_code, title, status, options, total, created_by, created_at, changed_by, changed_at) "
              "VALUES (%s,%s,'running',%s,%s,%s,NOW(),%s,NOW())", (code, title, json.dumps(opts), len(tasks), by, by))
    for ch in chunks(tasks, 500):
        xmany("INSERT INTO spf_hub_tasks (run_id, spoc_id, clientid, inst_key, institute, state, district, spoc_name, "
              "designation, email, mobile, call_status, website, inst_email, inst_mobile, status, verification) "
              "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", [(rid,) + t for t in ch])
    taken = 0
    if takeover:
        mine = [t[0] for t in tasks]
        for ch in chunks(mine, 2000):
            ph = ",".join(["%s"] * len(ch))
            for o in q("SELECT t.run_id, COUNT(*) n FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id WHERE t.run_id<>%s "
                       "AND t.status='pending' AND r.status IN ('running','stopped') AND t.spoc_id IN ({}) GROUP BY t.run_id".format(ph),
                       [rid] + ch):
                x("UPDATE spf_hub_runs SET total = GREATEST(total - %s, 0) WHERE id=%s", (int0(o["n"]), o["run_id"]))
                hub_log("{:,} waiting SPOC(s) moved to a sales person's own run (run #{})".format(int0(o["n"]), rid), o["run_id"])
            taken += x("DELETE t FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id WHERE t.run_id<>%s AND t.status='pending' "
                       "AND r.status IN ('running','stopped') AND t.spoc_id IN ({})".format(ph), [rid] + ch)
    hub_log("NEW RUN {} by {}: {:,} SPOCs, {:,} institutes, {} pages per site, auto-upload {}{}{}".format(
        code, by, len(tasks), insts, opts["pages"], auto,
        " - {} skipped (already waiting in another run)".format(skipped_busy) if skipped_busy else "",
        " - {} have no institute name".format(no_inst) if no_inst else ""), rid)
    return {"ok": True, "run_id": rid, "count": len(tasks), "skipped_busy": skipped_busy, "no_institute": no_inst, "taken_over": taken, "skipped_done": skipped_done}


DATE_RE = r"^\d{4}-\d{2}-\d{2}$"


def auto_dates():
    """Selected date range for the old auto mode (shared by all machines, stored in the database)."""
    got = {r["k"]: r["v"] for r in q("SELECT k, v FROM spf_hub_settings WHERE k IN ('auto_from','auto_to')")}
    d_from = got.get("auto_from") if "auto_from" in got else AUTO_DATE_FROM
    d_to = got.get("auto_to") if "auto_to" in got else AUTO_DATE_TO
    return (d_from if re.match(DATE_RE, d_from or "") else ""), (d_to if re.match(DATE_RE, d_to or "") else "")


class AutoDates(BaseModel):
    date_from: str = ""
    date_to: str = ""


@app.get("/api/auto")
def api_auto_get():
    f, t = auto_dates()
    return {"date_from": f, "date_to": t, "statuses": AUTO_STATUSES, "on": AUTO_ON,
            "date_ok": bool(S.get("calldate"))}


@app.post("/api/auto")
def api_auto_set(req: AutoDates):
    for v in (req.date_from, req.date_to):
        if v and not re.match(DATE_RE, v):
            raise HTTPException(400, "Date must look like 2026-10-07")
    if req.date_from and req.date_to and req.date_from > req.date_to:
        raise HTTPException(400, "'From' date is after 'To' date")
    for k, v in (("auto_from", req.date_from), ("auto_to", req.date_to)):
        x("INSERT INTO spf_hub_settings (k, v, changed_by, changed_at) VALUES (%s,%s,%s,NOW()) "
          "ON DUPLICATE KEY UPDATE v=VALUES(v), changed_by=VALUES(changed_by), changed_at=NOW()", (k, v, ME))
    hub_log("AUTO MODE date range set by {}: {} to {}".format(ME, req.date_from or "any", req.date_to or "any"), None)
    return {"ok": True}


# ============================================================================= PROCESS DASHBOARD
# date -> SAVE -> run is created (tasks pending, status running) -> every machine's worker claims them
PROCESS_LOCK = threading.Lock()


class ProcessSave(BaseModel):
    date_from: str = ""
    date_to: str = ""
    sales: str = ""                 # optional: only SPOCs assigned to this sales person


def parse_day(v):
    v = (v or "").strip()
    if not re.match(DATE_RE, v):
        return None
    try:
        datetime.date.fromisoformat(v)
    except ValueError:
        return None
    return v


def process_settings():
    got = {r["k"]: r["v"] for r in q("SELECT k, v FROM spf_hub_settings WHERE k IN ('process_from','process_to','process_saved_at')")}
    return {"date_from": got.get("process_from", ""), "date_to": got.get("process_to", ""), "saved_at": got.get("process_saved_at", "")}


def sales_and(sales, col):
    """The SQL " AND <col> IN (SPOC ids of this assigned sales person)" and its parameters, or ("", []) without a sales person.
    col is the spoc_id column of spf_hub_tasks (t.spoc_id / spoc_id)."""
    sales = (sales or "").strip()
    if not sales or not S["flt"].get("assigned_sales"):
        return "", []
    ids = sales_ids(sales)
    if len(ids) > BIG_IDS:
        w, a = build_where(Filters(sales=sales))
        return " AND {} IN (SELECT CAST({} AS CHAR) {}{})".format(col, scol("id"), from_sql(), w), a
    return " AND {} IN ({})".format(col, ",".join(["%s"] * len(ids))) if ids else " AND 1=0", list(ids)


def process_filters(d_from, d_to, sales=""):
    """Filters of the Process screen: the process call statuses and the call dates, optionally one assigned sales person."""
    return Filters(call_status=PROCESS_STATUSES, call_from=d_from, call_to=d_to, sales=(sales or "").strip())


def process_store(d_from, d_to):
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    for k, v in (("process_from", d_from), ("process_to", d_to), ("process_saved_at", now)):
        x("INSERT INTO spf_hub_settings (k, v, changed_by, changed_at) VALUES (%s,%s,%s,NOW()) "
          "ON DUPLICATE KEY UPDATE v=VALUES(v), changed_by=VALUES(changed_by), changed_at=NOW()", (k, v, ME))


def topup_run(rid, d_from, d_to, sales=""):
    """START on a date that already has a job: add the SPOCs that match the filters now but are not in the job yet
    (new call statuses, SPOCs added later). Results already found stay."""
    # SPOCs still waiting whose call status is no longer a process status leave the job, so the job always matches the count shown
    gone = x("DELETE FROM spf_hub_tasks WHERE run_id=%s AND status='pending' AND call_status NOT IN ({})".format(
        ",".join(["%s"] * len(PROCESS_STATUSES))), [rid] + PROCESS_STATUSES)
    if gone:
        x("UPDATE spf_hub_runs SET total = GREATEST(total - %s, 0) WHERE id=%s", (gone, rid))
        hub_log("{:,} waiting SPOC(s) removed - their call status is no longer processed".format(gone), rid)
    where, a = build_where(process_filters(d_from, d_to, sales))
    where += (" AND " if where else " WHERE ") + "CAST({} AS CHAR) NOT IN (SELECT spoc_id FROM spf_hub_tasks WHERE run_id=%s)".format(scol("id"))
    rows = q(select_sql() + where + " ORDER BY institute, spoc_id LIMIT %s", a + [rid, MAX_SPOCS_PER_RUN])
    if not rows:
        return 0
    busy = {str(r["spoc_id"]) for r in q(
        "SELECT DISTINCT t.spoc_id FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id "
        "WHERE t.run_id<>%s AND t.status IN ('pending','working') AND r.status IN ('running','stopped')", (rid,))}
    tasks, skipped_busy, _ = make_tasks(rows, busy)
    for ch in chunks(tasks, 500):
        xmany("INSERT INTO spf_hub_tasks (run_id, spoc_id, clientid, inst_key, institute, state, district, spoc_name, "
              "designation, email, mobile, call_status, website, inst_email, inst_mobile, status, verification) "
              "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", [(rid,) + t for t in ch])
    if tasks:
        x("UPDATE spf_hub_runs SET total = total + %s WHERE id=%s", (len(tasks), rid))
        hub_log("{:,} more SPOC(s) added to this process by {} (START again){}".format(
            len(tasks), ME, " - {} skipped, already waiting in another job".format(skipped_busy) if skipped_busy else ""), rid)
    return len(tasks)


@app.get("/api/process/preview")
def api_process_preview(date_from: str = "", date_to: str = "", sales: str = ""):
    # several tabs / the 5 s refresh ask the same question: answer it once per 4 seconds
    return cached("prv|{}|{}|{}".format(date_from, date_to, (sales or "").strip()), 4,
                  lambda: _process_preview(date_from, date_to, sales))


def _process_preview(date_from, date_to, sales):
    """What START would queue: SPOCs with a call date in the range and one of the process call statuses (PROCESS_STATUSES). Read only."""
    d_from, d_to = parse_day(date_from or date_to), parse_day(date_to or date_from)
    if not d_from or not d_to or d_from > d_to:
        raise HTTPException(400, "Select a valid date.")
    if not S.get("calldate"):
        raise HTTPException(400, "Call date column '{}' not found in {}".format(CALL_DATE_COL, SPOC_TABLE))
    where, a = build_where(process_filters(d_from, d_to, sales))
    total = int0(q("SELECT COUNT(*) n " + from_sql() + where, a)[0]["n"])
    by = [{"v": r["v"] or "(blank)", "n": int0(r["n"])} for r in q(
        "SELECT {} v, COUNT(*) n {}{} GROUP BY v ORDER BY n DESC".format(E("call_status"), from_sql(), where), a)]
    w_all, a_all = build_where(Filters(call_from=d_from, call_to=d_to, sales=(sales or "").strip()))
    all_total = int0(q("SELECT COUNT(*) n " + from_sql() + w_all, a_all)[0]["n"])
    site = icol("website")
    with_site = int0(q("SELECT COUNT(*) n " + from_sql() + where + " AND " + present_sql(site), a)[0]["n"]) if (site and total) else 0
    rows = q(select_sql() + where + " ORDER BY institute, spoc_id LIMIT 100", a) if total else []
    # START skips SPOCs already waiting in a job that is not one of these days' own jobs - count them the same way, so the numbers match
    own = [j["id"] for j in day_jobs(d_from, d_to)]
    busy_sql = ("SELECT DISTINCT t.spoc_id FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id "
                "WHERE t.status IN ('pending','working') AND r.status IN ('running','stopped')")
    if own:
        busy_sql += " AND t.run_id NOT IN ({})".format(",".join(["%s"] * len(own)))
    busy = int0(q("SELECT COUNT(*) n " + from_sql() + where + " AND CAST({} AS CHAR) IN ({})".format(scol("id"), busy_sql),
                  a + own)[0]["n"]) if total else 0
    # how far the job(s) of these days are for this selection (one sales person, or everybody)
    in_run = done = 0
    if own:
        sc, sa = sales_and(sales, "t.spoc_id")
        pr = q("SELECT COUNT(*) n, SUM(t.status='done') d FROM spf_hub_tasks t WHERE t.run_id IN ({}) AND t.call_status IN ({}){}".format(
            ",".join(["%s"] * len(own)), ",".join(["%s"] * len(PROCESS_STATUSES)), sc), own + PROCESS_STATUSES + sa)[0]
        in_run, done = int0(pr["n"]), int0(pr["d"])
    return {"date_from": d_from, "date_to": d_to, "total": total, "by_status": by, "statuses": PROCESS_STATUSES,
            "all_total": all_total, "with_website": with_site, "without_website": total - with_site,
            "busy_elsewhere": busy, "will_queue": total - busy, "in_run": in_run, "done": done,
            "rows": rows, "max": MAX_SPOCS_PER_RUN}


def day_jobs(d_from, d_to):
    """The process jobs of the days inside [d_from, d_to]: one job per day (the newest if there are several), closed ones left out."""
    out = {}
    for r in q("SELECT id, run_code, title, status, options, total, created_by, created_at, changed_by, changed_at "
               "FROM spf_hub_runs WHERE status<>'closed' ORDER BY id"):
        o = json.loads(r["options"] or "{}")
        if o.get("process") and o.get("date_from") and o.get("date_from") == o.get("date_to") and d_from <= o["date_from"] <= d_to:
            r["day"] = o["date_from"]
            out[r["day"]] = r
    return [out[k] for k in sorted(out)]


@app.post("/api/process/save")
def api_process_save(req: ProcessSave):
    d_from = parse_day(req.date_from or req.date_to)
    d_to = parse_day(req.date_to or req.date_from)
    if not d_from or not d_to:
        raise HTTPException(400, "Select a valid date first.")
    if d_from > d_to:
        raise HTTPException(400, "'Date From' is after 'Date To'.")
    if not S.get("calldate"):
        raise HTTPException(400, "Call date column '{}' not found in {}".format(CALL_DATE_COL, SPOC_TABLE))
    if not S["join"] or "website" not in S["icp"]:
        raise HTTPException(400, "{}.{} cannot be read - check the ICP table link (clientid = id).".format(ICP_TABLE, CFG_ICP["website"]))
    days, dd, end = [], datetime.date.fromisoformat(d_from), datetime.date.fromisoformat(d_to)
    while dd <= end:
        days.append(dd.isoformat())
        dd += datetime.timedelta(days=1)
    if len(days) > 366:
        raise HTTPException(400, "Choose at most 366 days at a time.")
    label = d_from if d_from == d_to else "{} to {}".format(d_from, d_to)
    with PROCESS_LOCK:                                                     # double click in this process
        if not q("SELECT GET_LOCK('spf_process_save', 20) g")[0]["g"]:     # double click from another machine
            raise HTTPException(409, "Another START is being processed right now - try again in a moment.")
        try:
            process_store(d_from, d_to)
            have = {j["day"]: j for j in day_jobs(d_from, d_to)}
            keep, created, resumed, added, total, skipped_busy = [], 0, 0, 0, 0, 0
            for day in days:                                               # a range = one job per day, so the numbers always match the database
                j = have.get(day)
                if j:                                                      # this day already has a job: bring it up to date and continue it
                    more = topup_run(j["id"], day, day, req.sales)
                    if (j["status"] == "stopped" or (j["status"] == "finished" and more)) and set_run_status(j["id"], "running", ["stopped", "finished"]):
                        x("UPDATE spf_hub_runs SET finished_at=NULL WHERE id=%s", (j["id"],))
                        hub_log("RESUMED by START on {} by {}".format(day, ME), j["id"])
                        resumed += 1
                    added += more
                    total += int0(q("SELECT total FROM spf_hub_runs WHERE id=%s", (j["id"],))[0]["total"])   # after the top-up / clean-up
                    keep.append(j["id"])
                    continue
                nreq = NewRun(filters=process_filters(day, day, req.sales), pages=PROCESS_PAGES,
                              auto_upload=PROCESS_UPLOAD if PROCESS_UPLOAD in ("fill", "replace") else "off",
                              title="Process {}".format(day))
                try:
                    res = create_run(nreq, ME, 0, False, {"process": True, "date_from": day, "date_to": day})
                except HTTPException as e:
                    if str(e.detail).startswith(("No SPOCs match", "All ")):
                        continue                                           # nothing to do on this day
                    raise
                hub_log("Process started for {} by {} - {:,} SPOCs added to the queue".format(day, ME, res["count"]), res["run_id"])
                created += 1
                total += res["count"]
                skipped_busy += res.get("skipped_busy", 0)
                keep.append(res["run_id"])
            if not keep:
                raise HTTPException(400, "No SPOCs have a call date of {}.".format(label))
            others = 0                                                     # starting a date never pauses the running ones
            store_paused([i for i in paused_ids() if i not in set(keep)])
            if created or resumed:
                ensure_worker()
            return {"ok": True, "already_running": created == 0, "resumed": resumed > 0, "created": created, "paused_others": others,
                    "run_id": keep[0], "run_ids": keep, "date_from": d_from, "date_to": d_to, "total": total, "added": added,
                    "status": "running", "skipped_busy": skipped_busy}
        finally:
            q("SELECT RELEASE_LOCK('spf_process_save') r")


@app.get("/api/process/state")
def api_process_state(run: str = "", since: int = 0, date_from: str = "", date_to: str = "", sales: str = ""):
    """Process status. With date_from/date_to it shows the TOTAL of every day job inside that range (empty if there is none);
    without them it shows the job `run` (or the running / latest one)."""
    run = int0(run)                    # the page sends run=0 / run= when it does not ask for one job
    workers = q("SELECT worker_id, host, state, run_id, institute, done, command, "
                "TIMESTAMPDIFF(SECOND, last_seen, NOW()) AS ago FROM spf_hub_workers "
                "WHERE last_seen > NOW() - INTERVAL 1 DAY ORDER BY host, worker_id")
    for w in workers:
        w["online"] = w["ago"] is not None and w["ago"] < 60 and w["state"] != "offline"
    runs = q("SELECT id, run_code, title, status, options, total, created_by, created_at, changed_by, changed_at, finished_at "
             "FROM spf_hub_runs ORDER BY id DESC LIMIT 30")
    for r in runs:
        o = json.loads(r.pop("options") or "{}")
        r["date_from"], r["date_to"] = o.get("date_from", ""), o.get("date_to", "")
        r["auto_upload"] = o.get("auto_upload", "off")
    prog = {}
    if runs:
        psc, psa = sales_and(sales, "spoc_id")          # a signed-in sales person only counts their own SPOCs
        for c_ in q("SELECT run_id, COUNT(*) n, SUM(status IN ('done','error')) f, SUM(status IN ('pending','working')) p FROM spf_hub_tasks WHERE run_id IN ({}){} GROUP BY run_id"
                    .format(",".join(["%s"] * len(runs)), psc), [r["id"] for r in runs] + psa):
            prog[c_["run_id"]] = (int0(c_["n"]), int0(c_["f"]), int0(c_["p"]))
    for r in runs:
        r["total_n"], r["finished"], left = prog.get(r["id"], (0, 0, 0))
        # a sales person only sees their own SPOCs: when those are all done the date is completed for them,
        # even if the job still works on other people's SPOCs
        if (sales or "").strip() and r["total_n"] and not left and r["status"] in ("running", "stopped"):
            r["status"] = "finished"
    f_day, t_day = parse_day(date_from), parse_day(date_to or date_from)
    if f_day and t_day:
        jobs = day_jobs(f_day, t_day)
        sel_ids = [j["id"] for j in jobs]
        sel = None
        if jobs:
            sts = {j["status"] for j in jobs}
            last = max(jobs, key=lambda j: j["changed_at"] or datetime.datetime.min)
            sel = {"id": sel_ids[0], "ids": sel_ids, "days": len(jobs), "status": "running" if "running" in sts else "stopped" if "stopped" in sts else "finished",
                   "title": "Process {}".format(f_day if f_day == t_day else "{} to {}".format(f_day, t_day)),
                   "date_from": f_day, "date_to": t_day, "changed_by": last["changed_by"], "changed_at": last["changed_at"],
                   "created_by": jobs[0]["created_by"], "created_at": jobs[0]["created_at"]}
    else:
        sel = next((r for r in runs if r["id"] == run), None) \
            or next((r for r in runs if r["status"] == "running"), None) \
            or next((r for r in runs if r["status"] == "stopped"), None) \
            or (runs[0] if runs else None)
        sel_ids = [sel["id"]] if sel else []
        if sel:
            sel["ids"] = sel_ids
    counts, working_on, log = None, [], []
    db_total = None
    if sel and sel["date_from"] and S.get("calldate"):
        def _dbc():
            w, a = build_where(process_filters(sel["date_from"], sel["date_to"], sales))
            return int0(q("SELECT COUNT(*) n " + from_sql() + w, a)[0]["n"])
        db_total = cached("dbc|{}|{}|{}".format(sel["date_from"], sel["date_to"], (sales or "").strip()), 30, _dbc)
    if sel:
        ph = ",".join(["%s"] * len(sel_ids))
        # only SPOCs whose call status is a process status count, so the run total always equals the count of the selected dates
        # (old jobs may still hold SPOCs of a status that is no longer processed, e.g. "No Answer")
        pst = ",".join(["%s"] * len(PROCESS_STATUSES))
        sc, sa = sales_and(sales, "spoc_id")
        sct, sat = sales_and(sales, "t.spoc_id")
        rows = q("SELECT status, COUNT(*) n, SUM(verification='Verified') ver, SUM(found_mobile<>'') m, "
                 "SUM(found_email<>'') e, SUM(found_landline<>'') l FROM spf_hub_tasks WHERE run_id IN ({}) AND call_status IN ({}){} "
                 "GROUP BY status".format(ph, pst, sc), sel_ids + PROCESS_STATUSES + sa)
        c = {r["status"]: r for r in rows}
        n = lambda s: int0((c.get(s) or {}).get("n"))
        counts = {"total": sum(int0(r["n"]) for r in rows), "waiting": n("pending"), "working": n("working"),
                  "done": n("done"), "error": n("error"), "cancelled": n("cancelled"),
                  "verified": sum(int0(r["ver"]) for r in rows), "mobiles": sum(int0(r["m"]) for r in rows),
                  "emails": sum(int0(r["e"]) for r in rows), "landlines": sum(int0(r["l"]) for r in rows),
                  "uploaded": int0(q("SELECT COUNT(DISTINCT u.task_id) n FROM spf_hub_uploads u JOIN spf_hub_tasks t ON t.id=u.task_id "
                                     "WHERE u.run_id IN ({}) AND u.undone_at IS NULL AND t.call_status IN ({}){}".format(ph, pst, sct),
                                     sel_ids + PROCESS_STATUSES + sat)[0]["n"])}
        working_on = q("SELECT COALESCE(w.host, t.worker) AS host, t.institute AS institute, MAX(t.website) AS website, "
                       "COUNT(*) AS n, MAX(w.state) AS wstate FROM spf_hub_tasks t "
                       "LEFT JOIN spf_hub_workers w ON w.worker_id = t.worker "
                       "WHERE t.run_id IN ({}) AND t.status='working'{} GROUP BY host, institute ORDER BY host".format(ph, sct), sel_ids + sat)
        for w in working_on:
            w["n"] = int0(w["n"])
        if since <= 0:
            log = list(reversed(q("SELECT id, host, at, level, msg FROM spf_hub_log WHERE (run_id IN ({}) OR run_id IS NULL) "
                                  "ORDER BY id DESC LIMIT 200".format(ph), sel_ids)))
        else:
            log = q("SELECT id, host, at, level, msg FROM spf_hub_log WHERE id > %s AND (run_id IN ({}) OR run_id IS NULL) "
                    "ORDER BY id LIMIT 500".format(ph), [since] + sel_ids)
    if (sales or "").strip() and sel and counts and counts["total"] and not (counts["waiting"] or counts["working"])             and sel["status"] in ("running", "stopped"):
        sel["status"] = "finished"
    not_queued = max(db_total - counts["total"], 0) if (db_total is not None and counts and f_day and t_day) else 0   # in the date range but not in any job yet -> press START
    return {"not_queued": not_queued, "paused_ids": [i for i in paused_ids() if any(r["id"] == i and r["status"] == "stopped" for r in runs)],
            "saved": process_settings(), "run": sel, "counts": counts, "db_total": db_total, "working_on": working_on,
            "workers": workers, "workers_online": sum(1 for w in workers if w["online"]),
            "runs": [{"id": r["id"], "title": r["title"], "status": r["status"], "date_from": r["date_from"],
                      "date_to": r["date_to"], "total": r["total_n"], "finished": r["finished"]} for r in runs
                     if r["total_n"] or not (sales or "").strip()],
            "log": log, "problems": S["problems"], "me": {"host": HOST, "version": HUB_VERSION}}


# ---- old fully automatic mode (OFF unless AUTO_MODE=1) ----
def auto_tick():
    if q("SELECT COUNT(*) n FROM spf_hub_runs WHERE status IN ('running','stopped')")[0]["n"]:
        return                                   # a run is active, or you pressed Stop: do nothing
    if not q("SELECT GET_LOCK('spf_auto', 0) g")[0]["g"]:
        return                                   # another machine is creating the run right now
    try:
        if q("SELECT COUNT(*) n FROM spf_hub_runs WHERE status IN ('running','stopped')")[0]["n"]:
            return
        d_from, d_to = auto_dates()
        req = NewRun(filters=Filters(call_status=AUTO_STATUSES, call_from=d_from, call_to=d_to), pages=AUTO_PAGES,
                     auto_upload=AUTO_UPLOAD if AUTO_UPLOAD in ("fill", "replace") else "replace",
                     title="AUTO " + time.strftime("%d %b %H:%M") + (" [{} to {}]".format(d_from or "any", d_to or "any") if (d_from or d_to) else "") + " - " + ", ".join(AUTO_STATUSES)[:100])
        try:
            create_run(req, "auto ({})".format(HOST), AUTO_RECHECK_DAYS, cap=True)
        except HTTPException:
            pass                                 # nothing left to check right now
    finally:
        q("SELECT RELEASE_LOCK('spf_auto')")


def auto_loop():
    own_link()
    time.sleep(20)
    have = {r["v"].lower() for r in q("SELECT DISTINCT {} v FROM {} s".format(scol("call_status"), qi(SPOC_TABLE))) if r["v"]} \
        if scol("call_status") else set()
    miss = [s for s in AUTO_STATUSES if s.lower() not in have]
    if miss:
        hub_log("AUTO MODE: these call statuses do not exist in the database: " + ", ".join(miss), None, "warn")
    hub_log("AUTO MODE on: {} | upload={} | skip SPOCs checked in last {} days | dates {} to {}".format(
        ", ".join(AUTO_STATUSES), AUTO_UPLOAD, AUTO_RECHECK_DAYS, *(v or "any" for v in auto_dates())), None)
    if not S.get("calldate"):
        hub_log("AUTO MODE: column '{}' not found - date selection is ignored".format(CALL_DATE_COL), None, "warn")
    while True:
        try:
            auto_tick()
        except Exception as e:
            hub_log("Auto mode error: {}".format(str(e)[:300]), None, "warn")
        time.sleep(AUTO_CHECK_SECONDS)


# ---- results ----
def result_where(run, status, qtxt, has, up, sales=""):
    """WHERE for spf_hub_tasks aliased as t."""
    ids = [int(i) for i in (run if isinstance(run, (list, tuple)) else [run])] or [0]
    w, a = ["t.run_id IN ({})".format(",".join(["%s"] * len(ids)))], list(ids)
    sc, sa = sales_and(sales, "t.spoc_id")
    if sc:
        w.append(sc[5:])          # without the leading " AND "
        a += sa
    m = {"Waiting": "pending", "Being checked": "working", "Error": "error", "Cancelled": "cancelled"}
    if status in m:
        w.append("t.status=%s")
        a.append(m[status])
    elif status:
        w.append("t.status='done' AND t.verification=%s")
        a.append(status)
    if qtxt.strip():
        like = "%" + qtxt.strip() + "%"
        w.append("(t.spoc_name LIKE %s OR t.institute LIKE %s OR t.spoc_id=%s OR t.found_name LIKE %s)")
        a += [like, like, qtxt.strip(), like]
    if has == "mobile":
        w.append("t.found_mobile<>''")
    elif has == "email":
        w.append("t.found_email<>''")
    elif has == "landline":
        w.append("t.found_landline<>''")
    elif has == "any":
        w.append("(t.found_mobile<>'' OR t.found_email<>'' OR t.found_landline<>'')")
    elif has == "none":
        w.append("t.status='done' AND t.found_mobile='' AND t.found_email='' AND t.found_landline=''")
    if up == "yes":
        w.append("t.uploaded<>''")
    elif up == "no":
        w.append("t.uploaded=''")
    return " WHERE " + " AND ".join(w), a


class LoginReq(BaseModel):
    role: str = "sales"
    id: str = ""
    password: str = ""


@app.post("/api/login")
def api_login(r: LoginReq, request: Request):
    """Sign-in. A sales person signs in with their assigned-sales id (must exist in the SPOC table); the admin with the password in
    SPOC_ADMIN_PASSWORD (.env). Returns a signed token."""
    ip = request.client.host if request.client else "?"
    now = time.time()
    FAILS[ip] = [t for t in FAILS.get(ip, []) if now - t < 300]
    if r.role == "admin":
        if not hmac.compare_digest(r.password.encode(), env("SPOC_ADMIN_PASSWORD", "Sfjbs@1234").encode()):
            FAILS[ip].append(now)
            raise HTTPException(401, "Wrong admin password.")
        return {"role": "admin", "id": "admin", "token": make_token("admin", "admin")}
    sid = r.id.strip()
    if not sid or not S["flt"].get("assigned_sales"):
        raise HTTPException(400, "Enter your sales ID.")
    if not sales_ids(sid):
        FAILS[ip].append(now)
        raise HTTPException(401, "No SPOCs are assigned to sales ID {}.".format(sid))
    return {"role": "sales", "id": sid, "token": make_token("sales", sid)}


class MineFilters(BaseModel):
    sales: str
    q: str = ""
    date_from: str = ""
    date_to: str = ""
    statuses: List[str] = []
    mobile: str = ""                 # "" = any, "yes" = has a mobile in CASPA, "no" = none
    email: str = ""                  # same for the email in CASPA
    called: bool = True              # only SPOCs that were called; False = every assigned SPOC
    found: str = ""                  # "", "mobile", "email", "landline" or "uploaded" (the cards of the dashboard)


def mine_filters(m):
    sid = (m.sales or "").strip()
    if not sid:
        raise HTTPException(400, "Sales ID missing.")
    return Filters(sales=sid, called=m.called, found=m.found, q=m.q, call_status=m.statuses, has_mobile=m.mobile, has_email=m.email,
                   call_from=m.date_from if re.match(DATE_RE, m.date_from or "") else "",
                   call_to=m.date_to if re.match(DATE_RE, m.date_to or "") else "")


@app.post("/api/mine")
def api_mine(m: MineFilters, request: Request, page: int = 0, per: int = 10):
    """The full record of one sales person (every SPOC assigned to them, all dates) with the filters applied,
    plus what the finder found so far for each SPOC."""
    own_sales(request, m.sales)
    f = mine_filters(m)
    where, a = build_where(f)
    per = max(5, min(per, 200))
    total = int0(q("SELECT COUNT(*) n " + from_sql() + where, a)[0]["n"])
    rows = mine_rows(f, per, max(0, page) * per) if total else []
    # of these SPOCs: how many are already waiting / being checked in a running or paused job (Run skips them)
    busy = int0(q("SELECT COUNT(*) n " + from_sql() + (where + " AND " if where else " WHERE ") + scol("id") +
                  " IN (SELECT CAST(t.spoc_id AS UNSIGNED) FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id "
                  "WHERE t.status='working' AND r.status IN ('running','stopped'))", a)[0]["n"]) if total else 0
    done = int0(q("SELECT COUNT(*) n " + from_sql() + (where + " AND " if where else " WHERE ") + scol("id") +
                  " IN (SELECT CAST(t.spoc_id AS UNSIGNED) FROM spf_hub_tasks t JOIN (SELECT t2.spoc_id sid, MAX(t2.id) mid "
                  "FROM spf_hub_tasks t2 JOIN spf_hub_runs r2 ON r2.id=t2.run_id WHERE r2.status<>'closed' GROUP BY t2.spoc_id) m "
                  "ON m.mid=t.id WHERE t.status='done')", a)[0]["n"]) if total else 0
    # of these SPOCs: how many are waiting / being checked right now in a run this user started (the Run button stays locked meanwhile)
    mine_running = int0(q("SELECT COUNT(*) n " + from_sql() + (where + " AND " if where else " WHERE ") + scol("id") +
                          " IN (SELECT CAST(t.spoc_id AS UNSIGNED) FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id "
                          "WHERE t.status IN ('pending','working') AND r.status='running' AND r.created_by LIKE %s)",
                          a + ["sales {} %".format(m.sales.strip())])[0]["n"]) if total else 0
    # this sales person's runs: going now / paused (Pause and Resume act on the whole run, not on the filters)
    mine_runs = q("SELECT SUM(status='running') r, SUM(status='stopped') s FROM spf_hub_runs WHERE created_by LIKE %s AND status IN ('running','stopped') "
                  "AND EXISTS (SELECT 1 FROM spf_hub_tasks t WHERE t.run_id=spf_hub_runs.id AND t.status IN ('pending','working'))",
                  ["sales {} %".format(m.sales.strip())])[0]
    w_all, a_all = build_where(Filters(sales=m.sales.strip(), called=True))
    stat = [{"v": r["v"], "n": int0(r["n"])} for r in cached(
        "mst|" + m.sales.strip(), 60, lambda: q("SELECT {} v, COUNT(*) n {}{} GROUP BY v ORDER BY n DESC".format(
            E("call_status"), from_sql(), w_all), a_all))]
    n_called = sum(x["n"] for x in stat)
    sc, sa = sales_and(m.sales, "t.spoc_id")
    act = q("SELECT SUM(r.status='running' AND t.status='pending') p, SUM(r.status='running' AND t.status='working') w, "
            "SUM(r.status='stopped' AND t.status IN ('pending','working')) s "
            "FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id WHERE r.status IN ('running','stopped')" + sc, sa)[0]
    return {"total": total, "rows": rows, "page": page, "per": per, "busy": busy, "done": done, "mine_running": mine_running, "runs_going": int0(mine_runs["r"]), "runs_paused": int0(mine_runs["s"]), "statuses": stat, "all": n_called, "assigned": len(sales_ids(m.sales)),
            "active": {"waiting": int0(act["p"]), "working": int0(act["w"]), "paused": int0(act["s"])}, "max": MAX_SPOCS_PER_RUN}


def mine_rows(f, limit, offset=0):
    """SPOC rows of one sales person (filters applied) + what the finder found for each (newest task wins)."""
    where, a = build_where(f)
    cd = S.get("calldate")
    base = select_sql()[:-len(from_sql())] + (", {} AS call_date ".format(cd) if cd else ", '' AS call_date ") + from_sql()
    rows = q(base + where + " ORDER BY call_date DESC, institute, spoc_id LIMIT %s OFFSET %s", a + [limit, offset])
    last, done_ = {}, {}
    ids = [str(r["spoc_id"]) for r in rows]
    for ch in chunks(ids, 2000):
        for t in q("SELECT t.spoc_id, t.status, t.verification, t.found_mobile, t.found_landline, t.found_email, t.source_url, t.id "
                   "FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id WHERE r.status<>'closed' AND t.spoc_id IN ({}) "
                   "ORDER BY t.id".format(",".join(["%s"] * len(ch))), ch):
            last[str(t["spoc_id"])] = t                    # the newest task of a SPOC wins
            if t["status"] in ("done", "error"):
                done_[str(t["spoc_id"])] = t                # ... but values found by an earlier check stay visible
    for r in rows:
        r["call_date"] = str(r["call_date"] or "")[:10]
        t = last.get(str(r["spoc_id"]))
        base = done_.get(str(r["spoc_id"])) or t
        r["found"] = dict({k: base[k] for k in ("verification", "found_mobile", "found_landline", "found_email", "source_url")},
                          status=t["status"]) if t else None
    return rows


CALL_STATUS_CHOICES = [
    ("Switched Off", ["Switched Off", "Switch Off", "Switched Off Number"]),
    ("Number Not Available", ["Number Not Available"]),
    ("Connected - Not Relevant", ["Connected - Not Relevant"]),
    ("Data Correction Required", ["Data Correction Required"]),
    ("Wrong Number", ["Wrong Number"]),
    ("No", ["No"]),
]


@app.post("/api/mine/statuses")
def api_mine_statuses(m: MineFilters, request: Request):
    """Call statuses of this user's SPOCs inside the chosen call dates, with how many SPOCs each has (for the Call status list)."""
    own_sales(request, m.sales)
    f = mine_filters(m)
    f.call_status, f.q, f.has_mobile, f.has_email = [], "", "", ""        # only the dates (and Show) decide these numbers
    w, a = build_where(f)
    cs = scol("call_status")
    if not cs:
        return {"statuses": []}
    w += (" AND " if w else " WHERE ") + present_sql(cs)
    key = "mst2|" + json.dumps(f.dict(), sort_keys=True, default=str)
    rows = cached(key, 20, lambda: q("SELECT {} v, COUNT(*) n {}{} GROUP BY v ORDER BY n DESC".format(E("call_status"), from_sql(), w), a))
    have = {}
    for r in rows:
        have[(r["v"] or "").strip().lower()] = have.get((r["v"] or "").strip().lower(), 0) + int0(r["n"])
    # the Call status list offers only these statuses ("Switched Off" covers its spellings), always in this order
    return {"statuses": [{"v": label, "n": sum(have.get(v.lower(), 0) for v in vals)} for label, vals in CALL_STATUS_CHOICES]}


@app.post("/api/mine/reports")
def api_mine_reports(m: MineFilters, request: Request):
    """The signed-in user's own numbers for the filters on screen: totals, progress, missing mobiles / emails,
    call status report and date-wise details. With no filter it is everything of that user."""
    own_sales(request, m.sales)
    sid = m.sales.strip()
    f = mine_filters(m)
    cs, cd = scol("call_status"), S.get("calldate")
    with_ = lambda **kw: Filters(**dict(f.dict(), **kw))

    def load():
        cnt = lambda ff: int0(q("SELECT COUNT(*) n " + from_sql() + build_where(ff)[0], build_where(ff)[1])[0]["n"])
        w, a = build_where(f)
        # what the finder did for exactly these SPOCs
        jn = "JOIN {} ON {} = t.spoc_id{} {} r.status<>'closed'".format(from_sql().replace("FROM ", "", 1), scol("id"), w,
                                                                      "AND" if w else "WHERE")
        pr = q("SELECT COUNT(DISTINCT CASE WHEN t.found_mobile<>'' THEN t.spoc_id END) m, "
               "COUNT(DISTINCT CASE WHEN t.found_email<>'' THEN t.spoc_id END) e, "
               "COUNT(DISTINCT CASE WHEN t.found_landline<>'' THEN t.spoc_id END) l "
               "FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id " + jn, a)[0]
        # where each SPOC stands = its NEWEST task (so a SPOC checked before and waiting again counts once, as waiting)
        st = q("SELECT SUM(t.status IN ('done','error')) d, SUM(t.status IN ('pending','working')) p, SUM(t.status='working') w "
               "FROM spf_hub_tasks t JOIN (SELECT t2.spoc_id sid, MAX(t2.id) mid FROM spf_hub_tasks t2 JOIN spf_hub_runs r2 "
               "ON r2.id=t2.run_id WHERE r2.status<>'closed' GROUP BY t2.spoc_id) m ON m.mid=t.id "
               "JOIN spf_hub_runs r ON r.id=t.run_id " + jn.replace("r.status<>'closed'", "r.status<>'closed'"), a)[0]
        pr = dict(pr, d=st["d"], p=st["p"], w=st["w"])
        w_s, a_s = build_where(with_(called=False))
        status = [{"v": r["v"] or "(not called)", "n": int0(r["n"])} for r in q(
            "SELECT CASE WHEN {1} THEN {0} ELSE '' END v, COUNT(*) n {2}{3} GROUP BY v ORDER BY n DESC".format(
                E("call_status"), present_sql(cs), from_sql(), build_where(f)[0]), a)] if cs else []
        days = []
        if cs and cd:
            ex = ("SELECT 1 FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id WHERE r.status<>'closed' "
                  "AND t.spoc_id = CAST({} AS CHAR) AND t.status IN ({})").format(scol("id"), "{}")
            for r in q("SELECT DATE({0}) d, COUNT(*) n, SUM(EXISTS({1})) c, SUM(EXISTS({2})) p, "
                       "SUM(NOT {3}) mm, SUM(NOT {4}) me {5}{6} AND {0} IS NOT NULL GROUP BY d ORDER BY d DESC LIMIT 120".format(
                    cd, ex.format("'done','error'"), ex.format("'pending','working'"),
                    present_sql(scol("mobile")) if scol("mobile") else "0", present_sql(scol("email")) if scol("email") else "0",
                    from_sql(), (w + " AND " + present_sql(cs)) if w else " WHERE " + present_sql(cs)), a):
                days.append({"date": str(r["d"]), "calls": int0(r["n"]), "completed": int0(r["c"]), "pending": int0(r["p"]),
                             "missing_mobile": int0(r["mm"]), "missing_email": int0(r["me"])})
        return {"assigned_all": len(sales_ids(sid)), "assigned": cnt(with_(called=False)), "called": cnt(with_(called=True)), "total": cnt(f),
                "completed": int0(pr["d"]), "pending": int0(pr["p"]), "working": int0(pr["w"]),
                "found": {"mobiles": cnt(with_(found="mobile")), "emails": cnt(with_(found="email")),
                          "landlines": cnt(with_(found="landline")), "uploaded": cnt(with_(found="uploaded"))},
                "missing_mobile": cnt(with_(has_mobile="no")), "missing_email": cnt(with_(has_email="no")),
                "call_status": status, "days": days}
    return cached("mrep|" + sid + "|" + json.dumps(f.dict(), sort_keys=True, default=str), 20, load)


@app.get("/api/mine/export.csv")
def api_mine_export(request: Request, sales: str, q_: str = "", date_from: str = "", date_to: str = "", statuses: str = "",
                    mobile: str = "", email: str = "", called: int = 1):
    """Download the signed-in user's own SPOCs (the filters on screen applied) with what the finder found."""
    own_sales(request, sales)
    m = MineFilters(sales=sales, q=q_, date_from=date_from, date_to=date_to, mobile=mobile, email=email, called=bool(called),
                    statuses=[s for s in statuses.split("|") if s])
    rows = mine_rows(mine_filters(m), 50000)
    cols = ["spoc_id", "spoc_name", "designation", "institute", "state", "district", "call_date", "call_status", "mobile_in_caspa",
            "email_in_caspa", "found_mobile", "found_landline", "found_email", "finder_status", "result", "source_url"]
    buf = io.StringIO()
    wr = csv.writer(buf)
    wr.writerow(cols)
    for r in rows:
        f = r["found"] or {}
        wr.writerow([r["spoc_id"], r["spoc_name"], r["designation"], r["institute"], r["state"], r["district"], r["call_date"],
                     r["call_status"], r["mobile"], r["email"], f.get("found_mobile", ""), f.get("found_landline", ""),
                     f.get("found_email", ""), f.get("status", "not checked"), f.get("verification", ""), f.get("source_url", "")])
    return StreamingResponse(iter([buf.getvalue()]), media_type="text/csv; charset=utf-8",
                             headers={"Content-Disposition": "attachment; filename=my_spocs_{}_{}.csv".format(sales.strip(), time.strftime("%Y%m%d"))})


@app.post("/api/mine/run")
def api_mine_run(m: MineFilters, request: Request):
    """One click: check exactly the SPOCs that match the filters - nothing else. Matching SPOCs that only wait in another job move into
    this run; the ones being checked right now finish where they are."""
    own_sales(request, m.sales)
    f = mine_filters(m)
    where, a = build_where(f)
    n = int0(q("SELECT COUNT(*) n " + from_sql() + where, a)[0]["n"])
    return create_run(NewRun(filters=f, pages=PROCESS_PAGES, auto_upload=PROCESS_UPLOAD if PROCESS_UPLOAD in ("off", "fill", "replace") else "off",
                             title="Sales {} - {:,} SPOCs".format(f.sales, n)), "sales {} ({})".format(f.sales, HOST), takeover=True)


class MineControl(BaseModel):
    sales: str
    action: str                                  # "pause" or "resume"


@app.post("/api/mine/control")
def api_mine_control(m: MineControl, request: Request):
    """Pause / resume the runs this sales person started (never anybody else's)."""
    own_sales(request, m.sales)
    me = "sales {} %".format(m.sales.strip())
    n = 0
    if m.action == "pause":
        for r in q("SELECT id FROM spf_hub_runs WHERE status='running' AND created_by LIKE %s", (me,)):
            if set_run_status(r["id"], "stopped", ["running"]):
                release_working(r["id"])
                hub_log("PAUSED by sales {}".format(m.sales.strip()), r["id"], "warn")
                n += 1
    elif m.action == "resume":
        for r in q("SELECT id FROM spf_hub_runs WHERE status='stopped' AND created_by LIKE %s", (me,)):
            if set_run_status(r["id"], "running", ["stopped"]):
                x("UPDATE spf_hub_runs SET finished_at=NULL WHERE id=%s", (r["id"],))
                hub_log("RESUMED by sales {}".format(m.sales.strip()), r["id"])
                n += 1
        if n:
            ensure_worker()
    else:
        raise HTTPException(400, "Unknown action.")
    return {"ok": True, "changed": n}


@app.get("/api/admin/sales")
def api_admin_sales():
    """Admin: every sales user - SPOCs assigned, calls made, completed (checked by the finder), pending, what was found, runs started."""
    col = S["flt"].get("assigned_sales")
    if not col or not scol("call_status"):
        return {"rows": []}

    def load():
        out = {}
        def row(sid):
            return out.setdefault(sid, {"sales": sid, "assigned": 0, "calls": 0, "completed": 0, "pending": 0, "mobiles": 0,
                                        "emails": 0, "landlines": 0, "runs": 0, "last_run": ""})
        def split(v):
            return [x for x in (p.strip() for p in str(v or "").replace(" ", "").split(",")) if x and x.lower() not in BLANKS]
        for r in q("SELECT TRIM({0}) a, COUNT(*) n, SUM({2}) c {1} GROUP BY a".format(
                col, from_sql(), "CASE WHEN " + present_sql(scol("call_status")) + " THEN 1 ELSE 0 END")):
            for sid in split(r["a"]):
                x = row(sid)
                x["assigned"] += int0(r["n"]); x["calls"] += int0(r["c"])
        for r in q("SELECT TRIM({0}) a, SUM(t.status IN ('done','error')) d, SUM(t.status IN ('pending','working')) w, "
                   "SUM(t.found_mobile<>'') m, SUM(t.found_email<>'') e, SUM(t.found_landline<>'') l "
                   "FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id JOIN {1} ON {2} = t.spoc_id "
                   "WHERE r.status<>'closed' GROUP BY a".format(col, from_sql().replace("FROM ", "", 1), scol("id"))):
            for sid in split(r["a"]):
                x = row(sid)
                x["completed"] += int0(r["d"]); x["pending"] += int0(r["w"])
                x["mobiles"] += int0(r["m"]); x["emails"] += int0(r["e"]); x["landlines"] += int0(r["l"])
        for r in q("SELECT created_by, COUNT(*) n, MAX(created_at) at FROM spf_hub_runs WHERE created_by LIKE 'sales %' GROUP BY created_by"):
            sid = (r["created_by"] or "")[6:].split(" ")[0]
            if sid:
                x = row(sid)
                x["runs"] += int0(r["n"])
                x["last_run"] = max(x["last_run"], str(r["at"] or "")[:16])
        return sorted(out.values(), key=lambda x: (-x["calls"], x["sales"]))
    return {"rows": cached("adm_sales", 30, load)}


@app.get("/api/admin/overview")
def api_admin_overview():
    """Admin: total processing status across all sales users, the run states and the machines doing the work."""
    def load():
        t = {r["status"]: r for r in q(
            "SELECT t.status, COUNT(*) n, SUM(t.found_mobile<>'') m, SUM(t.found_email<>'') e, SUM(t.found_landline<>'') l "
            "FROM spf_hub_tasks t JOIN spf_hub_runs r ON r.id=t.run_id WHERE r.status<>'closed' GROUP BY t.status")}
        n = lambda s: int0((t.get(s) or {}).get("n"))
        runs = {r["status"]: int0(r["n"]) for r in q("SELECT status, COUNT(*) n FROM spf_hub_runs WHERE status<>'closed' GROUP BY status")}
        workers = q("SELECT worker_id, host, state, run_id, institute, done, command, TIMESTAMPDIFF(SECOND, last_seen, NOW()) AS ago "
                    "FROM spf_hub_workers WHERE last_seen > NOW() - INTERVAL 1 DAY ORDER BY host, worker_id")
        for w in workers:
            w["online"] = w["ago"] is not None and w["ago"] < 60 and w["state"] != "offline"
        return {"tasks": {"pending": n("pending"), "working": n("working"), "done": n("done"), "error": n("error"),
                          "cancelled": n("cancelled"), "total": sum(int0(r["n"]) for r in t.values())},
                "found": {"mobiles": sum(int0(r["m"]) for r in t.values()), "emails": sum(int0(r["e"]) for r in t.values()),
                          "landlines": sum(int0(r["l"]) for r in t.values())},
                "runs": runs, "workers": workers}
    d = cached("adm_over", 4, load)
    return dict(d, paused_ids=paused_ids())


@app.get("/api/admin/reports")
def api_admin_reports():
    """Admin: overall call status report and the date-wise report (calls per day + how far the job of that day is)."""
    cs, cd = scol("call_status"), S.get("calldate")

    def load():
        status = [{"v": r["v"] or "(not called)", "n": int0(r["n"])} for r in q(
            "SELECT CASE WHEN {1} THEN {0} ELSE '' END v, COUNT(*) n {2} GROUP BY v ORDER BY n DESC".format(
                E("call_status"), present_sql(cs), from_sql()))] if cs else []
        days = {}
        if cs and cd:
            for r in q("SELECT DATE({0}) d, COUNT(*) n {1} WHERE {2} AND {0} >= CURDATE() - INTERVAL 120 DAY GROUP BY d ORDER BY d DESC".format(
                    cd, from_sql(), present_sql(cs))):
                days[str(r["d"])] = {"date": str(r["d"]), "calls": int0(r["n"])}
        prog = {r["run_id"]: r for r in q(
            "SELECT run_id, COUNT(*) n, SUM(status IN ('done','error')) f FROM spf_hub_tasks GROUP BY run_id")}
        for r in q("SELECT id, status, options FROM spf_hub_runs WHERE status<>'closed' ORDER BY id"):
            o = json.loads(r["options"] or "{}")
            if o.get("process") and o.get("date_from") and o.get("date_from") == o.get("date_to"):
                p = prog.get(r["id"]) or {}
                x = days.setdefault(o["date_from"], {"date": o["date_from"], "calls": 0})
                tot, fin = int0(p.get("n")), int0(p.get("f"))
                x.update(total=tot, completed=fin, pending=tot - fin,
                         status={"stopped": "Paused", "finished": "Completed"}.get(r["status"], "Running"))
        return status, sorted(days.values(), key=lambda x: x["date"], reverse=True)
    status, days = cached("adm_rep", 60, load)
    return {"call_status": status,
            "days": [dict({"total": 0, "completed": 0, "pending": 0, "status": ""}, **x) for x in days]}


@app.get("/api/results")
def api_results(run: int = 0, status: str = "", q_: str = "", has: str = "", up: str = "", page: int = 0, per: int = 50, runs: str = "", sales: str = ""):
    where, a = result_where([int(i) for i in re.findall(r"\d+", runs)] or [run], status, q_, has, up, sales)
    total = int0(q("SELECT COUNT(*) n FROM spf_hub_tasks t" + where, a)[0]["n"])
    per = max(10, min(per, 2000))
    rows = q("SELECT t.*, COALESCE(w.host, t.worker) AS host FROM spf_hub_tasks t "
             "LEFT JOIN spf_hub_workers w ON w.worker_id=t.worker" + where + " ORDER BY (t.status='done') DESC, t.checked_at DESC, t.id LIMIT %s OFFSET %s",
             a + [per, page * per])
    ids = [r["id"] for r in rows]
    ups = {}
    if ids:
        for u in q("SELECT id, task_id, field, old_value, new_value, by_user, at, mode FROM spf_hub_uploads "
                   "WHERE task_id IN ({}) AND undone_at IS NULL ORDER BY id".format(",".join(["%s"] * len(ids))), ids):
            ups.setdefault(u["task_id"], {})[u["field"]] = u
    for r in rows:
        r["ups"] = ups.get(r["id"], {})
    return {"total": total, "rows": rows, "page": page, "per": per}


class UploadReq(BaseModel):
    task_id: int
    fields: Dict[str, str]
    mode: str = "replace"
    dry: bool = True


@app.post("/api/upload")
def api_upload(req: UploadReq):
    if not S["save"]:
        raise HTTPException(400, "No upload columns found in {}".format(SPOC_TABLE))
    t = q("SELECT * FROM spf_hub_tasks WHERE id=%s", (req.task_id,))
    if not t:
        raise HTTPException(404, "Result not found")
    t = t[0]
    cur = current_values([t["spoc_id"]]).get(str(t["spoc_id"]))
    if cur is None:
        raise HTTPException(404, "SPOC #{} is no longer in {}".format(t["spoc_id"], SPOC_TABLE))
    # mobile / email are uploaded whatever the verification status is (empty -> inserted, different -> updated, same -> unchanged).
    # A person ticking values in the dashboard decides for every field, so the requested mode is used for landline too.
    unv = (t.get("verification") or "").strip() != "Verified"
    eff, note = req.mode, ""
    plan, errs, _n = plan_for(t, cur, {k: v for k, v in req.fields.items() if k in S["save"]}, req.mode, force=True)
    if errs:
        raise HTTPException(400, " / ".join(errs))
    if not plan:
        raise HTTPException(400, "Tick at least one value to upload.")
    counts = new_counts()
    writes = count_plan(counts, plan)
    if unv:
        counts["unverified_changed"] += bool(writes)
    if req.dry:
        return {"dry": True, "plan": plan, "spoc": t["spoc_name"], "spoc_id": t["spoc_id"], "dev": dev_preview(t["spoc_id"], plan),
                "counts": counts, "mode_used": eff, "unverified": unv, "note": note}
    if not writes:                          # everything already matches (or is kept): no UPDATE, no stamp, no audit rows
        return {"ok": True, "changed": [], "skipped": True, "counts": counts, "mode_used": eff, "unverified": unv, "note": note,
                "reason": "already matches CASPA" if all(p["same"] for p in plan.values()) else "CASPA already has a different value (kept)"}
    with UP_LOCK:
        changed = apply_plan(t, plan, ME, "manual-unv" if unv else "manual")
    if changed:
        hub_log("Uploaded {} for SPOC #{} {} by {}".format(", ".join(changed), t["spoc_id"], t["spoc_name"], ME), t["run_id"])
    return {"ok": True, "changed": changed, "counts": counts, "mode_used": eff, "unverified": unv, "note": note}


class UndoReq(BaseModel):
    upload_id: int


def revert_upload_row(u):
    """Put CASPA back to what it was before this upload. Returns (True, '') or (False, reason).
    A value somebody edited in CASPA after the upload is never overwritten."""
    now = q("SELECT {} AS v FROM {} WHERE {}=%s".format(qi(u["col"]), qi(SPOC_TABLE), qi(S["col"]["id"])), (u["spoc_id"],))
    if not now:
        return False, "SPOC #{} is not in CASPA any more".format(u["spoc_id"])
    if s_(now[0]["v"]) != u["new_value"]:
        return False, "the value in CASPA was changed after the upload (now \"{}\")".format(s_(now[0]["v"]))
    x("UPDATE {} SET {}=%s WHERE {}=%s LIMIT 1".format(qi(SPOC_TABLE), qi(u["col"]), qi(S["col"]["id"])),
      (u["old_value"], u["spoc_id"]))
    d = S.get("dev") or {}
    if d.get("fields"):                        # take this column out of "corrected fields"; nothing left = date and time cleared too
        cur = q("SELECT {} AS v FROM {} WHERE {}=%s".format(qi(d["fields"]), qi(SPOC_TABLE), qi(S["col"]["id"])), (u["spoc_id"],))
        have = [c.strip() for c in s_(cur[0]["v"] if cur else "").split(",") if c.strip()]
        if u["col"] in have:
            left = [c for c in have if c != u["col"]]
            sets, args = [qi(d["fields"]) + " = %s"], [",".join(left) if left else None]
            if not left:
                sets += [qi(d[k]) + " = NULL" for k in ("date", "time") if d.get(k)]
            x("UPDATE {} SET {} WHERE {}=%s LIMIT 1".format(qi(SPOC_TABLE), ", ".join(sets), qi(S["col"]["id"])), args + [u["spoc_id"]])
    x("UPDATE spf_hub_uploads SET undone_at=NOW(), undone_by=%s WHERE id=%s", (ME, u["id"]))
    if u["task_id"]:
        t = q("SELECT uploaded FROM spf_hub_tasks WHERE id=%s", (u["task_id"],))
        if t:
            left = [f for f in (t[0]["uploaded"] or "").split(",") if f and f != u["field"]]
            x("UPDATE spf_hub_tasks SET uploaded=%s WHERE id=%s", (",".join(left), u["task_id"]))
    return True, ""


@app.post("/api/undo")
def api_undo(req: UndoReq):
    u = q("SELECT * FROM spf_hub_uploads WHERE id=%s AND undone_at IS NULL", (req.upload_id,))
    if not u:
        raise HTTPException(404, "Upload not found or already undone")
    u = u[0]
    ok, why = revert_upload_row(u)
    if not ok:
        raise HTTPException(409, "Not undone: " + why)
    hub_log("Undid {} upload for SPOC #{} by {} (back to \"{}\")".format(u["field"], u["spoc_id"], ME, u["old_value"]), u["run_id"])
    return {"ok": True, "restored": u["old_value"]}


class BulkReq(BaseModel):
    run_id: int
    mode: str = "fill"
    statuses: List[str] = ["Verified"]
    fields: List[str] = ["mobile", "email", "landline"]
    dry: bool = True
    upload_all: bool = False               # explicit opt-in: every status with data, requested mode (replace overwrites), no confidence/shared checks. Every change is undoable.
    include_unverified: bool = True        # also consider UNVERIFIED_OK results (fill-only, see upload_policy); false = old behaviour


def bulk_statuses(req):
    st = [s for s in req.statuses if isinstance(s, str)][:20] or ["Verified"]
    if req.include_unverified and UNVERIFIED_UPLOAD == "fill":
        st += [s for s in UNVERIFIED_OK if s not in st]
    return st


DATA_SQL = "(found_mobile<>'' OR found_email<>'' OR found_landline<>'')"


def bulk_tasks(req):
    if req.upload_all or CONTACT_ANY_STATUS:      # mobile / email do not depend on the status; plan_for decides per field
        return q("SELECT * FROM spf_hub_tasks WHERE run_id=%s AND status='done' AND {}".format(DATA_SQL), [req.run_id])
    st = bulk_statuses(req)
    return q("SELECT * FROM spf_hub_tasks WHERE run_id=%s AND status='done' AND verification IN ({}) AND {}".format(
        ",".join(["%s"] * len(st)), DATA_SQL), [req.run_id] + st)


def bulk_left_out(req, cnt):
    """Results with contact data that are NOT in this upload because of their status: counted with the reason, never written."""
    if req.upload_all or CONTACT_ANY_STATUS:
        return
    st = bulk_statuses(req)
    for r in q("SELECT verification v, COUNT(*) n FROM spf_hub_tasks WHERE run_id=%s AND status='done' AND verification NOT IN ({}) "
               "AND {} GROUP BY verification".format(",".join(["%s"] * len(st)), DATA_SQL), [req.run_id] + st):
        why = upload_policy(r["v"], "", "fill")[1] or "status '{}' not selected".format(r["v"])
        n = int0(r["n"])
        cnt["not_eligible"] += n
        cnt["spocs_skipped"] += n
        cnt.setdefault("reasons", {})[why] = cnt.setdefault("reasons", {}).get(why, 0) + n


def bulk_job(tasks, mode, fields, run_id, force=False):
    try:
        cnt = BULK["counts"]
        for t in tasks:
            # policy -> compare with CASPA right now -> write only new/different values; one bad SPOC never stops the rest
            changed, why, _skip = upload_spoc(t, {k: t[FOUND_COL[k]] for k in fields}, mode, ME, "bulk-" + mode, cnt, force=force)
            if changed:
                BULK["changed"] += 1
            if why:
                BULK["last_error"] = why
            BULK["done"] += 1
        BULK["msg"] = ("Uploaded {:,} SPOC(s) ({:,} from unverified results): {:,} inserted, {:,} updated, {:,} already matched, "
                       "{:,} kept, {:,} not eligible, {:,} failed".format(
                           BULK["changed"], cnt["unverified_changed"], cnt["inserted"], cnt["updated"], cnt["matched"], cnt["kept"],
                           cnt["not_eligible"], cnt["failed"]))
        hub_log("Bulk upload by {}: {:,} SPOC(s) updated in {} ({})".format(ME, BULK["changed"], SPOC_TABLE, mode), run_id)
    except Exception as e:
        BULK["msg"] = "Bulk upload stopped: {}".format(e)
    finally:
        BULK["running"] = False


@app.post("/api/upload_bulk")
def api_upload_bulk(req: BulkReq):
    if BULK["running"]:
        raise HTTPException(409, "A bulk upload is already running")
    if not S["save"]:
        raise HTTPException(400, "No upload columns found")
    fields = [f for f in req.fields if f in S["save"]]
    mode = "replace" if req.mode == "replace" else "fill"
    tasks = bulk_tasks(req)
    if req.dry:
        counts = new_counts()
        stat = {"rows": 0, "fields": {f: 0 for f in fields}, "kept": 0, "same": 0, "invalid": 0, "counts": counts}
        for t in tasks:
            ch, _why, _skip = upload_spoc(t, {k: t[FOUND_COL[k]] for k in fields}, mode, ME, "bulk-" + mode, counts, dry=True, force=req.upload_all)
            for k in ch:
                stat["fields"][k] += 1
            stat["rows"] += bool(ch)
        bulk_left_out(req, counts)
        stat.update(kept=counts["kept"], same=counts["matched"], invalid=counts["failed"])
        return {"dry": True, "checked": len(tasks), "stat": stat}
    counts = new_counts()
    bulk_left_out(req, counts)                 # visible in the live counts from the start
    BULK.update(running=True, run_id=req.run_id, done=0, total=len(tasks), changed=0, msg="Uploading...",
                counts=counts, last_error="")
    threading.Thread(target=bulk_job, args=(tasks, mode, fields, req.run_id, req.upload_all), daemon=True).start()
    return {"ok": True, "total": len(tasks)}


@app.get("/api/uploads")
def api_uploads(run: int):
    rows = q("SELECT u.*, t.spoc_name, t.institute FROM spf_hub_uploads u LEFT JOIN spf_hub_tasks t ON t.id=u.task_id "
             "WHERE u.run_id=%s ORDER BY u.id DESC LIMIT 500", (run,))
    d = S.get("dev") or {}
    if rows and d:
        ids = list({str(r["spoc_id"]) for r in rows})
        cur = {}
        sel = ", ".join("{} AS {}".format(qi(c), qi("d_" + k)) for k, c in d.items())
        for ch in chunks(ids, 500):
            for r in q("SELECT {} AS k__id, {} FROM {} WHERE {} IN ({})".format(
                    qi(S["col"]["id"]), sel, qi(SPOC_TABLE), qi(S["col"]["id"]), ",".join(["%s"] * len(ch))), ch):
                cur[str(r["k__id"])] = r
        for r in rows:
            c = cur.get(str(r["spoc_id"])) or {}
            r["caspa_date"] = str(c.get("d_date") or "")
            r["caspa_time"] = fmt_time(c.get("d_time"))
            r["caspa_fields"] = s_(c.get("d_fields"))
    return rows


@app.get("/api/timeline")
def api_timeline(run: int = 0):
    """SPOCs checked per hour (last 12 h) and per day (last 7 days)."""
    w, a = ("", [])
    if run:
        w, a = " AND run_id=%s", [run]
    now = q("SELECT NOW() AS n")[0]["n"]
    hrs = {r["k"]: int0(r["n"]) for r in q(
        "SELECT DATE_FORMAT(checked_at,'%%Y-%%m-%%d %%H') AS k, COUNT(*) n FROM spf_hub_tasks "
        "WHERE checked_at >= NOW() - INTERVAL 12 HOUR" + w + " GROUP BY k", a)}
    days = {str(r["k"]): int0(r["n"]) for r in q(
        "SELECT DATE(checked_at) AS k, COUNT(*) n FROM spf_hub_tasks "
        "WHERE checked_at >= CURDATE() - INTERVAL 6 DAY" + w + " GROUP BY k", a)}
    hours, dys = [], []
    for i in range(11, -1, -1):
        t = now - datetime.timedelta(hours=i)
        hours.append({"l": t.strftime("%H"), "n": hrs.get(t.strftime("%Y-%m-%d %H"), 0)})
    for i in range(6, -1, -1):
        t = now - datetime.timedelta(days=i)
        dys.append({"l": t.strftime("%a"), "n": days.get(t.strftime("%Y-%m-%d"), 0)})
    return {"hours": hours, "days": dys}


@app.get("/api/export.csv")
def api_export(run: int = 0, runs: str = "", sales: str = ""):
    ids = [int(i) for i in re.findall(r"\d+", runs)] or [run]
    sc, sa = sales_and(sales, "t.spoc_id")          # a sales person only downloads their own SPOCs
    rows = q("SELECT t.*, COALESCE(w.host, t.worker) AS machine FROM spf_hub_tasks t "
             "LEFT JOIN spf_hub_workers w ON w.worker_id=t.worker WHERE t.run_id IN ({}){} ORDER BY t.id".format(",".join(["%s"] * len(ids)), sc), ids + sa)
    code = (q("SELECT run_code FROM spf_hub_runs WHERE id=%s", (ids[0],)) or [{"run_code": "run"}])[0]["run_code"] + ("_and_{}_more".format(len(ids) - 1) if len(ids) > 1 else "")
    cols = ["spoc_id", "institute", "state", "district", "spoc_name", "designation", "call_status", "email", "mobile",
            "status", "verification", "confidence", "matched_by", "found_name", "found_mobile", "found_landline",
            "found_email", "found_designation", "source_url", "official_site", "site_found_by", "inst_contact",
            "uploaded", "machine", "checked_at", "error"]
    buf = io.StringIO()
    wr = csv.writer(buf)
    wr.writerow(cols)
    for r in rows:
        wr.writerow([r.get(c) if r.get(c) is not None else "" for c in cols])
    return StreamingResponse(iter([buf.getvalue()]), media_type="text/csv",
                             headers={"Content-Disposition": "attachment; filename=spoc_hub_{}.csv".format(code)})


# ============================================================================= dashboard page
# The dashboard UI now lives in ../frontend (Next.js + React). This file only serves the JSON API.


# ============================================================================= entry
FAULT_FH = None
BEAT_FILE = None
WORK_DIR = os.path.join(BASE, "spoc_finder_workspace")
CHILD = {"p": None, "t": 0.0}


def spawn_worker():
    try:
        os.remove(os.path.join(WORK_DIR, "worker_beat.txt"))           # the old worker's last beat must not judge the new one
    except OSError:
        pass
    p = subprocess.Popen([sys.executable, os.path.abspath(__file__), "--worker-only", "--no-auto",
                          "--parent-pid", str(os.getpid())], cwd=BASE)
    CHILD["p"], CHILD["t"] = p, time.time()
    return p


def beat_age():
    """Seconds since the worker process last reported (it writes a small file every few seconds), None if unknown."""
    for _ in range(3):
        try:
            with open(os.path.join(WORK_DIR, "worker_beat.txt")) as f:
                t = float(f.read().strip())
        except (OSError, ValueError):
            time.sleep(0.2)
            continue
        return time.time() - t if t >= CHILD["t"] else None      # a file left by the previous (killed) worker is not a report of this one
    return None


def child_worker_id():
    try:
        with open(os.path.join(WORK_DIR, "worker_id.txt")) as f:
            return f.read().strip()
    except OSError:
        return ""


def worker_healthy():
    """True while the crawler process is alive and not silent for too long.
    One huge PDF can keep it busy for minutes without it being broken, so only a really long silence counts as frozen."""
    p = CHILD["p"]
    if p is None:
        return True                                   # not managed by this process
    if p.poll() is not None:
        return False                                  # it exited
    if time.time() - CHILD["t"] < START_SECONDS:
        return True                                   # still starting (imports, database, first heartbeat)
    age = beat_age()
    return age is not None and age < FREEZE_SECONDS


def restart_worker(reason):
    p = CHILD["p"]
    old = child_worker_id()
    if p is not None and p.poll() is None:
        try:
            p.kill()
            p.wait(10)
        except Exception:
            pass
    if old:
        try:
            x("UPDATE spf_hub_workers SET state='offline' WHERE worker_id=%s", (old,))     # so the new worker takes the same name
        except Exception:
            pass
    hub_log("Worker on {} restarted automatically ({})".format(HOST, reason), None, "warn")
    print("Worker restarted automatically:", reason)
    spawn_worker()


def ensure_worker():
    """Called by RESUME: if this machine's crawler is dead or frozen, start a fresh one right now."""
    if CHILD["p"] is not None and not worker_healthy():
        restart_worker("it was not responding when RESUME was pressed")
        return True
    return False


def watchdog_loop():
    own_link()
    time.sleep(5)
    fails = 0                                   # restarts in a row that did not stay up -> longer wait (max 60 s)
    while True:
        try:
            p = CHILD["p"]
            up = time.time() - CHILD["t"]
            if p is not None and p.poll() is not None and up > min(5 * (fails + 1), 60):
                # the crawler process is gone (crash / killed / failed to start): bring it back at once
                fails = fails + 1 if up < 120 else 0
                restart_worker("it had stopped")
            elif not worker_healthy() and up > START_SECONDS:
                fails = 0
                age = beat_age()
                restart_worker("it never reported after starting" if age is None else
                               "it was silent for {:.0f} s (limit {} s)".format(age, FREEZE_SECONDS))
            else:
                if up > 120:
                    fails = 0
                wid = child_worker_id()
                age = beat_age()
                if wid and CHILD["p"] is not None and CHILD["p"].poll() is None and age is not None and age < FREEZE_SECONDS:
                    # alive but busy inside a long step: report for it, so the dashboard does not call it offline and its SPOCs stay with it
                    x("UPDATE spf_hub_workers SET last_seen=NOW() WHERE worker_id=%s AND state<>'offline'", (wid,))
        except Exception as e:
            print("   ! watchdog:", e)
        time.sleep(10)


def pid_alive(pid):
    """Is the process with this id still running? (used by the worker process to follow its dashboard process)"""
    if sys.platform == "win32":
        import ctypes
        k = ctypes.windll.kernel32
        h = k.OpenProcess(0x00100000, False, int(pid))          # SYNCHRONIZE
        if not h:
            return False
        try:
            return k.WaitForSingleObject(h, 0) == 0x102          # WAIT_TIMEOUT: still running
        finally:
            k.CloseHandle(h)
    try:
        os.kill(int(pid), 0)
        return True
    except OSError:
        return False


def main():
    global WORKER, PORT, FAULT_FH, BEAT_FILE
    ap = argparse.ArgumentParser(description="SPOC Finder Hub - process dashboard + worker shared through MySQL")
    ap.add_argument("--worker-only", action="store_true", help="no dashboard, just take work from the queue")
    ap.add_argument("--no-worker", action="store_true", help="dashboard only, this system does no crawling")
    ap.add_argument("--no-auto", action="store_true", help="never start the old AUTO mode on this machine")
    ap.add_argument("--single-process", action="store_true", help="run the crawler inside the dashboard process (old way; a heavy crawl can freeze the page)")
    ap.add_argument("--parent-pid", type=int, default=0, help=argparse.SUPPRESS)
    ap.add_argument("--port", type=int, default=PORT)
    ap.add_argument("--lan", action="store_true", help="let other computers on the network call this API directly (no login!)")
    ap.add_argument("--no-browser", action="store_true", help="do not open the dashboard in a browser")
    args = ap.parse_args()
    PORT = args.port
    print("SPOC Finder Hub {}  |  this machine: {}".format(HUB_VERSION, HOST))
    setup_database()
    print("Database: {} on {}:{}  - hub tables ready".format(DBCFG["database"], DBCFG["host"], DBCFG["port"]))
    for p in S["problems"]:
        print("  note:", p)

    if AUTO_ON and not args.no_auto and scol("call_status"):
        threading.Thread(target=auto_loop, daemon=True).start()
        print("AUTO MODE on: {}".format(", ".join(AUTO_STATUSES)))
    else:
        print("Auto mode is off - a run starts only when someone clicks START on the dashboard.")

    child = None
    if not args.no_worker and not args.worker_only and not args.single_process:
        # the crawler runs in its OWN process: reading big PDFs can use a whole CPU core and would starve the web page
        child = spawn_worker()
        print("Worker started as its own process (pid {}) - a heavy crawl can no longer freeze this dashboard.".format(child.pid))
        threading.Thread(target=watchdog_loop, daemon=True).start()
        args.no_worker = True
    if not args.no_worker:
        WORKER = Worker()
    if args.worker_only:
        if not WORKER:
            raise SystemExit("--worker-only and --no-worker together do nothing")
        import signal
        for sig in ("SIGTERM", "SIGBREAK"):
            if hasattr(signal, sig):
                try:
                    signal.signal(getattr(signal, sig), lambda *_: WORKER.exit.set())
                except (ValueError, OSError):
                    pass
        os.makedirs(WORK_DIR, exist_ok=True)
        BEAT_FILE = os.path.join(WORK_DIR, "worker_beat.txt")
        with open(os.path.join(WORK_DIR, "worker_id.txt"), "w") as idf:
            idf.write(WORKER.id)
        FAULT_FH = open(os.path.join(WORK_DIR, "worker_stacks.log"), "a", buffering=1)
        FAULT_FH.write("--- worker started {} pid {} ---\n".format(time.strftime("%Y-%m-%d %H:%M:%S"), os.getpid()))
        if args.parent_pid:                      # started by the dashboard: stop together with it
            def follow_parent():
                while not WORKER.exit.is_set():
                    if not pid_alive(args.parent_pid):
                        print("Dashboard process closed - stopping this worker, unfinished SPOCs go back to the queue")
                        WORKER.exit.set()
                        return
                    time.sleep(3)
            threading.Thread(target=follow_parent, daemon=True).start()
        try:
            WORKER.loop()
        except KeyboardInterrupt:
            print("\nStopping this machine - its unfinished SPOCs go back to the queue")
            WORKER.shutdown()
        return

    if WORKER:
        threading.Thread(target=WORKER.loop, daemon=True).start()

    host = "0.0.0.0" if args.lan else "127.0.0.1"
    print("API: http://127.0.0.1:{}   (Ctrl+C closes this machine; other machines keep going)".format(PORT))
    print("Dashboard (Next.js): {}   - start it with 'npm run dev' in the frontend folder".format(FRONTEND_URL))
    if not args.no_browser:
        threading.Timer(1.5, lambda: webbrowser.open(FRONTEND_URL)).start()
    uvicorn.run(app, host=host, port=PORT, log_level="warning")
    if child:
        try:
            child.wait(timeout=20)               # it notices the dashboard is gone and puts its SPOCs back in the queue
        except subprocess.TimeoutExpired:
            child.terminate()
    if WORKER:
        print("Stopping this machine - its unfinished SPOCs go back to the queue")
        WORKER.shutdown()


if __name__ == "__main__":
    main()