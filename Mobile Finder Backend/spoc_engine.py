"""
spoc_finder.py  -  SPOC Contact Finder (single file: dashboard + finder engine)
=============================================================================
Keyless (no API / SERP keys). Finds mobile, landline and email for SPOCs in the
B2I activity dashboard export by reading each institute's official website -
every page and every report (PDF / Word / Excel) on it.

v2 (2026-10-05):
  - ONE result per SPOC: one person, one mobile, one landline, one email (no comma lists).
  - Designation search returns the single holder of the post, and only THAT person's
    contact details (name must be on the designation line or right next to it).
  - Email is the one that matches the person's name or post (rajesh.dhuria@, registrar@).
  - SPOCs with a blank Institute are no longer silently dropped - they are marked
    "Skipped - institute name missing".

Install once:
    pip install fastapi uvicorn python-multipart requests beautifulsoup4 lxml pandas openpyxl pdfplumber
Optional (faster PDFs + scanned-PDF OCR):
    pip install pymupdf pytesseract pillow      (+ install Tesseract OCR on the machine)
Optional (JavaScript-only college sites):
    pip install playwright  &&  playwright install chromium

Dashboard (UI):
    python spoc_finder.py                 -> opens http://127.0.0.1:8765
Command line (no UI):
    python spoc_finder.py 27_29th.xlsx
    python spoc_finder.py 27_29th.xlsx --pages 1000 --call-status "Wrong Number"
    python spoc_finder.py 27_29th.xlsx --no-search      (website + reports only)

How the website is found:
    CASPA ICP website_url (sent as 'Website') -> real email domain (SPOC + ICP institute_email) -> OpenStreetMap -> Wikipedia/Wikidata
    -> guessed domains -> DuckDuckGo -> DuckDuckGo Lite -> Mojeek -> Yahoo -> Bing
    Every candidate homepage is opened and must show the institute's name.

How a SPOC is matched:
  1. Whole site is crawled: sitemap + every internal page (sub-domains included) and every
     linked report - annual report, AQAR, NIRF, mandatory disclosure, directories (PDF/DOCX/XLSX).
     Contact / directory / report links are read first. Admission / enquiry pages are read last
     and their numbers are never used as a SPOC's contact. Header/footer numbers repeated on
     most pages are ignored.
  2. Search by NAME on all pages. Table rows are kept together, so the mobile, landline and
     email in the same row/block as the name are taken.
       - name found + designation matches     -> Verified
       - name found + designation different   -> Designation mismatch (contact of the named person)
     If the name isn't found with a contact, the website's own search box is tried, then a
     site:domain search.
  3. NAME not found (or invalid name) -> search by DESIGNATION ("Registrar", "TPO", "Dean
     Academics" ...): the ONE person holding that post on the site and their own contacts.
       - same person, name spelt differently  -> Verified
       - different person                     -> Name mismatch - designation holder found
  4. Still nothing -> search-engine snippets for the name.
Runs (v5):
  NEW RUN  -> new RUN_ID, all result columns blank, every selected SPOC searched again,
              output spoc_contacts_<RUN_ID>.xlsx (older runs' files are never overwritten)
  RESUME   -> same RUN_ID, continues with the SPOCs its checkpoint has not finished   (--resume RUN_ID)
  RE-CHECK -> fresh run that also asks the search engines again                    (--recheck)
  RE-CRAWL -> fresh run that also downloads every website again                    (--recrawl)
  SPOC results are NEVER reused between runs. Only website data (spoc_cache/) is.
Everything (crawl cache, runs/<RUN_ID>/checkpoint.json, dashboard session) is in ./spoc_finder_workspace/
"""
import warnings
warnings.filterwarnings("ignore", message=".*Python 3.8 is no longer supported.*")   # cryptography / pdfminer noise
warnings.filterwarnings("ignore", category=DeprecationWarning)
try:
    from cryptography.utils import CryptographyDeprecationWarning
    warnings.filterwarnings("ignore", category=CryptographyDeprecationWarning)
except Exception:
    pass

import argparse
import hashlib
import io
import json
import os
import pickle
import random
import re
import socket
import threading
import time
import webbrowser
import zipfile
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from difflib import SequenceMatcher
from urllib.parse import urljoin, urlparse, urlunparse, parse_qs, unquote

import pandas as pd
import requests
from bs4 import BeautifulSoup

import uvicorn
from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from pydantic import BaseModel

try:
    import pdfplumber
except ImportError:
    pdfplumber = None
try:
    import fitz                      # PyMuPDF - much faster on big annual reports
except ImportError:
    fitz = None
try:
    import pytesseract
    from PIL import Image
except ImportError:
    pytesseract = None
try:
    from playwright.sync_api import sync_playwright   # optional: JavaScript-only college sites
except ImportError:
    sync_playwright = None

# ============================================================================= config
SCRIPT_VERSION = "v6 (2026-10-05) - college website from CASPA ICP; NEW RUN = fresh SPOC search"
BASE = os.path.dirname(os.path.abspath(__file__))
WORK = os.path.join(BASE, "spoc_finder_workspace")
CACHE_DIR = os.path.join(WORK, "spoc_cache")


def load_env(path=os.path.join(BASE, ".env")):
    """Read KEY=VALUE lines of .env into os.environ (no extra package needed; real env vars win)."""
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            v = v.strip()
            if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
                v = v[1:-1]
            os.environ.setdefault(k.strip(), v)


load_env()


def db_connect():
    """MySQL connection to the CASPA replica DB using DB_* from .env  (pip install pymysql)."""
    import pymysql
    return pymysql.connect(host=os.environ["DB_HOST"], port=int(os.environ.get("DB_PORT", 3306)),
                           user=os.environ["DB_USER"], password=os.environ["DB_PASSWORD"],
                           database=os.environ["DB_NAME"], connect_timeout=15, charset="utf8mb4")

DEFAULT_MAX_PAGES = 300          # pages + reports read per site ("Full site")
RETRY_EXTRA_PAGES = 150          # a repeat run for not-found SPOCs reads this many more
MAX_QUEUE = 6000
MAX_DOC_BYTES = 40 * 1024 * 1024 # skip reports bigger than 40 MB
MAX_PDF_PAGES = 200              # pages read per PDF
OCR_PAGES = 15                   # scanned PDFs: pages OCR'd (needs pymupdf + tesseract)
FETCH_WORKERS = 5                # parallel downloads per site
REQUEST_TIMEOUT = 25
DELAY_RANGE = (1.0, 2.5)
BATCH_DELAY = (0.4, 1.0)
SEARCH_DELAY_RANGE = (4.0, 8.0)  # DuckDuckGo blocks fast bursts - keep this slow
WINDOW_CHARS = 350
SEARCH_COOLDOWN = 1800           # once a search engine blocks us, don't touch it for 30 min
MAX_RENDER = 60                  # pages per site opened in a real browser (needs playwright)

# admission / enquiry / helpline contacts are never taken as a SPOC's contact
ADMISSION_RE = re.compile(r"admission|admn\b|enquir|inquir|help\s?line|help\s?desk|toll[\s\-]?free|"
                          r"counsel+ing|apply\s+now|apply\s+online|prospective\s+student", re.I)
ADMISSION_MAIL_RE = re.compile(r"^(admission|admissions|admn|admit|enquiry|enquiries|inquiry|inquiries|"
                               r"apply|counsel|helpdesk|helpline|join|ug|pg)\b", re.I)
ADMISSION_URL_RE = re.compile(r"admission|apply-?online|apply-?now|enquir|inquir", re.I)
WEBSITE_COLS = {"website", "website url", "web site", "url", "institute website", "college website",
                "official website", "site", "web", "institute url", "college url"}

HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"),
    "Accept-Language": "en-IN,en;q=0.9",
}

# links containing these are read first
PAGE_KEYWORDS = [
    "contact", "directory", "telephone", "phone", "administration", "administrative",
    "officers", "officials", "authorities", "dean", "principal", "registrar",
    "vice-chancellor", "vice chancellor", "chancellor", "director", "placement", "training",
    "t&p", "tpo", "career", "faculty", "people", "staff", "hod", "department",
    "iqac", "mandatory", "disclosure", "nirf", "aicte", "naac", "aqar", "ssr", "annual",
    "report", "committee", "about", "leadership", "management", "governance", "controller",
    "examination", "office", "who", "profile", "team", "cell", "coordinator", "prospectus",
    "brochure", "information", "rti", "proactive",
]
DOC_EXT = (".pdf", ".docx", ".xlsx")
SKIP_EXT = (".jpg", ".jpeg", ".png", ".gif", ".svg", ".webp", ".bmp", ".ico", ".mp4", ".mp3",
            ".avi", ".mov", ".wmv", ".zip", ".rar", ".7z", ".exe", ".apk", ".css", ".js",
            ".woff", ".woff2", ".ttf", ".eot", ".xml", ".json", ".ppt", ".pptx", ".doc", ".xls")
SKIP_URL_PARTS = ("login", "logout", "signin", "sign-in", "wp-admin", "wp-login", "/feed",
                  "replytocom", "share=", "print=", "/tag/", "/author/", "calendar", "javascript:",
                  "whatsapp", "/cart", "add-to-cart", "lang=", "/search?", "?s=")

BAD_DOMAINS = list(dict.fromkeys([
    "wikipedia", "shiksha", "collegedunia", "careers360", "justdial", "facebook",
    "linkedin", "instagram", "twitter", "x.com", "youtube", "getmyuni", "collegedekho",
    "indiastudychannel", "universitykart", "zaubacorp", "quora", "glassdoor",
    "indeed", "naukri", "google", "maps", "sulekha", "yellowpages", "embibe",
    "collegesearch", "targetstudy", "jagranjosh", "indiatoday", "timesofindia",
    "ambitionbox", "leverageedu", "stoodnt", "uniapply", "duckduckgo",
    "4icu", "topuniversities", "universityguru", "indcareer", "careerindia", "edufever", "collegebatch",
    "minglebox", "kollegeapply", "studyguideindia", "college4u", "eduvidya", "admissionindia",
    "collegedost", "zollege", "infollion", "pinterest", "tripadvisor", "mapcarta",
    "wikimapia", "indiamart", "tradeindia", "crunchbase", "tofler",
    "aishe.gov", "ugc.gov", "aicte-india", "naac.gov", "nirfindia", "blogspot", "wordpress.com",
    "medium.com", "scribd", "slideshare", "issuu", "academia.edu", "researchgate",
]))
FREE_MAIL = ["gmail", "yahoo", "rediffmail", "hotmail", "outlook", "ymail", "live.", "icloud"]

TITLE_RE = re.compile(r"^\s*((professor|prof|dr|mrs|mr|miss|ms|shri|smt|sri|sh|er|capt|col|lt)(?![a-z])\.?\s*)+", re.I)

JUNK_WORDS = {
    "officer", "dean", "principal", "director", "registrar", "chancellor", "message",
    "profile", "hospital", "school", "college", "university", "institute", "sciences",
    "science", "department", "administrators", "administrative", "chief", "executive",
    "superintendent", "minister", "honorable", "hon'ble", "extended", "date", "download",
    "jai", "hind", "learning", "leads", "welcome", "research", "development", "academic",
    "affairs", "liberal", "arts", "nodal", "key", "iit", "delhi", "click", "read", "more",
    "notice", "admission", "board", "committee", "cell", "office", "health", "allied",
    "medical", "engineering", "technology", "management", "polytechnic", "centre", "center",
    "social", "links", "testimonials", "gallery", "news", "events", "home", "contact", "us",
    "policies", "policy", "corporate", "co", "vision", "mission", "about", "login", "portal",
    "professor", "head", "coordinator", "secretary", "placement", "training", "library",
}

DESIGNATION_WORDS = [
    "vice-chancellor", "vice chancellor", "pro-vice chancellor", "chancellor", "registrar",
    "deputy registrar", "assistant registrar", "controller of examinations", "principal",
    "vice principal", "director", "dean", "associate dean", "assistant dean", "head",
    "hod", "professor", "associate professor", "assistant professor", "placement officer",
    "training and placement", "t&p", "tpo", "coordinator", "convener", "chairperson",
    "librarian", "finance officer", "accounts officer", "nodal officer", "iqac",
    "secretary", "chairman", "president", "ceo", "superintendent",
]

# role -> phrases that mean that role on a website. Order = most specific first.
ROLE_SYNONYMS = [
    ("pro vice chancellor", ["pro vice chancellor", "pro-vice chancellor", "pro vice-chancellor",
                             "pro-vice-chancellor", "pvc"]),
    ("vice chancellor", ["vice chancellor", "vice-chancellor", "vc"]),
    ("vice principal", ["vice principal", "vice-principal"]),
    ("controller of examinations", ["controller of examinations", "controller of examination", "coe"]),
    ("placement", ["training and placement officer", "training & placement officer",
                   "training and placement", "training & placement", "t&p officer", "t & p officer",
                   "placement officer", "tpo", "placement cell", "head placement", "placement coordinator",
                   "career development", "placements", "corporate relations"]),
    ("iqac", ["iqac coordinator", "director iqac", "iqac director", "iqac"]),
    ("finance officer", ["finance officer", "comptroller"]),
    ("registrar", ["registrar"]),
    ("principal", ["principal"]),
    ("chancellor", ["chancellor"]),
    ("director", ["director"]),
    ("dean", ["dean"]),
    ("librarian", ["librarian"]),
    ("hod", ["head of the department", "head of department", "hod", "head"]),
    ("ceo", ["chief executive officer", "ceo"]),
    ("chairman", ["chairman", "chairperson", "president"]),
    ("secretary", ["secretary", "correspondent"]),
]
ROLE_INPUT_ALIASES = {"tpo": "placement", "t&p": "placement", "placement": "placement",
                      "training": "placement", "career": "placement", "vc": "vice chancellor",
                      "head": "hod", "hod": "hod", "coe": "controller of examinations"}
# roles that are one person per institute - safe to search without extra words
UNIQUE_ROLES = {"pro vice chancellor", "vice chancellor", "vice principal", "controller of examinations",
                "placement", "iqac", "finance officer", "registrar", "principal", "chancellor",
                "director", "librarian", "ceo"}
PREFIX_WORDS = {"assistant", "asst", "deputy", "dy", "joint", "associate", "pro", "additional",
                "addl", "vice", "officiating", "former", "ex", "student", "students"}
QUAL_STOP = {"of", "the", "and", "for", "in", "&", "officer", "i/c", "ic", "in-charge", "incharge",
             "charge", "dr", "prof", "mr", "mrs", "ms", "-", "cum", "a", "an", "to", "at", "o"}

MOBILE_RE = re.compile(r"(?<!\d)(?:\+?91[\s\-.]?|0)?([6-9]\d{2}[\s\-.]?\d{3}[\s\-.]?\d{4}|[6-9]\d{4}[\s\-.]?\d{5})(?!\d)")
LANDLINE_RE = re.compile(r"(?<!\d)(?:\+?91[\s\-]?)?\(?0\d{2,4}\)?[\s\-/]{0,3}\d{2,4}[\s\-]?\d{3,5}(?!\d)")
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
IMG_TAIL = (".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg")
PERSON_START_RE = re.compile(r"^\s*(professor|prof|dr|mrs|mr|ms|shri|smt|sri|sh)\b\.?", re.I)
PERSON_NAME_RE = re.compile(
    r"\b(?:Professor|Prof|Dr|Mrs|Mr|Ms|Shri|Smt|Sri|Sh|Er)\.?[ \t]{1,2}"
    r"((?:(?:Prof|Dr)\.?[ ]{1,2})?[A-Z][A-Za-z'\-]*\.?"
    r"(?:[ ]{1,2}(?!(?:Professor|Prof|Dr|Mrs|Mr|Ms|Shri|Smt|Sri|Sh)\b)[A-Z][A-Za-z'\-]*\.?){0,4})")

LOG_HOOK = None    # set by the dashboard to stream progress into the UI
STOP_HOOK = None   # set by the dashboard so Stop also interrupts a crawl


def log(msg):
    if LOG_HOOK:
        LOG_HOOK(msg)
    else:
        print(msg)


session = requests.Session()
session.headers.update(HEADERS)
adapter = requests.adapters.HTTPAdapter(pool_connections=20, pool_maxsize=20)
session.mount("http://", adapter)
session.mount("https://", adapter)
requests.packages.urllib3.disable_warnings()


# ============================================================================= helpers
def polite_sleep(rng=DELAY_RANGE):
    time.sleep(random.uniform(*rng))


def cache_path(key):
    os.makedirs(CACHE_DIR, exist_ok=True)
    return os.path.join(CACHE_DIR, hashlib.md5(key.encode()).hexdigest() + ".json")


def cache_get(key):
    p = cache_path(key)
    if os.path.exists(p):
        try:
            with open(p, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return None
    return None


def cache_set(key, value):
    tmp = cache_path(key) + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(value, f, ensure_ascii=False)
    os.replace(tmp, cache_path(key))


def fetch(url, tries=2, timeout=None):
    """Download a page or report. Returns (final_url, content_type, bytes) or (url, None, None)."""
    for _ in range(tries):
        try:
            with session.get(url, timeout=timeout or REQUEST_TIMEOUT, allow_redirects=True, verify=False,
                             stream=True) as r:
                if r.status_code == 200:
                    if int(r.headers.get("Content-Length") or 0) > MAX_DOC_BYTES:
                        return r.url, None, None
                    buf = io.BytesIO()
                    for chunk in r.iter_content(65536):
                        buf.write(chunk)
                        if buf.tell() > MAX_DOC_BYTES:
                            return r.url, None, None
                    return r.url, r.headers.get("Content-Type", "").lower(), buf.getvalue()
                if r.status_code in (401, 403, 404, 410):
                    return url, None, None
        except (requests.RequestException, ValueError):
            pass
        polite_sleep()
    return url, None, None


_LONG_WS = re.compile(r"\s{100,}")


def deobfuscate(text):
    """'name [at] college [dot] ac [dot] in' -> 'name@college.ac.in'."""
    # PDF text can hold runs of hundreds of thousands of spaces. The patterns below begin with \s*, which takes quadratic time
    # on such a run (one call could run for hours and freeze the whole worker), so squeeze very long runs first.
    text = _LONG_WS.sub(lambda m: "\n\n" if "\n" in m.group() else " ", text)
    t = re.sub(r"\s*[\[\(\{]\s*at\s*[\]\)\}]\s*", "@", text, flags=re.I)
    t = re.sub(r"\s*[\[\(\{]\s*dot\s*[\]\)\}]\s*", ".", t, flags=re.I)
    t = re.sub(r"(?<=[a-z0-9._\-])\s+at\s+(?=[a-z0-9\-]+(?:\s*(?:\.|\bdot\b)\s*[a-z]{2,6})*"
               r"\s*(?:\.|\bdot\b)\s*(?:in|com|org|edu|ac|net|gov|res)\b)", "@", t, flags=re.I)
    t = re.sub(r"(?<=[a-z0-9])\s+dot\s+(?=(?:in|com|org|edu|ac|net|gov|res)\b)", ".", t, flags=re.I)
    return t


def domain_of(url):
    try:
        d = urlparse(url).netloc.lower()
    except ValueError:
        return ""
    return d[4:] if d.startswith("www.") else d


def norm_url(u):
    p = urlparse(u)
    q = "&".join(x for x in p.query.split("&")
                 if x and not x.lower().startswith(("utm_", "fbclid", "gclid")))
    netloc = p.netloc.lower()
    if netloc.startswith("www."):
        netloc = netloc[4:]
    return urlunparse((p.scheme, netloc, p.path or "/", "", q, ""))


def in_site(url, roots):
    d = domain_of(url)
    return any(d == r or d.endswith("." + r) for r in roots)


def doc_kind(url, ctype):
    u = url.lower().split("?")[0]
    c = ctype or ""
    if "pdf" in c or u.endswith(".pdf"):
        return "pdf"
    if "wordprocessingml" in c or u.endswith(".docx"):
        return "docx"
    if "spreadsheetml" in c or u.endswith(".xlsx"):
        return "xlsx"
    if "html" in c:
        return "html"
    return None


def sniff_kind(url, ctype, content):
    """doc_kind, falling back to the file's first bytes when the server sends no content type."""
    k = doc_kind(url, ctype)
    if k:
        return k
    head = content[:600].lower()
    if head.startswith(b"%pdf"):
        return "pdf"
    if b"<html" in head or b"<!doctype html" in head or b"<body" in head:
        return "html"
    if head.startswith(b"pk") and (url.lower().endswith(".docx") or b"word/" in content[:4000]):
        return "docx"
    return None


def norm_phone(raw):
    digits = re.sub(r"\D", "", raw)
    if len(digits) >= 12 and digits.startswith("91"):
        digits = digits[2:]
    if len(digits) == 11 and digits.startswith("0"):
        digits = digits[1:]
    if len(digits) == 10 and digits[0] in "6789":
        return "+91" + digits
    return None


# ============================================================================= text extraction
def html_to_text(content):
    """Visible text with every table row on ONE line ('Name | Designation | Phone | Email')."""
    soup = BeautifulSoup(content, "lxml")
    for tag in soup(["script", "style", "noscript", "svg", "iframe"]):
        tag.decompose()
    # addresses hidden in mailto:/tel: links -> put them in the text next to the link
    for a in soup.select("a[href^='mailto:'], a[href^='tel:'], a[href^='MAILTO:']"):
        val = unquote(a["href"].split(":", 1)[1].split("?")[0]).strip()
        if val and val.lower() not in a.get_text().lower():
            a.append(" " + val)
    links = [(a["href"], a.get_text(" ", strip=True)[:120]) for a in soup.find_all("a", href=True)]
    for tr in soup.find_all("tr"):
        cells = [c.get_text(" ", strip=True) for c in tr.find_all(["td", "th"], recursive=False)]
        cells = [c for c in cells if c]
        if cells:
            tr.replace_with(soup.new_string("\n" + " | ".join(cells) + "\n"))
    text = soup.get_text("\n", strip=True)
    return deobfuscate(text), links


def pdf_to_text(content):
    text = ""
    if fitz:
        try:
            doc = fitz.open(stream=content, filetype="pdf")
            n = min(len(doc), MAX_PDF_PAGES)
            text = "\n".join(doc[i].get_text("text", sort=True) for i in range(n))
            if len(text.strip()) < 200 and pytesseract:           # scanned report -> OCR
                parts = []
                for i in range(min(len(doc), OCR_PAGES)):
                    pix = doc[i].get_pixmap(dpi=200)
                    parts.append(pytesseract.image_to_string(Image.open(io.BytesIO(pix.tobytes("png")))))
                text = "\n".join(parts)
            doc.close()
        except Exception:
            text = ""
    if not text.strip() and pdfplumber:
        try:
            with pdfplumber.open(io.BytesIO(content)) as pdf:
                text = "\n".join((p.extract_text() or "") for p in pdf.pages[:MAX_PDF_PAGES])
        except Exception:
            text = ""
    return deobfuscate(text)


def docx_to_text(content):
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as z:
            xml = z.read("word/document.xml").decode("utf8", "ignore")
    except Exception:
        return ""
    # keep each table row on one line: paragraphs inside a cell become spaces
    xml = re.sub(r"<w:tr[ >].*?</w:tr>",
                 lambda m: re.sub(r"</w:p>|<w:br/>", " ", m.group(0)).replace("</w:tc>", " | ") + "\n",
                 xml, flags=re.S)
    xml = re.sub(r"</w:p>|<w:br/>", "\n", xml)
    text = re.sub(r"<[^>]+>", "", xml)
    text = re.sub(r"&amp;", "&", text)
    return deobfuscate(text)


def xlsx_to_text(content):
    try:
        from openpyxl import load_workbook
        wb = load_workbook(io.BytesIO(content), read_only=True, data_only=True)
        lines = []
        for ws in wb.worksheets:
            for i, row in enumerate(ws.iter_rows(values_only=True)):
                if i > 5000:
                    break
                cells = [str(c).strip() for c in row if c is not None and str(c).strip()]
                if cells:
                    lines.append(" | ".join(cells))
        return deobfuscate("\n".join(lines))
    except Exception:
        return ""


EXTRACTORS = {"pdf": pdf_to_text, "docx": docx_to_text, "xlsx": xlsx_to_text}


# ============================================================================= names
def clean_name(raw):
    if not isinstance(raw, str):
        return ""
    n = raw.replace("Download", " ")
    n = re.sub(r"[^A-Za-z.\s']", " ", n)
    n = TITLE_RE.sub("", n)
    n = re.sub(r"\.", ". ", n)
    n = re.sub(r"\s+", " ", n).strip(" .")
    return n.title()


def name_quality(raw, cleaned):
    """'OK' for a person-like name, otherwise a reason it's junk."""
    if not cleaned:
        return "Empty"
    words = [w.strip(".").lower() for w in cleaned.split()]
    if any(w in JUNK_WORDS for w in words):
        return "Junk - looks like heading/role, re-harvest name"
    if not [w for w in words if len(w) > 2]:
        return "Junk - initials only"
    if len(words) > 6:
        return "Junk - too long"
    return "OK"


def name_tokens(cleaned):
    parts = [p.strip(".").lower() for p in cleaned.split() if p.strip(".")]
    return [p for p in parts if len(p) > 1], [p for p in parts if len(p) == 1]


def names_similar(a, b):
    """Same person written differently? ('R. K. Dhuria' ~ 'Rajesh Kumar Dhuria')."""
    fa, ia = name_tokens(clean_name(a))
    fb, ib = name_tokens(clean_name(b))
    if not fa or not fb:
        return False
    sa, sb = set(fa), set(fb)
    common = sa & sb
    if len(common) >= 2 or (common and (len(sa) == 1 or len(sb) == 1)):
        return True
    if common:                                   # one shared token + initials agree
        rest_a = {t[0] for t in sa - common} | set(ia)
        rest_b = {t[0] for t in sb - common} | set(ib)
        if rest_a & rest_b:
            return True
    return SequenceMatcher(None, "".join(sorted(fa)), "".join(sorted(fb))).ratio() > 0.85


def find_name_positions(text, cleaned):
    """(index, score) where the person's name appears. 3 = full name, 2 = surname + more, 1 = weak."""
    full, initials = name_tokens(cleaned)
    if not full:
        return []
    low = text.lower()
    anchor = max(full, key=len)
    others = [t for t in full if t != anchor]
    hits = []
    for m in re.finditer(r"\b" + re.escape(anchor) + r"\b", low):
        chunk = low[max(0, m.start() - 60):m.end() + 60]
        found_full = sum(1 for t in others if re.search(r"\b" + re.escape(t) + r"\b", chunk))
        found_init = sum(1 for i in initials if re.search(r"\b" + i + r"\b\.?", chunk))
        if others and found_full == len(others):
            score = 3
        elif found_full or found_init:
            score = 2
        elif not others and not initials:
            score = 2
        else:
            score = 1
        hits.append((m.start(), score))
    return hits


# ============================================================================= contact extraction
PLACEHOLDER_DOMAINS = set()      # filled by detect_placeholder_domains()


def clean_emails(found):
    out = []
    for e in found:
        e = e.strip(".").lower()
        if e.endswith(IMG_TAIL) or e.split("@")[-1] in PLACEHOLDER_DOMAINS:
            continue
        out.append(e)
    return out


SITE_EXCLUDE = frozenset()   # numbers/emails printed on most pages of the current site (header/footer)


def is_admission_context(seg, start, end):
    """True when the number/email is labelled as admission / enquiry / helpline."""
    ls = seg.rfind("\n", 0, start) + 1
    le = seg.find("\n", end)
    line = seg[ls:len(seg) if le < 0 else le]
    before = seg[max(ls, start - 90):start]
    if ADMISSION_RE.search(before):
        return True
    return len(line) < 160 and bool(ADMISSION_RE.search(line))


def grab_contacts(seg, exclude=frozenset()):
    """Mobiles, landlines, emails in seg - minus admission/enquiry ones and minus `exclude`."""
    mob, land, em = [], [], []
    for m in MOBILE_RE.finditer(seg):
        v = norm_phone(m.group(0))
        if v and v not in exclude and not is_admission_context(seg, m.start(), m.end()):
            mob.append(v)
    for m in LANDLINE_RE.finditer(seg):
        v = m.group(0).strip()
        if not norm_phone(v) and v not in exclude and not is_admission_context(seg, m.start(), m.end()):
            land.append(v)
    for m in EMAIL_RE.finditer(seg):
        for v in clean_emails([m.group(0)]):
            if v not in exclude and not ADMISSION_MAIL_RE.match(v) \
                    and not is_admission_context(seg, m.start(), m.end()):
                em.append(v)
    return mob, land, em


def sitewide_contacts(pages):
    """Numbers/emails repeated on 25%+ of a site's pages = header/footer, not a person's contact."""
    html = [p for p in pages if p.get("kind", "page") == "page"]
    if len(html) < 8:
        return frozenset()
    cnt = Counter()
    for p in html:
        mob, land, em = grab_contacts(p["text"][:60000])
        cnt.update(set(mob + land + em))
    lim = max(5, int(len(html) * 0.25))
    return frozenset(v for v, c in cnt.items() if c >= lim)


def use_site(pages):
    """Call once per institute before matching its SPOCs."""
    global SITE_EXCLUDE
    SITE_EXCLUDE = sitewide_contacts(pages)
    if SITE_EXCLUDE:
        log(f"   ignoring {len(SITE_EXCLUDE)} header/footer contact(s) repeated on most pages")


def extract_near(text, pos, window=WINDOW_CHARS):
    """
    Contacts belonging to the entry at `pos`: that line (a whole table row), and up to 4
    lines after it - stopping where the next person's entry starts - plus the line before
    as a fallback. Keeps one person's number from bleeding onto the next.
    """
    line_start = text.rfind("\n", 0, pos) + 1
    lines_before = text[:line_start].split("\n")
    prev_line = lines_before[-2] if len(lines_before) >= 2 else ""
    after = text[line_start:line_start + window * 2].split("\n")
    block = [after[0]]
    if " | " not in after[0]:                    # a table row is complete on its own
        for ln in after[1:5]:
            if PERSON_START_RE.match(ln) or " | " in ln or PERSON_NAME_RE.search(ln):
                break                            # next person's entry starts here
            block.append(ln)
    head = [] if (PERSON_START_RE.match(prev_line) or " | " in prev_line) else [prev_line]

    # the name's own line may carry any number; other lines skip header/footer numbers
    m1, l1, e1 = grab_contacts(block[0])
    m2, l2, e2 = grab_contacts("\n".join(block[1:]), SITE_EXCLUDE)
    mobiles, landlines, emails = m1 + m2, l1 + l2, e1 + e2
    if not (mobiles or landlines or emails):
        mobiles, landlines, emails = grab_contacts("\n".join(head), SITE_EXCLUDE)

    desig = None
    for ln in [block[0]] + head + block[1:]:
        low = ln.lower()
        if any(re.search(r"\b" + re.escape(d) + r"\b", low) for d in DESIGNATION_WORDS):
            desig = re.sub(r"\s+", " ", ln).strip()[:140]
            break
    return {
        "mobile": mobiles[0] if mobiles else None,
        "mobile_all": ", ".join(dict.fromkeys(mobiles)),
        "landline": landlines[0] if landlines else None,
        "landline_all": ", ".join(dict.fromkeys(landlines)),
        "email": emails[0] if emails else None,
        "email_all": ", ".join(dict.fromkeys(emails)),
        "designation": desig,
    }


def has_contact(info):
    return bool(info and (info["mobile"] or info["email"] or info["landline"]))


# ============================================================================= designation
def role_spec(designation):
    """'Dean - Academic Affairs' -> {'role': 'dean', 'prefix': set(), 'qual': {'academic','affairs'}}"""
    d = re.sub(r"[^a-z&/\s\-]", " ", str(designation or "").lower())
    d = re.sub(r"\s+", " ", d).strip()
    if not d:
        return None
    role, matched = None, ""
    for key, syns in ROLE_SYNONYMS:
        for s in syns:
            if len(s) <= 3 and s not in ("vc", "hod", "tpo", "coe", "pvc", "ceo"):
                continue
            if re.search(r"(?<![a-z])" + re.escape(s) + r"(?![a-z])", d):
                role, matched = key, s
                break
        if role:
            break
    if not role:
        for w in d.split():
            if w in ROLE_INPUT_ALIASES:
                role, matched = ROLE_INPUT_ALIASES[w], w
                break
    if not role:
        return None
    words = d.replace(matched, " ").replace("/", " ").replace("-", " ").split()
    prefix = {w for w in words if w in PREFIX_WORDS}
    qual = {w for w in words if w not in PREFIX_WORDS and w not in QUAL_STOP and len(w) > 2}
    return {"role": role, "prefix": prefix, "qual": qual}


def role_line_score(line_low, spec):
    """How well a line on the website states this role (0 = not this role)."""
    syns = dict(ROLE_SYNONYMS)[spec["role"]]
    for s in syns:
        for m in re.finditer(r"(?<![a-z])" + re.escape(s) + r"(?![a-z])", line_low):
            before = line_low[:m.start()].split()
            prev = before[-1].strip(".,:-()") if before else ""
            if prev in PREFIX_WORDS and prev not in spec["prefix"]:
                continue                       # 'Assistant Registrar' is not 'Registrar'
            if spec["prefix"] and not (set(before[-2:]) & spec["prefix"]):
                continue                       # asked for Deputy Registrar, line says Registrar
            q_hits = sum(1 for q in spec["qual"] if q in line_low)
            if spec["role"] not in UNIQUE_ROLES and spec["qual"] and q_hits == 0:
                continue                       # 'Dean Academics' needs 'academic' on the line
            return 10 + 3 * q_hits - (2 if spec["qual"] and q_hits == 0 else 0)
    return 0


TITLE_SPLIT_RE = re.compile(r"(?=\b(?:Professor|Prof|Dr|Mrs|Mr|Ms|Shri|Smt|Sri|Sh)\.?\s+[A-Z])")
CELL_SPLIT_RE = re.compile(r"\s*\|\s*|\t+|\s{3,}|,\s*|;\s*")
NAME_STOP = JUNK_WORDS | {"and", "of", "the", "for", "&", "i/c", "incharge", "in-charge", "cum", "phone", "mobile",
                          "mob", "email", "e-mail", "tel", "contact", "no", "ph"}


def trim_name(raw):
    """'Mr. Anshul Goyal Training And' -> 'Anshul Goyal' (cut at the first role / heading word)."""
    nm = clean_name(raw)
    out = []
    for w in nm.split():
        if w.strip(".").lower() in NAME_STOP:
            break
        out.append(w)
    nm = " ".join(out)
    return nm if name_quality(nm, nm) == "OK" else ""


def split_people_pos(line):
    """[(start char, piece)] - table cells, PDF columns, then 'Dr. / Mr.' starts: one person per piece at most."""
    cells, start = [], 0
    for m in CELL_SPLIT_RE.finditer(line):
        cells.append((start, line[start:m.start()]))
        start = m.end()
    cells.append((start, line[start:]))
    out = []
    for st, cell in cells:
        cuts = [0] + [m.start() for m in TITLE_SPLIT_RE.finditer(cell) if m.start() > 0] + [len(cell)]
        for a, b in zip(cuts, cuts[1:]):
            piece = cell[a:b]
            if piece.strip():
                out.append((st + a + len(piece) - len(piece.lstrip()), piece.strip()))
    return out


def split_people(line):
    return [p for _, p in split_people_pos(line)]


def nearest_piece(line, x):
    """The piece of `line` sitting in the same column as character position x."""
    ps = split_people_pos(line)
    if not ps:
        return ""
    return min(ps, key=lambda t: abs(t[0] - x))[1]


def people_count(line):
    return len(PERSON_NAME_RE.findall(line))


def person_near(lines, i, anchor=None):
    """
    The ONE person printed with the role on line i -> (name, line index).
    When a line holds several people, the one nearest to the designation word (anchor) wins.
    """
    order = [i, i - 1, i + 1]
    for j in order:
        if not 0 <= j < len(lines):
            continue
        hits = [m for m in PERSON_NAME_RE.finditer(lines[j])]
        if anchor is not None and len(hits) > 1:
            hits.sort(key=lambda m: min(abs(m.start() - anchor), abs(m.end() - anchor)))
        for m in hits:
            nm = trim_name(m.group(0))
            if nm:
                return nm, j
    for j in order:                            # plain 'Rajesh Kumar' with no title
        if not 0 <= j < len(lines):
            continue
        cells = split_people_pos(lines[j])
        if anchor is not None:
            cells.sort(key=lambda t: abs(t[0] - anchor))
        for _, cell in cells:
            w = cell.split()
            if 2 <= len(w) <= 4 and all(re.match(r"^[A-Z][a-zA-Z.'\-]*$", x) for x in w):
                nm = trim_name(cell)
                if nm:
                    return nm, j
    return None, None


def column_contacts(lines, j, name):
    """
    Several people on one line (PDF columns, 'Dr A ... Mr B ...'): read the contacts of the
    named person's own piece only, then the SAME column on the next lines. None = one person on the line.
    """
    line = lines[j]
    pos = split_people_pos(line)
    if people_count(line) <= 1 and len(pos) <= 3:
        return None
    full = name_tokens(name)[0]
    if not full:
        return None
    surname = max(full, key=len)
    k = next((n for n, (_, pc) in enumerate(pos) if re.search(r"\b" + re.escape(surname) + r"\b", pc.lower())), None)
    if k is None:
        return None
    x = pos[k][0]
    seg = [pos[k][1]]                          # the person's piece runs until the next person starts
    for _, pc in pos[k + 1:]:
        if PERSON_START_RE.match(pc) or PERSON_NAME_RE.match(pc):
            break
        seg.append(pc)
    mob, land, em = grab_contacts("\n".join(seg))
    columns = bool(re.search(r"\S\s{3,}\S", line))
    if columns:                                # PDF columns: same column, next lines, until another name
        for ln in lines[j + 1:j + 6]:
            if not ln.strip():
                break
            pc = nearest_piece(ln, x)
            if PERSON_NAME_RE.search(pc) and not re.search(r"\b" + re.escape(surname) + r"\b", pc.lower()):
                break
            m2, l2, e2 = grab_contacts(pc, SITE_EXCLUDE)
            mob, land, em = mob or m2, land or l2, em or e2
            seg.append(pc)
    desig = None
    for pc in seg:
        if any(re.search(r"\b" + re.escape(d) + r"\b", pc.lower()) for d in DESIGNATION_WORDS):
            desig = re.sub(r"\s+", " ", pc).strip()[:140]
            break
    return {"mobile": mob[0] if mob else None, "mobile_all": mob[0] if mob else "",
            "landline": land[0] if land else None, "landline_all": land[0] if land else "",
            "email": em[0] if em else None, "email_all": ", ".join(dict.fromkeys(em)),
            "designation": desig}


def role_pos(line_low, spec):
    """Where THIS designation sits on the line (same prefix rules as role_line_score)."""
    for s_ in dict(ROLE_SYNONYMS)[spec["role"]]:
        for m in re.finditer(r"(?<![a-z])" + re.escape(s_) + r"(?![a-z])", line_low):
            before = line_low[:m.start()].split()
            prev = before[-1].strip(".,:-()") if before else ""
            if prev in PREFIX_WORDS and prev not in spec["prefix"]:
                continue
            if spec["prefix"] and not (set(before[-2:]) & spec["prefix"]):
                continue
            return m.start()
    return None


def best_email(emails, name="", designation=""):
    """ONE email for ONE person: the address that matches the person's name or post."""
    emails = [e.strip() for e in emails if e and e.strip()]
    if not emails:
        return ""
    full = name_tokens(clean_name(name))[0] if name else []
    spec = role_spec(designation)
    role_words = [re.sub(r"[^a-z]", "", s) for s in dict(ROLE_SYNONYMS).get(spec["role"], [])] if spec else []

    def score(e):
        local = re.sub(r"[^a-z]", "", e.split("@")[0].lower())
        s = 3 * sum(1 for t in full if len(t) > 2 and t in local)                     # rajesh.dhuria@
        s += 2 if any(r and len(r) > 2 and r in local for r in role_words) else 0     # registrar@, tpo@
        s += sum(1 for q in (spec["qual"] if spec else []) if q[:5] in local)         # dean.academic@
        return s
    return max(emails, key=lambda e: (score(e), -emails.index(e)))


def search_by_designation(pages, designation):
    """The ONE person who holds this designation on the site -> (rank, info, url, name) or None."""
    spec = role_spec(designation)
    if not spec or (spec["role"] not in UNIQUE_ROLES and not spec["qual"]):
        return None                            # plain 'Dean' / 'HOD' / 'Professor' is too vague
    best = None
    for pg in pages:
        if ADMISSION_URL_RE.search(pg["url"]):
            continue                           # admission / enquiry pages are not used
        text = pg["text"]
        lines = text.split("\n")
        offsets, o = [], 0
        for ln in lines:
            offsets.append(o)
            o += len(ln) + 1
        url_bonus = 1 if re.search(r"contact|director|administration|officer|authorit|placement|people",
                                   pg["url"].lower()) else 0
        for i, ln in enumerate(lines):
            if len(ln) > 260 or ADMISSION_RE.search(ln):   # prose / admission entry
                continue
            s = role_line_score(ln.lower(), spec)
            if not s:
                continue
            # the holder's name must be on the designation line or right next to it - not 2 lines away
            name, j = person_near(lines, i, role_pos(ln.lower(), spec))
            if not name:
                continue
            info = column_contacts(lines, j, name)          # several people on the line: this one's piece only
            if info is None:
                info = extract_near(text, offsets[j])       # contacts of THIS person's entry only
                if not has_contact(info) and j != i:
                    info = extract_near(text, offsets[i])
            same_line = 1 if j == i else 0                  # name + post in one row = surest match
            rank = (s, 1 if has_contact(info) else 0, same_line, url_bonus)
            if best is None or rank > best[0]:
                best = (rank, info, pg["url"], name)
    return best


def designation_match(given, found):
    if not found:
        return None
    spec = role_spec(given)
    f = found.lower()
    if spec:
        return role_line_score(f, spec) > 0
    g = (given or "").lower()
    return SequenceMatcher(None, g, f).ratio() > 0.6


# ============================================================================= search engines
NO_SEARCH = False                 # True = never use a search engine (website + reports only)
ENGINE_LABEL = {"ddg": "DuckDuckGo", "ddglite": "DuckDuckGo Lite", "bing": "Bing", "yahoo": "Yahoo",
                "mojeek": "Mojeek", "osm": "OpenStreetMap", "wikidata": "Wikipedia/Wikidata"}
BLOCKED_UNTIL = {k: 0.0 for k in ENGINE_LABEL}
FAILS = {k: 0 for k in ENGINE_LABEL}
ENGINE_HOSTS = ("duckduckgo.", "bing.", "microsoft.", "msn.", "yahoo.", "yimg.", "mojeek.", "google.",
                "wikipedia.", "wikimedia.", "openstreetmap.")


def engine_ok(name):
    return not NO_SEARCH and time.time() >= BLOCKED_UNTIL.get(name, 0.0)


def engine_failed(name, why):
    FAILS[name] = FAILS.get(name, 0) + 1
    if FAILS[name] >= 2 or why == "blocked":
        BLOCKED_UNTIL[name] = time.time() + SEARCH_COOLDOWN
        FAILS[name] = 0
        label = ENGINE_LABEL.get(name, name)
        log(f"   ! {label} {why} - not using it for {SEARCH_COOLDOWN // 60} min"
            + ("; searching only inside the websites and their reports" if name == "ddg" else ""))


def ddg_search(query, max_results=10):
    """Free DuckDuckGo HTML search -> [(url, title, snippet)]. Returns [] while blocked."""
    key = "ddg::" + query
    cached = None if SKIP_SEARCH_CACHE else cache_get(key)
    if cached is not None:
        return cached
    if not engine_ok("ddg"):
        return []
    polite_sleep(SEARCH_DELAY_RANGE)
    try:
        r = session.post("https://html.duckduckgo.com/html/", data={"q": query, "kl": "in-en"},
                         timeout=REQUEST_TIMEOUT)
    except requests.RequestException:
        engine_failed("ddg", "failed")
        return []
    if r.status_code != 200 or "anomaly" in r.text.lower() or "challenge" in r.text.lower()[:3000]:
        engine_failed("ddg", "blocked")
        return []
    FAILS["ddg"] = 0
    soup = BeautifulSoup(r.text, "lxml")
    results = []
    for res in soup.select("div.result")[:max_results]:
        a = res.select_one("a.result__a")
        if not a:
            continue
        href = a.get("href", "")
        if "uddg=" in href:
            href = unquote(parse_qs(urlparse(href).query).get("uddg", [href])[0])
        snip = res.select_one(".result__snippet")
        results.append((href, a.get_text(" ", strip=True), snip.get_text(" ", strip=True) if snip else ""))
    cache_set(key, results)
    return results


def decode_result_link(href):
    """Undo search-engine redirect wrappers (DuckDuckGo uddg=, Yahoo RU=, Bing u=a1<base64>)."""
    import base64
    if not href:
        return ""
    if href.startswith("//"):
        href = "https:" + href
    if "uddg=" in href:
        return unquote(parse_qs(urlparse(href).query).get("uddg", [""])[0])
    m = re.search(r"/RU=([^/]+)/R[KS]=", href)
    if m:
        return unquote(m.group(1))
    if "bing.com/ck/a" in href:
        u = parse_qs(urlparse(href).query).get("u", [""])[0]
        if u.startswith("a1"):
            try:
                return base64.urlsafe_b64decode(u[2:] + "=" * (-len(u[2:]) % 4)).decode("utf8", "ignore")
            except Exception:
                return ""
    return href


def result_links(html, max_results=10):
    """Any engine: every outbound result link on the page, in order (robust to layout changes)."""
    soup = BeautifulSoup(html, "lxml")
    out = []
    for a in soup.find_all("a", href=True):
        u = decode_result_link(a["href"])
        if not u.startswith("http"):
            continue
        d = domain_of(u)
        if not d or any(h in d for h in ENGINE_HOSTS):
            continue
        if u not in [x[0] for x in out]:
            out.append((u, a.get_text(" ", strip=True)[:150], ""))
        if len(out) >= max_results:
            break
    return out


def web_search(engine, query, max_results=10):
    """Other keyless engines - used only to FIND THE WEBSITE when others are blocked."""
    key = f"{engine}::{query}"
    cached = None if SKIP_SEARCH_CACHE else cache_get(key)
    if cached is not None:
        return cached
    if not engine_ok(engine):
        return []
    polite_sleep(SEARCH_DELAY_RANGE)
    try:
        if engine == "ddglite":
            r = session.post("https://lite.duckduckgo.com/lite/", data={"q": query, "kl": "in-en"},
                             timeout=REQUEST_TIMEOUT)
        elif engine == "bing":
            r = session.get("https://www.bing.com/search", params={"q": query, "setlang": "en-IN", "cc": "IN"},
                            timeout=REQUEST_TIMEOUT)
        elif engine == "yahoo":
            r = session.get("https://search.yahoo.com/search", params={"p": query}, timeout=REQUEST_TIMEOUT)
        elif engine == "mojeek":
            r = session.get("https://www.mojeek.com/search", params={"q": query}, timeout=REQUEST_TIMEOUT)
        else:
            return []
    except requests.RequestException:
        engine_failed(engine, "failed")
        return []
    low = r.text.lower()[:30000]
    if r.status_code != 200 or "captcha" in low or "anomaly" in low or "unusual traffic" in low:
        engine_failed(engine, "blocked")
        return []
    FAILS[engine] = 0
    results = result_links(r.text, max_results)
    cache_set(key, results)
    return results


def bing_search(query, max_results=10):
    """Bing results (used only to find an institute's website)."""
    return web_search("bing", query, max_results)


def osm_websites(institute, district, state):
    """OpenStreetMap (Nominatim, free, no key): colleges often carry a 'website' tag."""
    out = []
    for q in (f"{institute}, {district}, {state}, India", f"{institute}, {state}, India", f"{institute}, India"):
        q = re.sub(r"(,\s*)+", ", ", q.replace("nan", "")).strip(", ")
        key = "osm::" + q
        data = cache_get(key)
        if data is None:
            if not engine_ok("osm"):
                return out
            time.sleep(1.1)                       # Nominatim policy: max 1 request per second
            try:
                r = session.get("https://nominatim.openstreetmap.org/search",
                                params={"q": q, "format": "jsonv2", "extratags": 1, "limit": 5,
                                        "countrycodes": "in", "addressdetails": 1},
                                headers={"User-Agent": "SPOC-Contact-Finder/1.0 (college contact research)"},
                                timeout=REQUEST_TIMEOUT)
                if r.status_code != 200:
                    engine_failed("osm", "blocked")
                    return out
                data = r.json()
            except (requests.RequestException, ValueError):
                engine_failed("osm", "failed")
                return out
            cache_set(key, data)
        for item in data:
            ex = item.get("extratags") or {}
            w = ex.get("website") or ex.get("contact:website") or ex.get("url") or ex.get("operator:website")
            if w:
                out.append(w if w.startswith("http") else "https://" + w)
        if out:
            return out
    return out


def wikidata_websites(institute):
    """Wikipedia + Wikidata (free, no key): 'official website' of universities and bigger colleges."""
    key = "wd::" + institute
    cached = cache_get(key)
    if cached is not None:
        return cached
    if not engine_ok("wikidata"):
        return []
    ua = {"User-Agent": "SPOC-Contact-Finder/1.0 (college contact research)"}
    ids = []
    try:
        r = session.get("https://www.wikidata.org/w/api.php", headers=ua, timeout=REQUEST_TIMEOUT,
                        params={"action": "wbsearchentities", "search": institute, "language": "en",
                                "type": "item", "limit": 5, "format": "json"})
        ids += [x["id"] for x in r.json().get("search", [])]
        r = session.get("https://en.wikipedia.org/w/api.php", headers=ua, timeout=REQUEST_TIMEOUT,
                        params={"action": "query", "list": "search", "srsearch": institute,
                                "srlimit": 3, "format": "json"})
        titles = [x["title"] for x in r.json().get("query", {}).get("search", [])]
        if titles:
            r = session.get("https://en.wikipedia.org/w/api.php", headers=ua, timeout=REQUEST_TIMEOUT,
                            params={"action": "query", "prop": "pageprops", "titles": "|".join(titles),
                                    "format": "json"})
            for pg in r.json().get("query", {}).get("pages", {}).values():
                q = pg.get("pageprops", {}).get("wikibase_item")
                if q:
                    ids.append(q)
        ids = list(dict.fromkeys(ids))[:8]
        out = []
        if ids:
            r = session.get("https://www.wikidata.org/w/api.php", headers=ua, timeout=REQUEST_TIMEOUT,
                            params={"action": "wbgetentities", "ids": "|".join(ids), "props": "claims",
                                    "format": "json"})
            for qid in ids:
                ent = r.json().get("entities", {}).get(qid, {})
                for c in ent.get("claims", {}).get("P856", []):
                    v = c.get("mainsnak", {}).get("datavalue", {}).get("value")
                    if isinstance(v, str):
                        out.append(v)
    except (requests.RequestException, ValueError, KeyError):
        engine_failed("wikidata", "failed")
        return []
    cache_set(key, out)
    return out


# ============================================================================= official website
GENERIC_STEMS = {"college", "univmail", "faculty", "campus", "academia", "staff", "mail", "email",
                 "edu", "university", "institute", "dept", "department", "school", "example", "test"}
STOP = {"of", "and", "the", "for", "in", "at", "&"}


def domain_relates(domain, institute):
    """Does the email domain look like it belongs to this institute? (iitk.ac.in ~ IIT Kanpur)"""
    stem = re.sub(r"[^a-z]", "", domain.split(".")[0].lower())
    if not stem or stem in GENERIC_STEMS:
        return False
    words = [w for w in re.findall(r"[a-z]+", str(institute).lower()) if w not in STOP]
    if not words:
        return False
    compressed = "".join(words)
    acronym = "".join(w[0] for w in words)
    if stem in compressed or (len(stem) >= 4 and any(w.startswith(stem[:4]) for w in words if len(w) >= 4)):
        return True
    if acronym.startswith(stem[:3]) or stem.startswith(acronym[:3]):
        return True
    return len(stem) <= 5 and stem[0] == acronym[0]


def detect_placeholder_domains(df):
    """Generated placeholder domains: generic stem, or shared by 2+ institutes and matching none."""
    tmp = df[["Institute", "Email"]].dropna()
    tmp = tmp[tmp["Email"].astype(str).str.contains("@")]
    tmp = tmp.assign(dom=tmp["Email"].astype(str).str.split("@").str[-1].str.strip().str.lower())
    PLACEHOLDER_DOMAINS.clear()
    for dom, grp in tmp.groupby("dom"):
        if any(f in dom for f in FREE_MAIL):
            continue
        insts = grp["Institute"].unique()
        if dom.split(".")[0] in GENERIC_STEMS or (len(insts) >= 2 and not any(domain_relates(dom, i) for i in insts)):
            PLACEHOLDER_DOMAINS.add(dom)
    return set(PLACEHOLDER_DOMAINS)


def official_domain_from_emails(emails, institute=""):
    for e in emails:
        if isinstance(e, str) and "@" in e:
            d = e.split("@")[-1].strip().lower()
            if d in PLACEHOLDER_DOMAINS or any(f in d for f in FREE_MAIL):
                continue
            if institute and not domain_relates(d, institute):
                continue
            return d
    return None


GENERIC_NAME_WORDS = {
    "college", "university", "institute", "institution", "engineering", "technology", "technological",
    "science", "sciences", "arts", "commerce", "management", "studies", "research", "education",
    "educational", "academy", "school", "centre", "center", "national", "government", "govt",
    "women", "womens", "autonomous", "deemed", "private", "state", "central", "higher", "learning",
    "medical", "dental", "pharmacy", "polytechnic", "nursing", "law", "applied", "advanced",
    "professional", "degree", "first", "grade", "post", "graduate", "memorial", "trust", "society",
    "group", "campus", "india", "indian", "international", "global", "mahavidyalaya", "vidyalaya",
    "vishwavidyalaya", "allied", "health", "hospital", "computer", "information", "business",
}


def site_root(url):
    p = urlparse(url)
    return f"{p.scheme}://{p.netloc}"


HOME_CACHE = {}


def resolve_base(url):
    """
    Open the institute's homepage trying https/http and with/without 'www.' - many college
    domains only answer on one of these. Returns the working root URL or None.
    """
    if not url:
        return None
    url = str(url).strip()
    if not url.startswith("http"):
        url = "https://" + url
    host = urlparse(url).netloc.lower()
    if not host:
        return None
    bare = host[4:] if host.startswith("www.") else host
    tried = []
    for cand in (f"https://{host}", f"https://www.{bare}", f"https://{bare}",
                 f"http://www.{bare}", f"http://{bare}"):
        if cand in tried:
            continue
        tried.append(cand)
        final, ctype, content = fetch(cand + "/", tries=1, timeout=15)
        if content and sniff_kind(final, ctype, content) == "html":
            base = site_root(final)
            HOME_CACHE[base] = content
            return base
    return None


def _clean_place(v):
    v = str(v or "").strip().lower()
    return "" if v in ("nan", "none", "-", "") else v


def homepage_score(base, institute, district="", state=""):
    """
    How strongly a homepage belongs to THIS institute: distinctive words of its name in the
    title/text, plus its district and state (separates same-name colleges in different towns).
    """
    content = HOME_CACHE.get(base)
    if content is None:
        _, _, content = fetch(base + "/", tries=1, timeout=15)
    if not content:
        return 0
    soup = BeautifulSoup(content, "lxml")
    title = (soup.title.get_text(" ", strip=True) if soup.title else "").lower()
    text = title + " " + soup.get_text(" ", strip=True)[:15000].lower()
    words = [w for w in re.findall(r"[a-z]+", str(institute).lower()) if w not in STOP]
    distinct = [w for w in words if w not in GENERIC_NAME_WORDS and len(w) > 2]
    acronym = "".join(w[0] for w in words)
    score = sum(2 if w in title else 1 for w in distinct if re.search(r"\b" + w, text))
    if len(acronym) >= 3 and re.search(r"\b" + acronym + r"\b", text):
        score += 1
    d, st = _clean_place(district), _clean_place(state)
    if d and d in text:
        score += 2
    if st and st in text:
        score += 1
    if any(b in domain_of(base) for b in BAD_DOMAINS):
        score -= 10
    return score


def score_needed(institute):
    distinct = [w for w in re.findall(r"[a-z]+", str(institute).lower())
                if w not in STOP and w not in GENERIC_NAME_WORDS and len(w) > 2]
    return 3 if len(distinct) >= 2 else 2


def guess_domains(institute, district=""):
    words = [w for w in re.findall(r"[a-z]+", str(institute).lower()) if w not in STOP]
    if not words:
        return []
    distinct = [w for w in words if w not in GENERIC_NAME_WORDS and len(w) > 2]
    acr = "".join(w[0] for w in words)
    acr_d = "".join(w[0] for w in distinct)
    dist = re.sub(r"[^a-z]", "", _clean_place(district))
    stems = [acr]
    if distinct:
        stems += [distinct[0], "".join(distinct[:2]), "".join(distinct), distinct[0] + "college",
                  distinct[0] + "university", distinct[0] + "univ"]
        if len(acr_d) > 1:
            stems += [acr_d + "college", acr_d]
    if dist:
        stems += [acr + dist, (distinct[0] + dist) if distinct else ""]
    stems = [x for x in dict.fromkeys(stems) if x and 3 <= len(x) <= 30]
    tlds = ["ac.in", "edu.in", "org", "in", "edu", "com", "org.in", "res.in", "co.in", "net", "info"]
    return [f"{st}.{t}" for st in stems for t in tlds][:90]


def _resolves(host):
    for h in (host, "www." + host):
        try:
            socket.getaddrinfo(h, 80)
            return host
        except OSError:
            continue
    return None


def best_candidate(urls, institute, district, state, limit=6):
    """Open each candidate site and keep the one whose homepage best matches the institute."""
    best, seen = (0, None), set()
    for u in urls:
        dom = domain_of(u if str(u).startswith("http") else "https://" + str(u))
        if not dom or dom in seen or any(b in dom for b in BAD_DOMAINS):
            continue
        seen.add(dom)
        if len(seen) > limit:
            break
        base = resolve_base(u)
        if not base:
            continue
        sc = homepage_score(base, institute, district, state)
        if re.search(r"\.(ac|edu|res|gov|nic)\.in$|\.edu$", domain_of(base)):
            sc += 1
        if sc > best[0]:
            best = (sc, base)
    return best


def guess_official_site(institute, district="", state=""):
    """No search engine: try likely domains and keep the one whose homepage shows the institute."""
    cands = guess_domains(institute, district)
    if not cands:
        return None
    with ThreadPoolExecutor(16) as pool:
        alive = [h for h in pool.map(_resolves, cands) if h]
    sc, base = best_candidate(alive, institute, district, state, limit=12)
    return base if sc >= score_needed(institute) else None


SHEET_BAD_SITES = ("facebook", "linkedin", "instagram", "twitter", "x.com", "youtube", "shiksha", "collegedunia",
                   "careers360", "justdial", "google.", "wikipedia", "collegedekho", "getmyuni", "indiamart",
                   "universitykart", "collegesearch", "targetstudy", "zollege", "sulekha", "maps.")


def clean_website(v):
    """'www.abc.ac.in, http://abc.edu.in/home' -> 'www.abc.ac.in'  (first real site; no email, social or directory)."""
    for tok in re.split(r"[\s,;|]+", str(v or "").strip()):
        tok = tok.strip("\"'<>()[]")
        if not tok or "@" in tok or tok.lower() in ("nan", "none", "na", "n/a", "-", "null"):
            continue
        host = re.sub(r"^[a-z]+://", "", tok, flags=re.I).split("/")[0].split("?")[0].lower()
        host = host[4:] if host.startswith("www.") else host
        if not re.match(r"^[a-z0-9.\-]+\.[a-z]{2,}$", host) or any(b in host for b in SHEET_BAD_SITES):
            continue
        return tok
    return None


def website_from_rows(rows):
    """The college website given in the sheet (CASPA sends tbl_b2i_icp_info website_url as 'Website')."""
    for col in rows.columns:
        if str(col).strip().lower() in WEBSITE_COLS:
            for v in rows[col].astype(str):
                w = clean_website(v)
                if w:
                    return w
    return None


def sheet_emails(rows):
    """SPOC emails + the institute's own emails from the sheet (CASPA: ICP institute_email / institute_email1)."""
    out = []
    for col in ("Email", "Institute Email"):
        if col in rows.columns:
            for v in rows[col].astype(str):
                out += EMAIL_RE.findall(v)
    return out


def sheet_institute_contact(rows):
    """Institute phone / email from the sheet (CASPA ICP) - used when the website shows none."""
    parts = []
    for col in ("Institute Mobile", "Institute Email"):
        if col in rows.columns:
            for v in rows[col].astype(str):
                v = v.strip()
                if v and v.lower() not in ("nan", "none", "-", "na"):
                    parts.append(v)
                    break
    return "; ".join(dict.fromkeys(parts))


def find_official_site(institute, district, state, row_emails, website=None):
    """
    Finds the website from Institute + District + State only. Order:
      website column -> real email domain -> OpenStreetMap -> Wikipedia/Wikidata
      -> guessed domains -> DuckDuckGo -> DuckDuckGo Lite -> Mojeek -> Yahoo -> Bing
    Every candidate is opened and must show the institute's name (district/state add weight).
    Blocked sources are skipped automatically. Returns (root URL, how) or (None, reason).
    """
    ckey = f"site_found::{institute}|{_clean_place(district)}|{_clean_place(state)}"

    def done(base, how):
        cache_set(ckey, {"base": base, "how": how})
        return base, how

    tried = []
    if website:                                # CASPA ICP website_url - checked before any cached lookup
        base = resolve_base(website)
        if base:
            return done(base, "website from CASPA (ICP website_url)")
        log(f"   ! website from CASPA does not open: {website} - looking the site up instead")
        tried.append(website)
    hit = cache_get(ckey)
    if hit and hit.get("base"):
        return hit["base"], hit["how"] + " (cached)"
    need = score_needed(institute)
    d = official_domain_from_emails(row_emails, institute)
    if d:
        base = resolve_base(d)
        if base:
            return done(base, "from existing email domain")
        tried.append(d)

    # free directories - not search engines, rarely blocked
    for label, getter in (("OpenStreetMap", lambda: osm_websites(institute, district, state)),
                          ("Wikipedia/Wikidata", lambda: wikidata_websites(institute))):
        if NO_SEARCH:
            break
        sc, base = best_candidate(getter(), institute, district, state)
        if base and sc >= need:
            return done(base, f"{label}, verified on homepage")

    g = guess_official_site(institute, district, state)
    if g:
        return done(g, "guessed from institute name, verified on homepage")

    dist, st = _clean_place(district), _clean_place(state)
    queries = [f"{institute} {dist} {st} official website".strip(), f"{institute} {dist}".strip()]
    engines = [("ddg", ddg_search), ("ddglite", lambda q: web_search("ddglite", q)),
               ("mojeek", lambda q: web_search("mojeek", q)), ("yahoo", lambda q: web_search("yahoo", q)),
               ("bing", bing_search)]
    for q in queries:
        for name, fn in engines:
            if not engine_ok(name):
                continue
            urls = [u for u, _, _ in fn(q)]
            sc, base = best_candidate(urls, institute, district, state)
            if base and sc >= need:
                return done(base, f"{ENGINE_LABEL[name]} search, verified on homepage")
    if tried:
        return None, "could not open " + ", ".join(tried) + " (tried https/http, with/without www)"
    if NO_SEARCH:
        return None, "not found without search engines - paste the website in the SPOC's details"
    return None, "not found - paste the website in the SPOC's details (click the row)"


# ============================================================================= crawl (whole site)
def is_doc_url(url):
    low = url.lower()
    return low.split("?")[0].endswith(DOC_EXT) or "drive.google.com/uc?" in low


def link_score(url, label):
    s = (label + " " + url).lower()
    score = 10 * sum(1 for k in PAGE_KEYWORDS if k in s)
    if is_doc_url(url):
        score += 15 if score else 8               # every report is worth reading - named ones first
    if ADMISSION_URL_RE.search(s):
        score -= 40                               # admission pages last
    return score - urlparse(url).path.count("/")  # shallow pages before deep ones


def fix_drive(url):
    """Google Drive 'view' links -> direct download, so linked reports can be read."""
    m = re.search(r"drive\.google\.com/(?:file/d/|open\?id=)([\w\-]{15,})", url)
    if m:
        return f"https://drive.google.com/uc?export=download&id={m.group(1)}"
    return url


def want_url(url, roots):
    low = url.lower()
    if not low.startswith("http") or not in_site(url, roots):
        return False
    path = low.split("?")[0]
    if path.endswith(SKIP_EXT) or any(p in low for p in SKIP_URL_PARTS):
        return False
    return True


def load_crawl(base_url):
    cached = cache_get("site::" + domain_of(base_url))
    if cached is None:
        return None
    if isinstance(cached, list):                  # very old cache: list of pages
        cached = {"pages": cached, "queue": None, "seen": [p["url"] for p in cached]}
    cached.setdefault("roots", [domain_of(base_url)])
    cached.setdefault("sitemap", False)
    if cached.get("queue") and isinstance(cached["queue"][0], str):
        cached["queue"] = [[0, u] for u in cached["queue"]]
    return cached


def push(st, queued, url, score):
    if url not in queued and len(st["queue"]) < MAX_QUEUE:
        st["queue"].append([score, url])
        queued.add(url)


def pop_best(st):
    i = max(range(len(st["queue"])), key=lambda k: st["queue"][k][0])
    return st["queue"].pop(i)[1]


def queue_links(links, page_url, st, seen, queued):
    for href, label in links:
        h = (href or "").strip()
        if not h or h.lower().startswith(("mailto:", "tel:", "javascript:", "#")):
            continue
        try:
            u = fix_drive(norm_url(urljoin(page_url, h.split("#")[0])))
        except ValueError:
            continue
        if u in seen:
            continue
        # site pages, plus reports linked from the site even when hosted elsewhere (CDN, Drive)
        if want_url(u, st["roots"]) or (is_doc_url(u) and u.startswith("http")):
            push(st, queued, u, link_score(u, label))


def seed_sitemap(st, base_url, seen, queued):
    """Every URL in sitemap.xml (and sitemaps listed in robots.txt) goes into the queue."""
    root = f"{urlparse(base_url).scheme}://{urlparse(base_url).netloc}"
    maps, n = [root + "/sitemap.xml", root + "/sitemap_index.xml"], 0
    _, _, robots = fetch(root + "/robots.txt")
    if robots:
        maps += re.findall(r"(?im)^\s*sitemap:\s*(\S+)", robots.decode("utf8", "ignore"))
    done = set()
    while maps and len(done) < 15:
        m = maps.pop(0)
        if m in done:
            continue
        done.add(m)
        _, _, body = fetch(m)
        if not body:
            continue
        for loc in re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", body.decode("utf8", "ignore")):
            loc = loc.replace("&amp;", "&")
            if loc.lower().endswith(".xml"):
                maps.append(loc)
            else:
                u = norm_url(loc)
                if u not in seen and want_url(u, st["roots"]):
                    push(st, queued, u, link_score(u, ""))
                    n += 1
    if n:
        log(f"     sitemap: {n} URL(s) added")


def rebuild_queue(st, seen, queued):
    """Old caches kept no link queue - re-read the cached HTML pages once to recover it."""
    log("     rebuilding crawl queue from pages already read...")
    st["queue"] = []
    for pg in st["pages"]:
        if doc_kind(pg["url"], "") in EXTRACTORS:
            continue
        final, ctype, content = fetch(pg["url"])
        if content and sniff_kind(final, ctype, content) == "html":
            queue_links(html_to_text(content)[1], final, st, seen, queued)


class Renderer:
    """Opens JavaScript-only pages in headless Chromium (only if playwright is installed)."""

    def __init__(self):
        self.pw = self.browser = self.ctx = None
        self.count, self.failed = 0, False

    def html(self, url):
        if not sync_playwright or self.failed or self.count >= MAX_RENDER:
            return None
        try:
            if not self.ctx:
                self.pw = sync_playwright().start()
                self.browser = self.pw.chromium.launch(headless=True)
                self.ctx = self.browser.new_context(ignore_https_errors=True, user_agent=HEADERS["User-Agent"])
            pg = self.ctx.new_page()
            pg.goto(url, timeout=30000, wait_until="networkidle")
            out = pg.content().encode("utf8", "ignore")
            pg.close()
            self.count += 1
            return out
        except Exception:
            if not self.ctx:
                self.failed = True
            return None

    def close(self):
        try:
            if self.browser:
                self.browser.close()
            if self.pw:
                self.pw.stop()
        except Exception:
            pass


def crawl_site(base_url, max_pages=DEFAULT_MAX_PAGES):
    """
    Read the whole site - every internal page (sub-domains too) and every PDF / DOCX / XLSX
    report linked from it - up to `max_pages`. Resumes from the cache: pages already read are
    never downloaded again, and a bigger max_pages simply continues where it stopped.
    Returns [{url, text, kind}].
    """
    key = "site::" + domain_of(base_url)
    st = load_crawl(base_url)
    if st is None:
        st = {"pages": [], "queue": [], "seen": [], "roots": [domain_of(base_url)], "sitemap": False}
    seen = set(st["seen"])
    queued = {u for _, u in (st["queue"] or [])}
    if st["queue"] is None:
        rebuild_queue(st, seen, queued)
    if not st["pages"] and not st["queue"]:
        push(st, queued, norm_url(base_url), 1000)
    if not st["sitemap"]:
        seed_sitemap(st, base_url, seen, queued)
        st["sitemap"] = True
    if len(st["pages"]) >= max_pages or not st["queue"]:
        return st["pages"]
    if st["pages"]:
        log(f"     continuing crawl: {len(st['pages'])} read, {len(st['queue'])} link(s) waiting")

    batches = 0
    renderer = Renderer()
    try:
        with ThreadPoolExecutor(FETCH_WORKERS) as pool:
            while st["queue"] and len(st["pages"]) < max_pages:
                if STOP_HOOK and STOP_HOOK():
                    break
                batch = []
                while st["queue"] and len(batch) < FETCH_WORKERS:
                    u = pop_best(st)
                    queued.discard(u)
                    if u not in seen:
                        seen.add(u)
                        st["seen"].append(u)
                        batch.append(u)
                if not batch:
                    break
                for final, ctype, content in pool.map(fetch, batch):
                    if not content:
                        continue
                    if not st["pages"]:              # homepage redirected to another domain
                        d = domain_of(final)
                        if d and not in_site(final, st["roots"]):
                            st["roots"].append(d)
                    kind = sniff_kind(final, ctype, content)
                    if kind == "html":
                        if st["pages"] and not in_site(final, st["roots"]):
                            continue                 # off-site HTML (e.g. Drive warning page) - ignore
                        text, links = html_to_text(content)
                        if len(links) < 5 and len(text) < 600:      # JavaScript-built page
                            rendered = renderer.html(final)
                            if rendered:
                                text, links = html_to_text(rendered)
                        st["pages"].append({"url": final, "text": text, "kind": "page"})
                        queue_links(links, final, st, seen, queued)
                    elif kind in EXTRACTORS:
                        text = EXTRACTORS[kind](content)
                        if text.strip():
                            st["pages"].append({"url": final, "text": text, "kind": kind})
                            log(f"     report: {final[:100]}")
                batches += 1
                if batches % 2 == 0:
                    reports = sum(1 for p in st["pages"] if p.get("kind", "page") != "page")
                    log(f"     read {len(st['pages'])} ({reports} reports), {len(st['queue'])} link(s) waiting")
                    cache_set(key, st)
                time.sleep(random.uniform(*BATCH_DELAY))
    finally:
        renderer.close()

    cache_set(key, st)
    if not st["pages"]:
        log("     ! could not read any page of this site (offline, blocking bots, or wrong address)")
    reports = sum(1 for p in st["pages"] if p.get("kind", "page") != "page")
    log(f"     site done: {len(st['pages'])} page(s) incl. {reports} report(s)"
        + ("" if st["queue"] else " - whole site read"))
    return st["pages"]


def add_pages_to_cache(base_url, new_pages):
    st = load_crawl(base_url) or {"pages": [], "queue": [], "seen": [], "roots": [domain_of(base_url)],
                                  "sitemap": False}
    have = {p["url"] for p in st["pages"]}
    for p in new_pages:
        if p["url"] not in have:
            st["pages"].append(p)
            st["seen"].append(p["url"])
    cache_set("site::" + domain_of(base_url), st)


def site_internal_search(site, cleaned, known_urls):
    """Use the college website's OWN search box (WordPress ?s=, /search?q=) for the name."""
    full, _ = name_tokens(cleaned)
    if not full:
        return []
    surname = max(full, key=len)
    root = site_root(site)
    q = requests.utils.quote(cleaned)
    roots = [domain_of(site)]
    new = []
    for path in (f"/?s={q}", f"/search?q={q}", f"/search?query={q}", f"/search/node?keys={q}"):
        final, ctype, content = fetch(root + path, tries=1, timeout=15)
        if not content or sniff_kind(final, ctype, content) != "html":
            continue
        text, links = html_to_text(content)
        if find_name_positions(text, cleaned):
            new.append({"url": final, "text": text, "kind": "page"})
        for href, label in links:
            if surname not in (label or "").lower() or len(new) >= 4:
                continue
            try:
                u = fix_drive(norm_url(urljoin(final, href)))
            except ValueError:
                continue
            if u in known_urls or not (in_site(u, roots) or is_doc_url(u)):
                continue
            f2, c2, b2 = fetch(u, tries=1)
            if not b2:
                continue
            k2 = sniff_kind(f2, c2, b2)
            t2 = html_to_text(b2)[0] if k2 == "html" else EXTRACTORS.get(k2, lambda c: "")(b2)
            if t2.strip():
                new.append({"url": f2, "text": t2, "kind": "page" if k2 == "html" else k2})
                known_urls.add(u)
        if new:
            log(f"     website search box: {len(new)} page(s) for {cleaned}")
            break
    if new:
        add_pages_to_cache(site, new)
    return new


def site_name_search(site, cleaned, known_urls):
    """Ask the search engine for the name on the college's own domain; read what comes back."""
    if not engine_ok("ddg"):
        return []
    dom = domain_of(site)
    new = []
    for url, _, _ in ddg_search(f"site:{dom} \"{cleaned}\"", max_results=6):
        if not in_site(url, [dom]) or norm_url(url) in known_urls or len(new) >= 4:
            continue
        final, ctype, content = fetch(url)
        if not content:
            continue
        kind = sniff_kind(final, ctype, content)
        text = html_to_text(content)[0] if kind == "html" else EXTRACTORS.get(kind, lambda c: "")(content)
        if text.strip():
            new.append({"url": final, "text": text, "kind": kind if kind != "html" else "page"})
            log(f"     read via site search: {final[:90]}")
    if new:
        add_pages_to_cache(site, new)
    return new


def institute_contact(pages):
    """General phone / email of the institute (contact page or homepage) - a fallback for calling."""
    def prio(p):
        u = p["url"].lower()
        return 0 if "contact" in u else 1 if re.search(r"reach|address", u) else 2
    cand = sorted([p for p in pages if re.search(r"contact|reach|address|office", p["url"].lower())
                   and not ADMISSION_URL_RE.search(p["url"])], key=prio) + pages[:1]
    for p in cand:
        mob, land, em = grab_contacts(p["text"][:20000])
        parts = list(dict.fromkeys(land[:2] + mob[:1] + em[:2]))
        if parts:
            return "; ".join(parts)
    return ""


# ============================================================================= per SPOC
def search_in_pages(pages, cleaned, designation=""):
    """Best place the NAME appears - prefers hits where the designation also matches."""
    best = None
    for pg in pages:
        if ADMISSION_URL_RE.search(pg["url"]):
            continue
        lines = None
        for pos, score in find_name_positions(pg["text"], cleaned):
            info = extract_near(pg["text"], pos)
            ls = pg["text"].rfind("\n", 0, pos) + 1
            line = pg["text"][ls:pg["text"].find("\n", pos) if pg["text"].find("\n", pos) >= 0 else len(pg["text"])]
            if people_count(line) > 1 or len(split_people(line)) > 3:
                if lines is None:
                    lines = pg["text"].split("\n")
                ci = column_contacts(lines, pg["text"].count("\n", 0, ls), cleaned)
                if ci is not None:
                    info = ci
            filled = sum(1 for k in ("mobile", "email", "landline") if info[k])
            dm = 1 if designation_match(designation, info["designation"]) else 0
            rank = (score, min(filled, 1), dm, filled)
            if best is None or rank > best[0]:
                best = (rank, info, pg["url"])
    return best


def snippet_fallback(cleaned, institute):
    if not engine_ok("ddg"):
        return None
    q = f"\"{cleaned}\" {institute} phone email"
    for url, title, snip in ddg_search(q, max_results=8):
        text = deobfuscate(f"{title}\n{snip}")
        hits = find_name_positions(text, cleaned)
        if not hits:
            continue
        pos, score = max(hits, key=lambda h: h[1])
        if score < 2:
            continue
        info = extract_near(text, pos, window=250)
        if info["mobile"] or info["email"]:
            return (score, 1, 0, 1), info, url
    return None


def confidence_label(score, has_c, desig_ok):
    if score >= 3 and has_c and desig_ok:
        return "High"
    if score >= 2 and has_c:
        return "Medium"
    return "Low"


RESULT_KEYS = ["Clean Name", "Name Quality", "Found Name", "Matched By", "Found Mobile",
               "Found Landline", "Found Email", "Found Designation", "Verification Status",
               "Confidence", "Source URL"]
NO_INSTITUTE = "Skipped - institute name missing"


def blank_institute(v):
    return str(v if v is not None else "").strip().lower() in ("", "nan", "none", "-", "—")


def find_contact_for_row(row, pages, inst, no_snippets=False, site=None):
    """
    1) by NAME  -> Verified / Designation mismatch (website search box + site: search if needed)
    2) by DESIGNATION when the name isn't on the site (or the name is junk) - ONE holder only
    3) search-engine snippets for the name
    Every result is ONE person with ONE mobile, ONE landline and ONE email.
    """
    cleaned = clean_name(row.get("SPOC Name"))
    quality = name_quality(row.get("SPOC Name"), cleaned)
    given_desig = str(row.get("Designation") or "")
    res = {k: "" for k in RESULT_KEYS}
    res.update({"Clean Name": cleaned, "Name Quality": quality})

    def fill(info, src, status, conf, found_name, how):
        # ONE value each: the first number in the person's own entry, the email that matches them
        email = best_email((info["email_all"] or "").split(", "), found_name, given_desig)
        res.update({
            "Found Name": found_name or "", "Matched By": how,
            "Found Mobile": info["mobile"] or "", "Found Landline": info["landline"] or "",
            "Found Email": email or "", "Found Designation": info["designation"] or "",
            "Verification Status": status, "Confidence": conf, "Source URL": src,
        })
        return res

    def name_result(best, how):
        rank, info, src = best
        desig_ok = designation_match(given_desig, info["designation"])
        if desig_ok is False:
            status = "Designation mismatch"
        elif desig_ok is None:
            status = "Contact found, designation not confirmed"
        else:
            status = "Verified"
        return fill(info, src, status, confidence_label(rank[0], True, desig_ok), cleaned, how)

    # 1) NAME on the site
    best = None
    if quality == "OK" and pages:
        best = search_in_pages(pages, cleaned, given_desig)
        if best and has_contact(best[1]):
            return name_result(best, "Name")
        if site:                                   # name not with a contact in what was crawled
            known = {norm_url(p["url"]) for p in pages}
            extra = site_internal_search(site, cleaned, known)          # the website's own search box
            if not extra:
                extra = site_name_search(site, cleaned, known)          # search engine (skipped if blocked)
            if extra:
                pages.extend(extra)
                b2 = search_in_pages(extra, cleaned, given_desig)
                if b2 and has_contact(b2[1]):
                    return name_result(b2, "Name (site search)")
                best = best or b2

    # 2) DESIGNATION on the site - the one holder of the post and that person's own contacts
    d = search_by_designation(pages, given_desig) if pages else None
    if d and has_contact(d[1]):
        rank, info, src, holder = d
        unique = (role_spec(given_desig) or {}).get("role") in UNIQUE_ROLES
        if quality == "OK" and names_similar(cleaned, holder):
            return fill(info, src, "Verified", "High" if unique else "Medium", holder,
                        "Designation (same person, name spelt differently)")
        if quality != "OK":
            return fill(info, src, "Found by designation (name invalid)",
                        "Medium" if unique else "Low", holder, "Designation")
        return fill(info, src, "Name mismatch - designation holder found",
                    "Medium" if unique and rank[0] >= 10 else "Low", holder, "Designation")

    # 3) search-engine snippets for the name
    if quality == "OK" and not no_snippets:
        fb = snippet_fallback(cleaned, inst)
        if fb and fb[1]["mobile"] not in SITE_EXCLUDE:
            return name_result(fb, "Search snippet")

    if best:                                       # name is on the site, no number with it
        res.update({"Verification Status": "Name found, no contact nearby", "Confidence": "Low",
                    "Matched By": "Name", "Found Name": cleaned, "Source URL": best[2],
                    "Found Designation": best[1]["designation"] or ""})
        return res
    if quality != "OK" and not role_spec(given_desig):
        res["Verification Status"] = "Skipped - invalid SPOC name"
        return res
    res.update({"Verification Status": "Not found on official site", "Confidence": "Low"})
    if d:
        res["Found Name"] = d[3]
    return res


# ============================================================================= CLI processing
CLI_STOP = {"stop": False}


def save_output(df, path):
    tmp = path + ".tmp.xlsx"
    try:
        df.to_excel(tmp, index=False)
        os.replace(tmp, path)                  # never leave a half-written file for the dashboard
    except Exception as e:
        log(f"   ! could not save {path}: {e}")


# ---------------------------------------------------------------- runs, checkpoints, fresh results
# NEW RUN  = new RUN_ID, every result column blank, every selected SPOC searched again
# RESUME   = same RUN_ID, continue with the SPOCs its checkpoint has not finished yet
# RE-CHECK = fresh run that also ignores cached search-engine answers
# RE-CRAWL = fresh run that also forgets the saved website + crawl of each institute (downloads again)
# Only website data is ever reused between runs (spoc_cache/). SPOC results never are.
RUNS_DIR = os.path.join(WORK, "runs")
RESULT_COLS = ["Clean Name", "Name Quality", "Official Site", "Site Found By", "Found Name", "Matched By",
               "Found Mobile", "Found Landline", "Found Email", "Found Designation",
               "Verification Status", "Confidence", "Source URL", "Institute Contact",
               "Final Mobile", "Final Email", "Checked At", "Run ID"]
SKIP_SEARCH_CACHE = False         # Re-check / Re-crawl: ask the search engines again, ignore their cached answers


def new_run_id():
    rid = "RUN_" + time.strftime("%Y%m%d_%H%M%S")
    n, out = 1, rid
    while os.path.exists(os.path.join(RUNS_DIR, out)):
        n += 1
        out = f"{rid}_{n}"
    os.makedirs(os.path.join(RUNS_DIR, out), exist_ok=True)
    return out


def sid_of(v):
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    return str(v).strip()


def reset_results(df, mask=None):
    """Blank every result column (for the rows in mask, default all) - nothing from an older run survives."""
    for c in RESULT_COLS:
        if c not in df.columns:
            df[c] = ""
        df[c] = df[c].astype(object)
    if mask is None:
        mask = pd.Series(True, index=df.index)
    for c in RESULT_COLS:
        df.loc[mask, c] = ""
    return df


def ckpt_path(run_id):
    return os.path.join(RUNS_DIR, run_id, "checkpoint.json")


def side_ckpt_path(output):
    return os.path.splitext(output)[0] + ".checkpoint.json"


def save_ckpt(ck):
    ck["updated"] = time.strftime("%Y-%m-%d %H:%M:%S")
    for p in {ckpt_path(ck["run_id"]), side_ckpt_path(ck["output"])}:
        try:
            os.makedirs(os.path.dirname(p) or ".", exist_ok=True)
            tmp = p + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(ck, f, ensure_ascii=False, indent=1)
            os.replace(tmp, p)
        except Exception as e:
            log(f"   ! could not save checkpoint {p}: {e}")


def load_ckpt(ref):
    """--resume accepts a RUN_ID, a checkpoint .json, or the run's output .xlsx."""
    cands = [ref, ckpt_path(ref), side_ckpt_path(ref)] if ref else []
    for p in cands:
        if p and p.endswith(".json") and os.path.exists(p):
            with open(p, encoding="utf-8") as f:
                return json.load(f)
    raise SystemExit(f"! No checkpoint found for '{ref}' (give a RUN_ID, its checkpoint.json or its output .xlsx)")


def forget_site(site, inst, district, state):
    """Re-crawl: throw away the saved crawl and the saved website lookup of this institute."""
    for key in ([("site::" + domain_of(site))] if site else []) + \
               [f"site_found::{inst}|{_clean_place(district)}|{_clean_place(state)}"]:
        pth = cache_path(key)
        if os.path.exists(pth):
            os.remove(pth)


def process(df, args, ck):
    """
    Search the SPOCs of checkpoint `ck` that are not done yet. Every result is computed now -
    nothing is copied from an earlier run. Website pages may come from the crawl cache.
    """
    done = set(ck["done"])
    todo_ids = [i for i in ck["ids"] if i not in done]
    df["Institute"] = df["Institute"].fillna("").astype(str).str.strip()
    sid = df["SPOC ID"].apply(sid_of)
    order = {v: n for n, v in enumerate(todo_ids)}
    todo = df[sid.isin(order)].copy()
    todo["_ord"] = sid[todo.index].map(order)
    todo = todo.sort_values("_ord")
    big = len(df) > 2000
    since_save = [0]

    def mark_done(idx):
        ck["done"].append(sid_of(df.at[idx, "SPOC ID"]))
        df.at[idx, "Run ID"] = ck["run_id"]
        since_save[0] += 1
        if not big or since_save[0] >= 20:     # output + checkpoint always written together
            save_output(df, ck["output"])
            save_ckpt(ck)
            since_save[0] = 0

    blank = todo["Institute"].apply(blank_institute)
    for idx in todo.index[blank]:
        df.at[idx, "Verification Status"] = NO_INSTITUTE
        mark_done(idx)
    if blank.any():
        log(f"! {int(blank.sum())} SPOC(s) have no Institute name - skipped (fill the institute name and run again)")
    todo = todo[~blank]

    total_all = len(ck["ids"])
    insts = list(dict.fromkeys(todo["Institute"].tolist()))
    recrawled = set(ck.setdefault("recrawled", []))
    for n, inst in enumerate(insts, 1):
        if args.limit_institutes and n > args.limit_institutes:
            break
        if CLI_STOP["stop"]:
            break
        grp = todo[todo["Institute"] == inst]
        first = grp.iloc[0]
        log(f"\n[{n}/{len(insts)}] {inst}  ({len(grp)} SPOCs)")
        recrawl = ck["options"].get("recrawl") and inst not in recrawled
        if recrawl:
            forget_site(None, inst, first.get("District"), first.get("State"))
        site, how = find_official_site(inst, first.get("District"), first.get("State"), sheet_emails(grp),
                                       website_from_rows(grp))
        if site and recrawl:
            forget_site(site, inst, first.get("District"), first.get("State"))
            log("   re-crawl: saved pages of this site deleted - reading it again")
        if recrawl:
            recrawled.add(inst)
            ck["recrawled"] = sorted(recrawled)
            save_ckpt(ck)
        log(f"   site: {site or 'NOT FOUND'}  [{how}]")
        pages = list(crawl_site(site, ck["options"]["pages"])) if site else []
        use_site(pages)
        contact = institute_contact(pages) or sheet_institute_contact(grp)
        for idx, row in grp.iterrows():
            if CLI_STOP["stop"]:
                break
            res = find_contact_for_row(row, pages, inst, ck["options"]["no_snippets"], site=site)
            res["Official Site"], res["Site Found By"], res["Institute Contact"] = site or "", how, contact
            res["Checked At"] = time.strftime("%Y-%m-%d %H:%M")
            for k, v in res.items():
                df.at[idx, k] = v
            mark_done(idx)
            extra = f"  (on site: {res['Found Name']})" if res["Found Name"] and res["Found Name"] != res["Clean Name"] else ""
            log(f"   [{len(ck['done'])}/{total_all}] {res['Clean Name'] or row['SPOC Name']}: {res['Found Mobile'] or '-'} | "
                f"{res['Found Landline'] or '-'} | {res['Found Email'] or '-'} | {res['Verification Status']}{extra}")
    save_output(df, ck["output"])
    remaining = len([i for i in ck["ids"] if i not in set(ck["done"])])
    ck["status"] = "finished" if not remaining else "stopped"
    save_ckpt(ck)
    if remaining:
        log(f"\nSTOPPED: {ck['run_id']} - {len(ck['done'])} of {total_all} SPOCs done, {remaining} left. "
            f"Resume with:  --resume {ck['run_id']}")
    return df


STATUS_FILLS = {
    "Verified": "C6EFCE", "Designation mismatch": "FFEB9C",
    "Contact found, designation not confirmed": "DDEBF7",
    "Name mismatch - designation holder found": "E4D7F5",
    "Found by designation (name invalid)": "D6E6EE",
    "Name found, no contact nearby": "FCE4D6", "Not found on official site": "F8CBAD",
    "Skipped - invalid SPOC name": "D9D9D9", NO_INSTITUTE: "D9D9D9",
}


def style_output(path):
    from openpyxl import load_workbook
    from openpyxl.styles import Font, PatternFill, Alignment
    wb = load_workbook(path)
    ws = wb.active
    header = [c.value for c in ws[1]]
    status_col = header.index("Verification Status") + 1
    for cell in ws[1]:
        cell.font = Font(name="Arial", bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="1F4E78")
        cell.alignment = Alignment(wrap_text=True, vertical="center")
    for row in ws.iter_rows(min_row=2):
        for cell in row:
            cell.font = Font(name="Arial", size=10)
        st = row[status_col - 1].value
        if st in STATUS_FILLS:
            row[status_col - 1].fill = PatternFill("solid", fgColor=STATUS_FILLS[st])
    for col in ws.columns:
        width = max(len(str(c.value or "")) for c in col[:200])
        ws.column_dimensions[col[0].column_letter].width = min(max(10, width + 2), 45)
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions
    wb.save(path)


# ============================================================================= dashboard (FastAPI)
os.makedirs(WORK, exist_ok=True)
SESSION_FILE = os.path.join(WORK, "session.pkl")      # the loaded sheet + the current run's checkpoint only
SHOW_INPUT = ["SPOC ID", "Institute", "State", "District", "SPOC Name", "Designation", "Email",
              "SPOC Status", "Call Status", "Last Activity By"]

app = FastAPI(title="SPOC Contact Finder")
lock = threading.RLock()
state = {"df": None, "filename": None, "site_overrides": {}, "run": None}
job = {"running": False, "stop": False, "done": 0, "total": 0, "current": "",
       "started": None, "log": deque(maxlen=600), "seq": 0}

FOUND_STATUSES = {"Verified", "Designation mismatch", "Contact found, designation not confirmed",
                  "Name mismatch - designation holder found", "Found by designation (name invalid)"}


def save_session():
    with lock:
        with open(SESSION_FILE, "wb") as f:
            pickle.dump({"df": state["df"], "filename": state["filename"],
                         "site_overrides": state["site_overrides"], "run": state["run"]}, f)


def load_session():
    """Restart of the dashboard: the SAME sheet and the SAME run come back (so a stopped run can be resumed).
    This is never used to fill results into a new upload or a new run."""
    if os.path.exists(SESSION_FILE):
        try:
            with open(SESSION_FILE, "rb") as f:
                state.update(pickle.load(f))
            state.setdefault("run", None)
            if state["df"] is not None:
                for c in RESULT_COLS:
                    if c not in state["df"].columns:
                        state["df"][c] = ""
            if state["run"] and state["run"].get("status") == "running":
                state["run"]["status"] = "stopped"      # the dashboard was closed mid-run
        except Exception:
            pass


def ui_log(msg):
    for line in str(msg).splitlines():
        if line.strip():
            job["seq"] += 1
            job["log"].append({"n": job["seq"], "t": time.strftime("%H:%M:%S"), "m": line.strip()})


def clean_val(v):
    if isinstance(v, float) and v.is_integer():
        return int(v)
    if hasattr(v, "isoformat"):
        return v.isoformat()[:10]
    return v


def prepare(df):
    """A freshly uploaded sheet: input columns kept, EVERY result column blank (even if it is an old output)."""
    df = df.fillna("")
    reset_results(df)
    df["Clean Name"] = df["SPOC Name"].apply(clean_name)
    df["Name Quality"] = [name_quality(a, b) for a, b in zip(df["SPOC Name"], df["Clean Name"])]
    return df


def run_info():
    ck = state["run"]
    if not ck:
        return None
    left = len([i for i in ck["ids"] if i not in set(ck["done"])])
    return {"run_id": ck["run_id"], "status": ck["status"], "total": len(ck["ids"]), "done": len(ck["done"]),
            "remaining": left, "output": os.path.basename(ck["output"]),
            "resumable": bool(left) and ck["status"] != "running"}


def write_run_output(ck, styled=False):
    """This run's own file: only the rows of this run, never older runs' rows."""
    df = state["df"]
    with lock:
        rows = df[df["SPOC ID"].apply(sid_of).isin(set(ck["ids"]))]
        save_output(rows, ck["output"])
    if styled:
        try:
            style_output(ck["output"])
        except Exception:
            pass


@app.get("/", response_class=HTMLResponse)
def index():
    return INDEX_HTML


@app.post("/api/upload")
async def upload(file: UploadFile = File(...)):
    if job["running"]:
        raise HTTPException(409, "A run is in progress - stop it first")
    raw = await file.read()
    try:
        df = pd.read_excel(io.BytesIO(raw)) if file.filename.lower().endswith(("xlsx", "xls")) \
            else pd.read_csv(io.BytesIO(raw))
    except Exception as e:
        raise HTTPException(400, f"Could not read file: {e}")
    missing = [c for c in ("SPOC ID", "Institute", "SPOC Name", "Designation") if c not in df.columns]
    if missing:
        raise HTTPException(400, f"Missing columns: {', '.join(missing)}")
    if "Email" not in df.columns:
        df["Email"] = ""
    with lock:
        df = prepare(df)                       # no restore of earlier results - every result column is blank
        state["df"] = df
        state["filename"] = file.filename
        old = state["run"]
        state["run"] = None                    # a stopped run of the previous sheet can no longer be resumed
        fake = detect_placeholder_domains(state["df"])
    save_session()
    if fake:
        ui_log("Ignoring placeholder email domains: " + ", ".join(sorted(fake)))
    ui_log(f"Loaded {file.filename}: {len(df)} rows, {df['Institute'].nunique()} institutes - "
           f"result columns are blank, no earlier SPOC results restored")
    if old and old.get("status") != "finished":
        ui_log(f"Run {old['run_id']} belonged to the previous sheet - it can no longer be resumed here "
               f"(command line: --resume {old['run_id']})")
    return meta()


@app.get("/api/meta")
def meta():
    df = state["df"]
    if df is None:
        return {"loaded": False}

    def opts(col):
        return sorted([x for x in df[col].astype(str).unique() if x]) if col in df.columns else []

    return {"loaded": True, "filename": state["filename"], "rows": len(df),
            "institutes": int(df["Institute"].nunique()),
            "states": opts("State"), "spoc_status": opts("SPOC Status"),
            "call_status": opts("Call Status"), "employees": opts("Last Activity By"), "run": run_info()}


@app.get("/api/rows")
def rows():
    df = state["df"]
    if df is None:
        return []
    cols = [c for c in SHOW_INPUT + RESULT_COLS if c in df.columns]
    with lock:
        return [{c: clean_val(r[c]) for c in cols} for _, r in df[cols].iterrows()]


class RunReq(BaseModel):
    spoc_ids: list
    no_snippets: bool = False
    recrawl: bool = False
    recheck: bool = False
    crawl_pages: int = DEFAULT_MAX_PAGES


def run_job(resume):
    """resume=False: the NEW run already set up in state['run'];  resume=True: continue state['run']."""
    global NO_SEARCH, SKIP_SEARCH_CACHE
    df = state["df"]
    ck = state["run"]
    opts = ck["options"]
    NO_SEARCH = opts["no_snippets"]
    SKIP_SEARCH_CACHE = bool(opts.get("recheck") or opts.get("recrawl"))
    try:
        done = set(ck["done"])
        remaining = [i for i in ck["ids"] if i not in done]
        job["total"], job["done"] = len(ck["ids"]), len(done)
        if resume:
            ui_log(f"RESUMING RUN: {ck['run_id']}")
            ui_log(f"Continuing from SPOC {len(done) + 1} of {len(ck['ids'])} - {len(remaining)} left")
            with lock:                         # the SPOC that was interrupted starts clean
                reset_results(df, df["SPOC ID"].apply(sid_of).isin(set(remaining)))
                df["Clean Name"] = df["SPOC Name"].apply(clean_name)
                df["Name Quality"] = [name_quality(a, b) for a, b in zip(df["SPOC Name"], df["Clean Name"])]
        else:
            ui_log(f"NEW RUN: {ck['run_id']}")
            ui_log("Fresh SPOC search started")
            ui_log("Previous SPOC results are NOT being reused")
            ui_log("Website cache may be reused" + (" - except: Re-crawl is on, every site is read again"
                                                    if opts.get("recrawl") else ""))
            if opts.get("recheck"):
                ui_log("Re-check is on: search engines are asked again (their cached answers are ignored)")
        ui_log(f"{len(remaining)} SPOC(s) to search, up to {opts['pages']} pages per site  ->  {os.path.basename(ck['output'])}")
        ck["status"] = "running"
        save_session()
        write_run_output(ck)

        with lock:
            sid = df["SPOC ID"].apply(sid_of)
            order = {v: n for n, v in enumerate(remaining)}
            sel = df[sid.isin(order)].copy()
            sel["_ord"] = sid[sel.index].map(order)
            sel = sel.sort_values("_ord")
        blank = sel["Institute"].apply(blank_institute)
        for idx in sel.index[blank]:
            with lock:
                df.at[idx, "Verification Status"] = NO_INSTITUTE
                df.at[idx, "Run ID"] = ck["run_id"]
            ck["done"].append(sid_of(df.at[idx, "SPOC ID"]))
            job["done"] += 1
        if blank.any():
            ui_log(f"! {int(blank.sum())} SPOC(s) have no Institute name - skipped")
        sel = sel[~blank]
        recrawled = set(ck.setdefault("recrawled", []))
        for inst in dict.fromkeys(sel["Institute"].tolist()):
            if job["stop"]:
                break
            grp = sel[sel["Institute"] == inst]
            job["current"] = inst
            first = grp.iloc[0]
            ui_log(f"[{inst}]  {len(grp)} SPOC(s)")
            recrawl = opts.get("recrawl") and inst not in recrawled
            site = state["site_overrides"].get(inst)  # a website the user typed in - not a SPOC result
            how = "manual override"
            if recrawl:
                forget_site(None, inst, first.get("District"), first.get("State"))
            if not site:                           # looked up again (website lookup cache allowed)
                rows_i = df[df["Institute"] == inst]
                site, how = find_official_site(inst, first.get("District"), first.get("State"),
                                               sheet_emails(rows_i), website_from_rows(rows_i))
            if site and recrawl:
                forget_site(site, inst, first.get("District"), first.get("State"))
                ui_log("   re-crawl: saved pages of this site deleted - reading it again")
            if recrawl:
                recrawled.add(inst)
                ck["recrawled"] = sorted(recrawled)
            if site and not load_crawl(site):          # make sure the address really opens
                base = resolve_base(site)
                if base:
                    site = base
                else:
                    how += " - could not open it (tried https/http, with/without www)"
            ui_log(f"   site: {site or 'NOT FOUND'}  [{how}]")
            try:
                pages = list(crawl_site(site, opts["pages"])) if site else []
            except Exception as e:
                ui_log(f"   ! crawl error ({e}) - using pages read so far")
                st = load_crawl(site) if site else None
                pages = list(st["pages"]) if st else []
            use_site(pages)
            contact = institute_contact(pages) or sheet_institute_contact(grp)
            for idx, row in grp.iterrows():
                if job["stop"]:
                    break
                try:
                    res = find_contact_for_row(row, pages, inst, opts["no_snippets"], site=site)
                except Exception as e:
                    ui_log(f"   ! error on {row['SPOC Name']} ({e}) - left undone, Resume will try it again")
                    continue
                res["Official Site"] = site or ""
                res["Site Found By"] = how
                res["Institute Contact"] = contact
                res["Checked At"] = time.strftime("%Y-%m-%d %H:%M")
                res["Run ID"] = ck["run_id"]
                with lock:                         # this run's result, always - never compared with older ones
                    for k, v in res.items():
                        df.at[idx, k] = v
                ck["done"].append(sid_of(row["SPOC ID"]))
                job["done"] += 1
                who = res["Clean Name"] or row["SPOC Name"]
                extra = f"  (on site: {res['Found Name']})" if res["Found Name"] and res["Found Name"] != who else ""
                ui_log(f"   [{len(ck['done'])}/{len(ck['ids'])}] {who}: {res['Found Mobile'] or '-'} | "
                       f"{res['Found Landline'] or '-'} | {res['Found Email'] or '-'} | {res['Verification Status']}{extra}")
                save_session()                     # checkpoint after every SPOC
                if len(ck["ids"]) <= 2000 or len(ck["done"]) % 20 == 0:
                    write_run_output(ck)
        left = len([i for i in ck["ids"] if i not in set(ck["done"])])
        ck["status"] = "finished" if not left else "stopped"
        write_run_output(ck, styled=True)
        if left:
            ui_log(f"STOPPED: {ck['run_id']} - {len(ck['done'])} of {len(ck['ids'])} done, {left} left. "
                   f"Press Resume to continue this run.")
        else:
            ui_log(f"Run {ck['run_id']} finished -> {os.path.basename(ck['output'])}")
    except Exception as e:
        ck["status"] = "stopped"
        ui_log(f"ERROR: {e} - the run is saved, press Resume to continue")
    finally:
        job["running"] = False
        job["current"] = ""
        save_session()


@app.post("/api/run")
def run(req: RunReq):
    """Always a NEW run: new RUN_ID, the selected rows' results blanked, every selected SPOC searched again."""
    if state["df"] is None:
        raise HTTPException(400, "Upload a file first")
    if job["running"]:
        raise HTTPException(409, "Already running")
    df = state["df"]
    with lock:
        have = set(df["SPOC ID"].apply(sid_of))
        ids = list(dict.fromkeys(sid_of(i) for i in req.spoc_ids if sid_of(i) in have))
        if not ids:
            raise HTTPException(400, "No rows selected")
        run_id = new_run_id()
        reset_results(df, df["SPOC ID"].apply(sid_of).isin(set(ids)))
        df["Clean Name"] = df["SPOC Name"].apply(clean_name)
        df["Name Quality"] = [name_quality(a, b) for a, b in zip(df["SPOC Name"], df["Clean Name"])]
        state["run"] = {"run_id": run_id, "created": time.strftime("%Y-%m-%d %H:%M:%S"), "status": "running",
                        "input": state["filename"], "output": os.path.join(WORK, f"spoc_contacts_{run_id}.xlsx"),
                        "ids": ids, "done": [], "recrawled": [],
                        "options": {"pages": max(10, min(int(req.crawl_pages), 5000)), "no_snippets": req.no_snippets,
                                    "recheck": req.recheck, "recrawl": req.recrawl}}
    save_session()
    job.update(running=True, stop=False, done=0, total=len(ids), started=time.time())
    threading.Thread(target=run_job, args=(False,), daemon=True).start()
    return {"ok": True, "run": run_info()}


@app.post("/api/resume")
def resume():
    """Continue the SAME interrupted run (same RUN_ID) with the SPOCs it has not finished."""
    if job["running"]:
        raise HTTPException(409, "Already running")
    info = run_info()
    if not info or not info["resumable"]:
        raise HTTPException(400, "There is no stopped run to resume")
    job.update(running=True, stop=False, started=time.time())
    threading.Thread(target=run_job, args=(True,), daemon=True).start()
    return {"ok": True, "run": info}


def sites_job(ids, recheck):
    """Find the website of each selected institute from Institute + District + State only."""
    df = state["df"]
    try:
        with lock:
            sel = df[df["SPOC ID"].astype(str).isin([str(i) for i in ids])]
            insts = [i for i in dict.fromkeys(sel["Institute"].tolist()) if not blank_institute(i)]
        if not recheck:
            insts = [i for i in insts if i not in state["site_overrides"]
                     and not any(df.loc[df["Institute"] == i, "Official Site"].astype(str) != "")]
        job["total"] = len(insts)
        ui_log(f"Finding websites for {len(insts)} institute(s) from Institute + District + State")
        found = 0
        for inst in insts:
            if job["stop"]:
                break
            job["current"] = inst
            rows_i = df[df["Institute"] == inst]
            first = rows_i.iloc[0]
            site, how = find_official_site(inst, first.get("District"), first.get("State"),
                                           sheet_emails(rows_i), website_from_rows(rows_i))
            with lock:
                m = df["Institute"] == inst
                df.loc[m, "Official Site"] = site or ""
                df.loc[m, "Site Found By"] = how
            found += bool(site)
            job["done"] += 1
            ui_log(f"[{inst}]  {site or 'NOT FOUND'}  [{how}]")
            save_session()
        ui_log(f"Websites found for {found} of {len(insts)} institute(s). Check them in the table, fix any "
               f"wrong one in the row details, then run Find contacts.")
    except Exception as e:
        ui_log(f"ERROR: {e}")
    finally:
        job["running"] = False
        job["current"] = ""
        save_session()


class SitesReq(BaseModel):
    spoc_ids: list
    recheck: bool = False
    no_search: bool = False


@app.post("/api/find_sites")
def find_sites(req: SitesReq):
    global NO_SEARCH
    if state["df"] is None:
        raise HTTPException(400, "Upload a file first")
    if job["running"]:
        raise HTTPException(409, "Already running")
    NO_SEARCH = req.no_search
    job.update(running=True, stop=False, done=0, total=0, started=time.time())
    threading.Thread(target=sites_job, args=(req.spoc_ids, req.recheck), daemon=True).start()
    return {"ok": True}


@app.post("/api/stop")
def stop():
    job["stop"] = True
    ui_log("Stopping after the current SPOC - the run is saved and can be resumed...")
    return {"ok": True}


@app.get("/api/job")
def job_status(since: int = 0):
    return {"running": job["running"], "done": job["done"], "total": job["total"],
            "current": job["current"], "run": run_info(), "log": [l for l in job["log"] if l["n"] > since]}


class EditReq(BaseModel):
    spoc_id: str
    field: str
    value: str


@app.post("/api/edit")
def edit(req: EditReq):
    if req.field not in ("Final Mobile", "Final Email"):
        raise HTTPException(400, "Only Final Mobile / Final Email are editable")
    df = state["df"]
    with lock:
        m = df["SPOC ID"].astype(str) == req.spoc_id
        if not m.any():
            raise HTTPException(404, "SPOC not found")
        df.loc[m, req.field] = req.value.strip()
    save_session()
    return {"ok": True}


class SiteReq(BaseModel):
    institute: str
    url: str


@app.post("/api/site")
def set_site(req: SiteReq):
    url = req.url.strip()
    if url and not url.startswith("http"):
        url = "https://" + url
    with lock:
        if url:
            state["site_overrides"][req.institute] = url.rstrip("/")
        else:
            state["site_overrides"].pop(req.institute, None)
        m = state["df"]["Institute"] == req.institute
        state["df"].loc[m, "Official Site"] = url
        state["df"].loc[m, "Site Found By"] = "entered manually" if url else ""
    save_session()
    return {"ok": True, "url": url}


@app.get("/api/export.xlsx")
def export_xlsx():
    """The current run's own file (spoc_contacts_<RUN_ID>.xlsx) - older runs' files are never overwritten."""
    df = state["df"]
    if df is None:
        raise HTTPException(400, "Nothing loaded")
    ck = state["run"]
    if not ck:
        raise HTTPException(400, "No run yet - press Find contacts first")
    write_run_output(ck, styled=True)
    return FileResponse(ck["output"], filename=os.path.basename(ck["output"]))


@app.get("/api/export_crm.csv")
def export_crm():
    """Rows of the CURRENT run with a usable mobile/landline/email - ready to paste back into the CRM."""
    df = state["df"]
    ck = state["run"]
    if df is None or not ck:
        raise HTTPException(400, "No run yet")
    with lock:
        out = df[(df["Run ID"] == ck["run_id"])].copy()
    first = lambda s: s.astype(str).str.split(",").str[0].str.strip()
    out["Mobile"] = out["Final Mobile"].where(out["Final Mobile"] != "", first(out["Found Mobile"]))
    out["Landline"] = first(out["Found Landline"])
    out["New Email"] = out["Final Email"].where(out["Final Email"] != "", first(out["Found Email"]))
    out = out[(out["Mobile"] != "") | (out["New Email"] != "") | (out["Landline"] != "")]
    out = out[["Run ID", "SPOC ID", "Institute", "SPOC Name", "Designation", "Found Name", "Mobile", "Landline",
               "New Email", "Verification Status", "Matched By", "Confidence", "Source URL"]]
    buf = io.StringIO()
    out.to_csv(buf, index=False)
    return StreamingResponse(iter([buf.getvalue()]), media_type="text/csv",
                             headers={"Content-Disposition": f"attachment; filename=crm_contact_updates_{ck['run_id']}.csv"})


@app.post("/api/reset")
def reset():
    if job["running"]:
        raise HTTPException(409, "Stop the run first")
    state.update(df=None, filename=None, site_overrides={}, run=None)
    if os.path.exists(SESSION_FILE):
        os.remove(SESSION_FILE)
    return {"ok": True}


# ============================================================================= dashboard page
INDEX_HTML = r'''<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>SPOC Contact Finder</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Public+Sans:wght@400;500;600;700&display=swap" rel="stylesheet">
<style>
:root{
  --ink:#16233B; --ink-2:#4A5872; --ink-3:#7C889E;
  --paper:#F3F5F9; --surface:#FFFFFF; --line:#DCE2EB; --line-2:#EDF0F5;
  --act:#0F6E6E; --act-2:#0B5555; --act-bg:#E3F1F0;
  --s-ok:#1E8E5A; --s-mis:#B7791F; --s-nod:#2F6DB5; --s-noc:#C2562B; --s-nf:#A23B3B; --s-skip:#8A94A6; --s-none:#C9D0DB; --s-mm:#7A4FB5; --s-fd:#4F7F9F;
  --r:6px;
}
*{box-sizing:border-box}
html,body{margin:0;height:100%}
body{font-family:"Public Sans",system-ui,-apple-system,"Segoe UI",Roboto,Arial,sans-serif;color:var(--ink);background:var(--paper);font-size:14px;line-height:1.45;font-variant-numeric:tabular-nums}
button,input,select{font:inherit;color:inherit}
button{cursor:pointer}
a{color:var(--act)}

/* top bar */
header{display:flex;align-items:center;gap:16px;padding:12px 20px;background:var(--ink);color:#fff}
header h1{font-size:17px;font-weight:700;margin:0;letter-spacing:.2px}
header .file{color:#AFC0DA;font-size:13px}
header .sp{flex:1}
.btn{border:1px solid var(--line);background:var(--surface);border-radius:var(--r);padding:7px 13px;font-weight:500}
.btn:hover{border-color:var(--ink-3)}
.btn.dark{background:transparent;border-color:#3B4C6B;color:#fff}
.btn.dark:hover{border-color:#8FA3C4}
.btn.go{background:var(--act);border-color:var(--act);color:#fff;font-weight:600}
.btn.go:hover{background:var(--act-2)}
.btn.stop{background:#fff;border-color:var(--s-nf);color:var(--s-nf);font-weight:600}
.btn:disabled{opacity:.45;cursor:not-allowed}

/* distribution strip */
.strip{padding:14px 20px 12px;background:var(--surface);border-bottom:1px solid var(--line)}
.strip .line1{display:flex;align-items:baseline;gap:22px;margin-bottom:9px;flex-wrap:wrap}
.strip .fig{font-size:13px;color:var(--ink-2)}
.strip .fig b{font-size:20px;color:var(--ink);font-weight:700;margin-right:5px}
.bar{display:flex;height:12px;border-radius:3px;overflow:hidden;background:var(--line-2)}
.bar span{display:block;height:100%;cursor:pointer;transition:filter .15s}
.bar span:hover{filter:brightness(1.12)}
.legend{display:flex;gap:16px;flex-wrap:wrap;margin-top:8px;font-size:12.5px;color:var(--ink-2)}
.legend button{border:0;background:none;padding:2px 0;display:flex;align-items:center;gap:6px;color:inherit}
.legend button.on{color:var(--ink);font-weight:600;text-decoration:underline;text-underline-offset:3px}
.dot{width:9px;height:9px;border-radius:2px;display:inline-block}

/* layout */
.main{display:grid;grid-template-columns:240px 1fr;height:calc(100% - 152px)}
aside{padding:16px 16px 90px;border-right:1px solid var(--line);overflow:auto;background:var(--surface)}
aside label{display:block;font-size:12.5px;font-weight:600;color:var(--ink-2);margin:14px 0 5px}
aside label:first-child{margin-top:0}
aside select,aside input[type=search]{width:100%;padding:7px 8px;border:1px solid var(--line);border-radius:var(--r);background:#fff}
aside .chk{display:flex;gap:7px;align-items:center;font-size:13px;margin-top:8px;color:var(--ink-2);font-weight:400}
aside .clear{margin-top:16px;font-size:13px;border:0;background:none;color:var(--act);padding:0}

section.tablewrap{overflow:auto;padding-bottom:120px}
table{border-collapse:separate;border-spacing:0;width:100%;min-width:1100px}
thead th{position:sticky;top:0;background:#F8FAFC;z-index:2;text-align:left;font-size:12.5px;font-weight:600;color:var(--ink-2);padding:9px 10px;border-bottom:1px solid var(--line);white-space:nowrap}
tbody td{padding:8px 10px;border-bottom:1px solid var(--line-2);vertical-align:top;background:var(--surface)}
tbody tr:hover td{background:#F9FBFD}
tbody tr.sel td{background:var(--act-bg)}
tbody tr.junk td.nm{color:var(--ink-3)}
td.nm .n{font-weight:600}
td.nm .d,td.inst .d{font-size:12.5px;color:var(--ink-2)}
td.inst{max-width:230px}
td.inst .i{font-size:13px}
.alt{font-size:12px;color:var(--s-mm);margin-top:2px}
.ll{font-size:12px;color:var(--ink-2)}
td.inst .site{margin-top:3px;font-size:12px}
.nosite{color:var(--s-nf)}
.junktag{display:inline-block;font-size:11.5px;color:var(--s-noc);margin-top:2px}
.phone,.mail{font-size:13px;word-break:break-all}
.muted{color:var(--ink-3)}
.pill{display:inline-flex;align-items:center;gap:6px;font-size:12.5px;white-space:nowrap}
.conf{font-size:11.5px;color:var(--ink-3);margin-top:2px}
td input.final{width:130px;padding:5px 7px;border:1px solid var(--line);border-radius:4px;font-size:13px;background:#fff}
td input.final:focus{outline:2px solid var(--act-bg);border-color:var(--act)}
td .find{border:1px solid var(--line);background:#fff;border-radius:4px;padding:3px 9px;font-size:12.5px}
td .find:hover{border-color:var(--act);color:var(--act)}
.empty{padding:60px 20px;text-align:center;color:var(--ink-2)}
.empty h2{font-size:18px;margin:0 0 6px;color:var(--ink)}
.drop{margin:22px auto 0;max-width:460px;border:2px dashed var(--line);border-radius:10px;padding:34px;background:var(--surface)}
.drop.over{border-color:var(--act);background:var(--act-bg)}

/* run bar */
.runbar{position:fixed;left:0;right:0;bottom:0;background:var(--surface);border-top:1px solid var(--line);box-shadow:0 -4px 16px rgba(22,35,59,.06);z-index:10}
.runbar .row{display:flex;align-items:center;gap:14px;padding:10px 20px}
.runbar .info{font-size:13px;color:var(--ink-2)}
.runbar .info b{color:var(--ink)}
.prog{flex:1;height:6px;background:var(--line-2);border-radius:3px;overflow:hidden;max-width:420px}
.prog i{display:block;height:100%;width:0;background:var(--act);transition:width .4s}
.runbar .opts{display:flex;gap:14px;font-size:12.5px;color:var(--ink-2)}
.runbar .opts label{display:flex;gap:5px;align-items:center}
.runbar select{padding:5px 6px;border:1px solid var(--line);border-radius:4px;background:#fff;font-size:12.5px}
.logtoggle{border:0;background:none;color:var(--act);font-size:13px}
#log{display:none;height:190px;overflow:auto;background:#0F1A2E;color:#C9D6EA;font:12px/1.55 ui-monospace,"Cascadia Code",Consolas,monospace;padding:10px 20px}
#log.open{display:block}
#log .t{color:#6F82A3;margin-right:8px}
#log .ok{color:#7FD1A6} #log .warn{color:#F0C36A} #log .inst{color:#fff;font-weight:600;margin-top:6px;display:block}

/* drawer */
.drawer{position:fixed;top:0;right:0;bottom:0;width:430px;max-width:100%;background:var(--surface);border-left:1px solid var(--line);box-shadow:-8px 0 30px rgba(22,35,59,.12);transform:translateX(105%);transition:transform .22s ease;z-index:20;display:flex;flex-direction:column}
.drawer.open{transform:none}
.drawer .hd{padding:18px 20px 12px;border-bottom:1px solid var(--line)}
.drawer .hd h3{margin:0;font-size:17px}
.drawer .hd p{margin:3px 0 0;color:var(--ink-2);font-size:13px}
.drawer .bd{padding:16px 20px;overflow:auto;flex:1}
.drawer .x{position:absolute;right:14px;top:14px;border:0;background:none;font-size:20px;color:var(--ink-3)}
.kv{display:grid;grid-template-columns:130px 1fr;gap:7px 12px;font-size:13px;margin-bottom:18px}
.kv dt{color:var(--ink-2)}
.kv dd{margin:0;word-break:break-word}
.drawer h4{font-size:13px;margin:18px 0 8px;color:var(--ink-2);font-weight:600}
.drawer .site{display:flex;gap:6px}
.drawer .site input{flex:1;padding:7px 8px;border:1px solid var(--line);border-radius:var(--r)}
.hint{font-size:12.5px;color:var(--ink-3);margin-top:6px}
.toast{position:fixed;left:50%;bottom:80px;transform:translateX(-50%);background:var(--ink);color:#fff;padding:9px 16px;border-radius:var(--r);font-size:13px;opacity:0;transition:opacity .2s;pointer-events:none;z-index:30}
.toast.on{opacity:1}
@media (max-width:900px){.main{grid-template-columns:1fr}aside{display:none}}
</style>
</head>
<body>

<header>
  <h1>SPOC Contact Finder</h1>
  <span class="file" id="fileName">No file loaded</span>
  <span class="sp"></span>
  <input type="file" id="fileInput" accept=".xlsx,.xls,.csv" hidden>
  <button class="btn dark" onclick="fileInput.click()">Upload dashboard export</button>
  <button class="btn dark" id="bXlsx" onclick="location='/api/export.xlsx'" disabled>Download results .xlsx</button>
  <button class="btn dark" id="bCrm" onclick="location='/api/export_crm.csv'" disabled>CRM update .csv</button>
</header>

<div class="strip">
  <div class="line1">
    <span class="fig"><b id="fRows">0</b>SPOCs</span>
    <span class="fig"><b id="fInst">0</b>institutes</span>
    <span class="fig"><b id="fMob">0</b>with a mobile found</span>
    <span class="fig"><b id="fJunk">0</b>invalid names to re-harvest</span>
  </div>
  <div class="bar" id="bar"></div>
  <div class="legend" id="legend"></div>
</div>

<div class="main">
  <aside>
    <label for="q">Search name or institute</label>
    <input type="search" id="q" placeholder="e.g. Bindhu, RAJUVAS">
    <label for="fState">State</label><select id="fState"></select>
    <label for="fSpoc">SPOC status</label><select id="fSpoc"></select>
    <label for="fCall">Call status</label><select id="fCall"></select>
    <label for="fEmp">Last activity by</label><select id="fEmp"></select>
    <label for="fRes">Finder result</label><select id="fRes"></select>
    <label class="chk"><input type="checkbox" id="fValid"> Hide invalid names</label>
    <label class="chk"><input type="checkbox" id="fNoMob"> Only rows with no mobile yet</label>
    <button class="clear" onclick="clearFilters()">Clear filters</button>
  </aside>

  <section class="tablewrap" id="tableWrap">
    <div class="empty" id="empty">
      <h2>Load your B2I activity dashboard export</h2>
      <div>The same .xlsx you download from the dashboard, with SPOC ID, Institute, SPOC Name and Designation.</div>
      <div class="drop" id="drop">Drop the file here, or <a href="#" onclick="fileInput.click();return false">choose a file</a></div>
    </div>
    <table id="tbl" hidden>
      <thead><tr>
        <th><input type="checkbox" id="selAll" title="Select all visible"></th>
        <th>SPOC</th><th>Institute</th><th>Call status</th>
        <th>Mobile / landline</th><th>Email</th><th>Result</th>
        <th>Final mobile</th><th></th>
      </tr></thead>
      <tbody id="tb"></tbody>
    </table>
  </section>
</div>

<div class="runbar">
  <div class="row">
    <button class="btn go" id="bRun" disabled>Find contacts</button>
    <button class="btn" id="bSites" disabled title="Find each institute's website from Institute + District + State, so you can check them before searching contacts">Find websites</button>
    <button class="btn" id="bResume" hidden title="Continue the stopped run with the SPOCs it has not finished (same Run ID)">Resume run</button>
    <button class="btn stop" id="bStop" hidden>Stop</button>
    <span class="info" id="runInfo">Select rows, or leave none selected to run everything visible.</span>
    <div class="prog" id="prog" hidden><i id="progI"></i></div>
    <span class="sp" style="flex:1"></span>
    <div class="opts">
      <label>Read <select id="oDepth">
        <option value="40">40 pages - quick</option>
        <option value="300" selected>300 pages - full site</option>
        <option value="1000">1000 pages - every page &amp; report</option>
        <option value="3000">3000 pages - very large universities</option>
      </select></label>
      <label title="Every run is a fresh search. Re-check also asks the search engines again instead of using their saved answers."><input type="checkbox" id="oRecheck"> Re-check (fresh search-engine answers)</label>
      <label title="Also downloads every website again instead of using the saved pages"><input type="checkbox" id="oRecrawl"> Re-crawl sites (ignore cache)</label>
      <label title="Never use DuckDuckGo/Bing - find everything inside the websites and their reports"><input type="checkbox" id="oNoSnip"> Website &amp; reports only (no search engine)</label>
    </div>
    <button class="logtoggle" onclick="logEl.classList.toggle('open')">Activity log</button>
  </div>
  <div id="log"></div>
</div>

<div class="drawer" id="drawer">
  <button class="x" onclick="closeDrawer()" aria-label="Close">×</button>
  <div class="hd"><h3 id="dName"></h3><p id="dSub"></p></div>
  <div class="bd" id="dBody"></div>
</div>
<div class="toast" id="toast"></div>

<script>
const STATUS = [
  ["Verified","var(--s-ok)"],
  ["Designation mismatch","var(--s-mis)"],
  ["Contact found, designation not confirmed","var(--s-nod)"],
  ["Name mismatch - designation holder found","var(--s-mm)"],
  ["Found by designation (name invalid)","var(--s-fd)"],
  ["Name found, no contact nearby","var(--s-noc)"],
  ["Not found on official site","var(--s-nf)"],
  ["Skipped - invalid SPOC name","var(--s-skip)"],
  ["Skipped - institute name missing","var(--s-skip)"],
  ["Not run yet","var(--s-none)"],
];
const colorOf = s => (STATUS.find(x=>x[0]===s)||[0,"var(--s-none)"])[1];
const $ = id => document.getElementById(id);
const logEl = $("log");
let ROWS = [], VIEW = [], SEL = new Set(), META = {}, logSeq = 0, polling = null, openId = null;
const esc = s => String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const one = s => String(s??"").split(",")[0].trim();     // always show ONE value per field

function toast(m){const t=$("toast");t.textContent=m;t.classList.add("on");setTimeout(()=>t.classList.remove("on"),2200)}
async function api(url,opt){const r=await fetch(url,opt);if(!r.ok){let e;try{e=(await r.json()).detail}catch{e=r.statusText}throw new Error(e)}return r.json()}

/* ---------- load ---------- */
async function loadAll(){
  META = await api("/api/meta");
  if(!META.loaded){ $("empty").hidden=false; $("tbl").hidden=true; return; }
  $("empty").hidden=true; $("tbl").hidden=false;
  $("fileName").textContent = META.filename;
  ["bXlsx","bCrm","bRun","bSites"].forEach(b=>$(b).disabled=false);
  fillSelect("fState",META.states,"All states");
  fillSelect("fSpoc",META.spoc_status,"All");
  fillSelect("fCall",META.call_status,"All");
  fillSelect("fEmp",META.employees,"Everyone");
  fillSelect("fRes",STATUS.map(s=>s[0]),"Any result");
  await refreshRows();
}
function fillSelect(id,opts,allLabel){
  const el=$(id), cur=el.value;
  el.innerHTML=`<option value="">${allLabel}</option>`+opts.map(o=>`<option>${esc(o)}</option>`).join("");
  if(opts.includes(cur)) el.value=cur;
}
async function refreshRows(){
  ROWS = await api("/api/rows");
  render(); drawStrip();
  if(openId) openDrawer(openId, true);
}

/* ---------- filters & table ---------- */
function resultOf(r){return r["Verification Status"]||"Not run yet"}
function filtered(){
  const q=$("q").value.trim().toLowerCase();
  const f={State:$("fState").value,"SPOC Status":$("fSpoc").value,"Call Status":$("fCall").value,"Last Activity By":$("fEmp").value};
  const res=$("fRes").value, hideJunk=$("fValid").checked, noMob=$("fNoMob").checked;
  return ROWS.filter(r=>{
    for(const k in f) if(f[k] && String(r[k])!==f[k]) return false;
    if(res && resultOf(r)!==res) return false;
    if(hideJunk && r["Name Quality"]!=="OK") return false;
    if(noMob && (r["Found Mobile"]||r["Final Mobile"])) return false;
    if(q && !(`${r["SPOC Name"]} ${r["Institute"]}`.toLowerCase().includes(q))) return false;
    return true;
  });
}
function render(){
  VIEW = filtered();
  const tb=$("tb");
  tb.innerHTML = VIEW.map(r=>{
    const id=esc(r["SPOC ID"]), junk=r["Name Quality"]!=="OK", st=resultOf(r);
    const mob=one(r["Found Mobile"]), ll=one(r["Found Landline"]), em=one(r["Found Email"]);
    return `<tr data-id="${id}" class="${SEL.has(String(r["SPOC ID"]))?"sel":""} ${junk?"junk":""}">
      <td><input type="checkbox" class="rs" ${SEL.has(String(r["SPOC ID"]))?"checked":""}></td>
      <td class="nm"><div class="n">${esc(r["SPOC Name"])}</div><div class="d">${esc(r["Designation"])}</div>
        ${r["Found Name"]&&r["Found Name"]!==r["Clean Name"]?`<div class="alt">On site: ${esc(r["Found Name"])}</div>`:""}
        ${junk?`<span class="junktag">${esc(r["Name Quality"])}</span>`:""}</td>
      <td class="inst"><div class="i">${esc(r["Institute"])}</div><div class="d">${esc([r["District"],r["State"]].filter(Boolean).join(", "))}</div>
        <div class="d site">${r["Official Site"]?`<a href="${esc(r["Official Site"])}" target="_blank" rel="noopener">${esc(String(r["Official Site"]).replace(/^https?:\/\/(www\.)?/,""))}</a>`:(r["Site Found By"]?'<span class="nosite">no website found</span>':'<span class="muted">website not looked up yet</span>')}</div></td>
      <td>${esc(r["Call Status"])}</td>
      <td class="phone">${mob?esc(mob):""}${ll?`<div class="ll">LL ${esc(ll)}</div>`:""}${!mob&&!ll?'<span class="muted">—</span>':""}</td>
      <td class="mail">${em?esc(em):'<span class="muted">—</span>'}</td>
      <td><span class="pill"><span class="dot" style="background:${colorOf(st)}"></span>${esc(st)}</span>
        ${r["Confidence"]?`<div class="conf">${esc(r["Confidence"])} confidence</div>`:""}</td>
      <td><input class="final" data-f="Final Mobile" value="${esc(r["Final Mobile"])}" placeholder="${esc(mob)}"></td>
      <td><button class="find">Find</button></td>
    </tr>`;
  }).join("") || `<tr><td colspan="9" class="empty">No SPOCs match these filters.</td></tr>`;
  updateRunInfo();
}
function drawStrip(){
  const counts={}; ROWS.forEach(r=>{const s=resultOf(r);counts[s]=(counts[s]||0)+1});
  const total=ROWS.length||1;
  $("bar").innerHTML=STATUS.filter(s=>counts[s[0]]).map(s=>`<span title="${esc(s[0])}: ${counts[s[0]]}" data-s="${esc(s[0])}" style="width:${counts[s[0]]/total*100}%;background:${s[1]}"></span>`).join("");
  const cur=$("fRes").value;
  $("legend").innerHTML=STATUS.filter(s=>counts[s[0]]).map(s=>`<button data-s="${esc(s[0])}" class="${cur===s[0]?"on":""}"><span class="dot" style="background:${s[1]}"></span>${esc(s[0])} ${counts[s[0]]}</button>`).join("");
  $("fRows").textContent=ROWS.length;
  $("fInst").textContent=new Set(ROWS.map(r=>r.Institute)).size;
  $("fMob").textContent=ROWS.filter(r=>r["Found Mobile"]||r["Final Mobile"]).length;
  $("fJunk").textContent=ROWS.filter(r=>r["Name Quality"]!=="OK").length;
}
function clearFilters(){["q","fState","fSpoc","fCall","fEmp","fRes"].forEach(i=>$(i).value="");$("fNoMob").checked=false;$("fValid").checked=false;render();drawStrip()}
["q","fState","fSpoc","fCall","fEmp","fRes","fValid","fNoMob"].forEach(i=>$(i).addEventListener("input",()=>{render();drawStrip()}));
function stripClick(e){const s=e.target.closest("[data-s]");if(!s)return;$("fRes").value=$("fRes").value===s.dataset.s?"":s.dataset.s;render();drawStrip()}
$("bar").onclick=stripClick; $("legend").onclick=stripClick;

/* ---------- selection & row actions ---------- */
function runTargets(){
  const ids = SEL.size ? [...SEL] : VIEW.map(r=>String(r["SPOC ID"]));
  return ids.filter(id=>ROWS.some(x=>String(x["SPOC ID"])===id));
}
function updateRunInfo(){
  if(polling) return;
  const all=runTargets(), byId=id=>ROWS.find(r=>String(r["SPOC ID"])===id);
  const n=all.length, inst=new Set(all.map(id=>byId(id).Institute)).size;
  const perSite={40:1,300:4,1000:12,3000:30}[$("oDepth").value]||4;
  $("bRun").textContent = SEL.size?`New run: ${n} selected`:`New run: ${n} visible`;
  const R=META.run;
  $("bResume").hidden = !(R && R.resumable);
  if(R && R.resumable) $("bResume").textContent=`Resume ${R.run_id} (${R.remaining} left)`;
  $("runInfo").innerHTML = (n?`New run searches all <b>${n}</b> SPOCs fresh across <b>${inst}</b> institutes (website pages may come from the cache). Roughly ${Math.max(1,Math.round(inst*perSite))} min on a first crawl.`:"Nothing in view.")
    + (R?` <span class="muted">Last run ${esc(R.run_id)}: ${R.done}/${R.total} ${esc(R.status)}.</span>`:"");
  $("bRun").disabled = !n;
}
["oRecheck","oDepth"].forEach(i=>$(i).addEventListener("change",updateRunInfo));
$("tb").addEventListener("click",e=>{
  const tr=e.target.closest("tr[data-id]"); if(!tr) return; const id=tr.dataset.id;
  if(e.target.classList.contains("rs")){ e.target.checked?SEL.add(id):SEL.delete(id); tr.classList.toggle("sel",e.target.checked); updateRunInfo(); return; }
  if(e.target.classList.contains("find")){ startRun([id]); return; }
  if(e.target.tagName==="INPUT" || e.target.tagName==="A") return;
  openDrawer(id);
});
$("tb").addEventListener("change",async e=>{
  if(!e.target.classList.contains("final")) return;
  const id=e.target.closest("tr").dataset.id;
  try{await api("/api/edit",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({spoc_id:id,field:e.target.dataset.f,value:e.target.value})});
    const r=ROWS.find(x=>String(x["SPOC ID"])===id); r[e.target.dataset.f]=e.target.value; toast("Saved final mobile"); drawStrip();}
  catch(err){toast(err.message)}
});
$("selAll").onchange=e=>{VIEW.forEach(r=>{const id=String(r["SPOC ID"]);e.target.checked?SEL.add(id):SEL.delete(id)});render()};

/* ---------- drawer ---------- */
function openDrawer(id, silent){
  const r=ROWS.find(x=>String(x["SPOC ID"])===String(id)); if(!r) return; openId=String(id);
  $("dName").textContent=r["SPOC Name"]; $("dSub").textContent=`${r["Designation"]} · ${r["Institute"]}`;
  const row=(k,v)=>`<dt>${k}</dt><dd>${v||'<span class="muted">—</span>'}</dd>`;
  $("dBody").innerHTML=`
    <dl class="kv">
      ${row("SPOC ID",esc(r["SPOC ID"]))}
      ${row("Cleaned name",esc(r["Clean Name"]))}
      ${row("Name check",esc(r["Name Quality"]))}
      ${row("Existing email",esc(r["Email"]))}
      ${row("Call status",esc(r["Call Status"]))}
    </dl>
    <h4>Finder result</h4>
    <dl class="kv">
      ${row("Result",`<span class="pill"><span class="dot" style="background:${colorOf(resultOf(r))}"></span>${esc(resultOf(r))}</span>`)}
      ${row("Confidence",esc(r["Confidence"]))}
      ${row("Matched by",esc(r["Matched By"]))}
      ${row("Name on site",esc(r["Found Name"]))}
      ${row("Mobile",esc(one(r["Found Mobile"])))}
      ${row("Landline",esc(one(r["Found Landline"])))}
      ${row("Email",esc(one(r["Found Email"])))}
      ${row("Designation on page",esc(r["Found Designation"]))}
      ${row("Source",r["Source URL"]?`<a href="${esc(r["Source URL"])}" target="_blank" rel="noopener">${esc(r["Source URL"]).slice(0,70)}</a>`:"")}
      ${row("Checked",esc(r["Checked At"]))}
      ${row("Run",esc(r["Run ID"]))}
      ${row("Institute contact",esc(r["Institute Contact"]))}
      ${row("Website found by",esc(r["Site Found By"]))}
    </dl>
    <h4>Final values for the CRM</h4>
    <dl class="kv">
      <dt>Final mobile</dt><dd><input class="final" id="dfm" value="${esc(r["Final Mobile"])}" placeholder="${esc(one(r["Found Mobile"]))}"></dd>
      <dt>Final email</dt><dd><input class="final" id="dfe" style="width:100%" value="${esc(r["Final Email"])}" placeholder="${esc(one(r["Found Email"]))}"></dd>
    </dl>
    <h4>Official website for ${esc(r["Institute"])}</h4>
    <div class="site"><input id="dSite" value="${esc(r["Official Site"])}" placeholder="https://college.ac.in"><button class="btn" id="dSiteSave">Save</button></div>
    <div class="hint">Found automatically from Institute, District and State. If it is missing or wrong, paste the correct address here - it is used for every SPOC of this institute. After changing it, run again with “Re-crawl sites” ticked.</div>
    <div style="margin-top:20px"><button class="btn go" id="dRun">Find contacts for this SPOC</button></div>`;
  $("drawer").classList.add("open");
  const saveFinal=async(f,el)=>{try{await api("/api/edit",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({spoc_id:String(r["SPOC ID"]),field:f,value:el.value})});r[f]=el.value;render();drawStrip();toast("Saved")}catch(e){toast(e.message)}};
  $("dfm").onchange=e=>saveFinal("Final Mobile",e.target);
  $("dfe").onchange=e=>saveFinal("Final Email",e.target);
  $("dSiteSave").onclick=async()=>{try{const x=await api("/api/site",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({institute:r["Institute"],url:$("dSite").value})});ROWS.filter(y=>y.Institute===r.Institute).forEach(y=>{y["Official Site"]=x.url;y["Site Found By"]=x.url?"entered manually":""});render();toast(x.url?"Site saved for all SPOCs of this institute":"Override cleared")}catch(e){toast(e.message)}};
  $("dRun").onclick=()=>startRun([String(r["SPOC ID"])]);
}
function closeDrawer(){$("drawer").classList.remove("open");openId=null}
document.addEventListener("keydown",e=>{if(e.key==="Escape")closeDrawer()});

/* ---------- run ---------- */
async function startRun(ids){
  ids = ids || runTargets();         // every run is a NEW run: fresh search, new Run ID
  if(!ids.length) return;
  try{
    await api("/api/run",{method:"POST",headers:{"Content-Type":"application/json"},
      body:JSON.stringify({spoc_ids:ids,no_snippets:$("oNoSnip").checked,recrawl:$("oRecrawl").checked,recheck:$("oRecheck").checked,crawl_pages:+$("oDepth").value})});
    logEl.classList.add("open"); beginPolling();
  }catch(e){toast(e.message)}
}
$("bRun").onclick=()=>startRun();
$("bSites").onclick=async()=>{
  const ids = SEL.size ? [...SEL] : VIEW.map(r=>String(r["SPOC ID"]));
  if(!ids.length) return;
  try{await api("/api/find_sites",{method:"POST",headers:{"Content-Type":"application/json"},
      body:JSON.stringify({spoc_ids:ids,recheck:$("oRecheck").checked,no_search:$("oNoSnip").checked})});
    logEl.classList.add("open"); beginPolling();}catch(e){toast(e.message)}
};
$("bStop").onclick=()=>api("/api/stop",{method:"POST"});
$("bResume").onclick=async()=>{try{await api("/api/resume",{method:"POST"});logEl.classList.add("open");beginPolling()}catch(e){toast(e.message)}};

function beginPolling(){
  if(polling) return;
  $("bRun").hidden=true; $("bSites").hidden=true; $("bResume").hidden=true; $("bStop").hidden=false; $("prog").hidden=false;
  let tick=0;
  polling=setInterval(async()=>{
    const j=await api("/api/job?since="+logSeq); META.run=j.run;
    j.log.forEach(l=>{logSeq=l.n;appendLog(l)});
    $("progI").style.width=(j.total?j.done/j.total*100:0)+"%";
    $("runInfo").innerHTML=`${j.run?`<b>${esc(j.run.run_id)}</b> · `:""}<b>${j.done}</b> of <b>${j.total}</b> done${j.current?` · now crawling <b>${esc(j.current)}</b>`:""}`;
    if(++tick%3===0 || !j.running) await refreshRows();
    if(!j.running){clearInterval(polling);polling=null;$("bRun").hidden=false;$("bSites").hidden=false;$("bStop").hidden=true;$("prog").hidden=true;updateRunInfo();toast(j.run&&j.run.resumable?"Run stopped - press Resume to continue":"Run finished")}
  },1500);
}
function appendLog(l){
  const m=l.m; let cls="";
  if(/^(NEW RUN|RESUMING RUN)/.test(m)) cls="inst"; else if(m.startsWith("[") && !/^\[\d+\/\d+\]/.test(m)) cls="inst"; else if(/mismatch|by designation/i.test(m)) cls=""; else if(/Verified/.test(m)) cls="ok"; else if(/blocked|failed|ERROR|NOT FOUND|not found|could not|skipped/i.test(m)) cls="warn";
  const d=document.createElement("div");
  d.innerHTML=`<span class="t">${l.t}</span><span class="${cls}">${esc(m)}</span>`;
  logEl.appendChild(d); logEl.scrollTop=logEl.scrollHeight;
}

/* ---------- upload ---------- */
async function upload(file){
  const fd=new FormData(); fd.append("file",file);
  try{await api("/api/upload",{method:"POST",body:fd});SEL.clear();await loadAll();toast("File loaded")}catch(e){toast(e.message)}
}
$("fileInput").onchange=e=>e.target.files[0]&&upload(e.target.files[0]);
const drop=$("drop");
["dragover","dragenter"].forEach(ev=>drop.addEventListener(ev,e=>{e.preventDefault();drop.classList.add("over")}));
["dragleave","drop"].forEach(ev=>drop.addEventListener(ev,e=>{e.preventDefault();drop.classList.remove("over")}));
drop.addEventListener("drop",e=>e.dataTransfer.files[0]&&upload(e.dataTransfer.files[0]));

/* ---------- start ---------- */
(async()=>{await loadAll();const j=await api("/api/job");j.log.forEach(l=>{logSeq=l.n;appendLog(l)});if(j.running)beginPolling()})();
</script>
</body>
</html>
'''


# ============================================================================= entry points
def cli_main(argv):
    ap = argparse.ArgumentParser(description="Keyless SPOC mobile/landline/email finder")
    ap.add_argument("input", nargs="?", help="input .xlsx (B2I activity export) - not needed with --resume")
    ap.add_argument("-o", "--output", default=None, help="output .xlsx (default spoc_contacts_<RUN_ID>.xlsx)")
    ap.add_argument("--pages", type=int, default=DEFAULT_MAX_PAGES, help="pages + reports read per site")
    ap.add_argument("--status", action="append", help="only rows with this SPOC Status (repeatable)")
    ap.add_argument("--call-status", action="append", help="only rows with this Call Status (repeatable)")
    ap.add_argument("--state", action="append", help="only rows from this State (repeatable)")
    ap.add_argument("--limit-institutes", type=int, default=0, help="stop after N institutes (testing)")
    ap.add_argument("--no-search", "--no-snippets", dest="no_snippets", action="store_true",
                    help="never use a search engine - website + reports only")
    ap.add_argument("--recheck", action="store_true",
                    help="fresh run that also asks the search engines again (ignores their cached answers)")
    ap.add_argument("--recrawl", "--fresh", dest="recrawl", action="store_true",
                    help="fresh run that also downloads every website again (forgets saved crawl + website)")
    ap.add_argument("--resume", metavar="RUN_ID", default=None,
                    help="continue a stopped run: its RUN_ID, checkpoint .json or output .xlsx")
    args = ap.parse_args(argv)
    global NO_SEARCH, STOP_HOOK, SKIP_SEARCH_CACHE
    import signal

    def _stop(*_):
        CLI_STOP["stop"] = True                # finish the current SPOC, save, exit
    for sig in ("SIGTERM", "SIGINT", "SIGBREAK"):
        if hasattr(signal, sig):
            try:
                signal.signal(getattr(signal, sig), _stop)
            except (ValueError, OSError):
                pass
    STOP_HOOK = lambda: CLI_STOP["stop"]
    print(f"spoc_finder.py {SCRIPT_VERSION}  ({os.path.abspath(__file__)})")

    if args.resume:                            # ------------------------------ RESUME SAME RUN
        ck = load_ckpt(args.resume)
        remaining = [i for i in ck["ids"] if i not in set(ck["done"])]
        print(f"RESUMING RUN: {ck['run_id']}")
        if not remaining:
            print(f"Nothing left - all {len(ck['ids'])} SPOCs of this run are done. Output: {ck['output']}")
            return
        nxt = remaining[0]
        print(f"Continuing from SPOC {len(ck['done']) + 1} of {len(ck['ids'])} (SPOC ID {nxt}) - "
              f"{len(remaining)} left; the {len(ck['done'])} finished ones keep THIS run's results")
        if os.path.exists(ck["output"]):
            df = pd.read_excel(ck["output"], dtype={c: str for c in RESULT_COLS})   # this run's own partial results
            for c in RESULT_COLS:
                if c not in df.columns:
                    df[c] = ""
                df[c] = df[c].astype(object)
            df[RESULT_COLS] = df[RESULT_COLS].fillna("")
            not_done = df["SPOC ID"].apply(sid_of).isin(set(remaining))
            reset_results(df, not_done)        # half-written rows of the interrupted SPOC start clean
        else:
            df = reset_results(pd.read_excel(ck["input"]))
        if "Email" not in df.columns:
            df["Email"] = ""
        NO_SEARCH = ck["options"]["no_snippets"]
        SKIP_SEARCH_CACHE = ck["options"].get("recheck") or ck["options"].get("recrawl")
        ck["status"] = "running"
        save_ckpt(ck)
    else:                                      # ------------------------------ NEW RUN
        if not args.input:
            ap.error("input .xlsx is required for a new run (or use --resume RUN_ID)")
        df = pd.read_excel(args.input)
        if "Email" not in df.columns:
            df["Email"] = ""
        df["Institute"] = df["Institute"].fillna("").astype(str).str.strip()
        if args.status:
            df = df[df["SPOC Status"].isin(args.status)]
        if args.call_status:
            df = df[df["Call Status"].isin(args.call_status)]
        if args.state:
            df = df[df["State"].isin(args.state)]
        df = reset_results(df.reset_index(drop=True))  # result columns blank even if the input is an old output
        run_id = new_run_id()
        output = args.output or os.path.join(os.path.dirname(os.path.abspath(args.input)),
                                             f"spoc_contacts_{run_id}.xlsx")
        NO_SEARCH = args.no_snippets
        SKIP_SEARCH_CACHE = args.recheck or args.recrawl
        ck = {"run_id": run_id, "created": time.strftime("%Y-%m-%d %H:%M:%S"), "status": "running",
              "input": os.path.abspath(args.input), "output": os.path.abspath(output),
              "ids": df["SPOC ID"].apply(sid_of).tolist(), "done": [], "recrawled": [],
              "options": {"pages": args.pages, "no_snippets": args.no_snippets,
                          "recheck": args.recheck, "recrawl": args.recrawl}}
        print(f"NEW RUN: {run_id}")
        print("Fresh SPOC search started")
        print("Previous SPOC results are NOT being reused")
        print("Website cache may be reused" + ("" if not args.recrawl else " - except: Re-crawl is on, every site is read again"))
        if args.recheck:
            print("Re-check is on: search engines are asked again (their cached answers are ignored)")
        save_output(df, ck["output"])
        save_ckpt(ck)

    print("Ignoring placeholder email domains:", ", ".join(sorted(detect_placeholder_domains(df))) or "none")
    named = int((~df["Institute"].fillna("").astype(str).apply(blank_institute)).sum())
    print(f"Rows: {len(df)}  |  to search now: {len([i for i in ck['ids'] if i not in set(ck['done'])])}"
          f"  |  up to {ck['options']['pages']} pages/site  |  output: {ck['output']}")
    df = process(df, args, ck)
    style_output(ck["output"])
    print("\nSummary:\n", df["Verification Status"].value_counts().to_string())
    print(f"\nRun {ck['run_id']} {ck['status']} -> {ck['output']}")
    if len(df) and named == 0:
        print("! No SPOC had an Institute name - nothing could be searched.")
        raise SystemExit(3)


def ui_main():
    global LOG_HOOK, STOP_HOOK
    LOG_HOOK = ui_log
    STOP_HOOK = lambda: job["stop"]
    load_session()
    if state["df"] is not None:
        detect_placeholder_domains(state["df"])
    url = "http://127.0.0.1:8765"
    print(f"SPOC Contact Finder running at  {url}   (Ctrl+C to stop)")
    if not fitz:
        print("Tip: pip install pymupdf  -> much faster on big PDF reports")
    if not sync_playwright:
        print("Tip: pip install playwright && playwright install chromium  -> reads JavaScript-only sites")
    threading.Timer(1.5, lambda: webbrowser.open(url)).start()
    uvicorn.run(app, host="127.0.0.1", port=8765, log_level="warning")


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and not sys.argv[1].startswith("--ui"):
        cli_main(sys.argv[1:])
    else:
        ui_main()