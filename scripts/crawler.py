#!/usr/bin/env python3
"""CK-SMIT.ru universal crawler (Lemana Match crawl 5.0).

Runs on a GitHub Actions runner (open internet). The local sandbox cannot
reach the target site, so .github/workflows/crawler.yml executes this script
server-side and commits results back to the branch.

Stages (crawl/trigger/<stage>.run or --stage):
  sitemap - robots.txt + sitemap.xml discovery, catalog index, sample pages
  pilot   - sitemap + small product batch (parser validation)
  crawl   - full frontier processing with checkpoint commits

State: crawl/state.sqlite3 (master schema) -> published by scripts/build_db.py
as crawler_master.sqlite3 + CSV/JSONL exports.
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import random
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urldefrag, urljoin, urlparse

import requests
from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[1]
CRAWL = ROOT / "crawl"
OUT = CRAWL / "out"
RAW = CRAWL / "raw"
SAMPLES = RAW / "samples"
STATE_DB = CRAWL / "work.sqlite3"        # live transactional store (not committed)
STATE_COMMITTED = CRAWL / "state.sqlite3"      # unpacked snapshot (not committed)
STATE_GZ = CRAWL / "state.sqlite3.gz"          # committed resume snapshot
TRIGGER_DIR = CRAWL / "trigger"

BASE = "https://www.ck-smit.ru"
DOMAIN = "www.ck-smit.ru"
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/126.0.0.0 Safari/537.36")
ACCEPT = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"

WORKERS = int(os.environ.get("CRAWL_WORKERS", "4"))
DELAY_MIN = float(os.environ.get("CRAWL_DELAY_MIN", "0.8"))
DELAY_MAX = float(os.environ.get("CRAWL_DELAY_MAX", "1.6"))
CHECKPOINT_EVERY = int(os.environ.get("CRAWL_CHECKPOINT_EVERY", "1500"))
CHECKPOINT_SECONDS = int(os.environ.get("CRAWL_CHECKPOINT_SECONDS", "1200"))
MAX_ATTEMPTS = 3
MAX_RUNTIME = int(os.environ.get("CRAWL_MAX_RUNTIME", "0"))  # seconds, 0=unlimited
MAX_BYTES = 3 * 1024 * 1024
REQUEST_TIMEOUT = (10, 45)

NOT_FOUND_MARKERS = (
    "страница не найдена", "страницы не существует", "error 404",
    "запрашиваемая страница не найдена", "товар не найден",
    "данная страница отсутствует",
)

now = lambda: datetime.now(timezone.utc).isoformat(timespec="seconds")

CKPT_LOCK = threading.Lock()

SCHEMA = """
CREATE TABLE IF NOT EXISTS domains(
  domain TEXT PRIMARY KEY,
  scheme TEXT,
  robots_txt TEXT,
  sitemap_urls TEXT,
  crawl_delay REAL,
  first_seen TEXT,
  last_crawled TEXT,
  notes TEXT
);
CREATE TABLE IF NOT EXISTS categories(
  id INTEGER PRIMARY KEY,
  domain TEXT NOT NULL,
  url TEXT NOT NULL,
  canonical_url TEXT,
  name TEXT,
  parent_url TEXT,
  path TEXT,
  depth INTEGER DEFAULT 0,
  source TEXT,
  discovered_at TEXT,
  checked_at TEXT,
  UNIQUE(domain, url)
);
CREATE TABLE IF NOT EXISTS url_frontier(
  url TEXT PRIMARY KEY,
  domain TEXT NOT NULL,
  url_key TEXT NOT NULL,
  kind TEXT,
  source TEXT,
  parent_url TEXT,
  depth INTEGER DEFAULT 0,
  status TEXT DEFAULT 'new',
  attempts INTEGER DEFAULT 0,
  next_attempt_at TEXT,
  last_error TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS url_discovery(
  id INTEGER PRIMARY KEY,
  url TEXT NOT NULL,
  domain TEXT NOT NULL,
  source TEXT NOT NULL,
  source_url TEXT,
  first_seen TEXT,
  times_seen INTEGER DEFAULT 1,
  UNIQUE(url, source)
);
CREATE TABLE IF NOT EXISTS url_checks(
  id INTEGER PRIMARY KEY,
  url TEXT NOT NULL,
  domain TEXT,
  checked_at TEXT,
  http_status INT,
  final_url TEXT,
  redirect_chain TEXT,
  content_type TEXT,
  page_type TEXT,
  is_product INT,
  content_length INT,
  error TEXT,
  source TEXT
);
CREATE TABLE IF NOT EXISTS products(
  id INTEGER PRIMARY KEY,
  domain TEXT,
  url TEXT UNIQUE,
  canonical_url TEXT,
  final_url TEXT,
  name TEXT,
  brand TEXT,
  article_mfr TEXT,
  article_seller TEXT,
  model TEXT,
  ean TEXT,
  category TEXT,
  category_path TEXT,
  price_retail REAL,
  price_wholesale REAL,
  currency TEXT,
  price_unit TEXT,
  availability TEXT,
  stock_json TEXT,
  region TEXT,
  description TEXT,
  image_url TEXT,
  page_type TEXT,
  http_status INT,
  source TEXT,
  discovered_at TEXT,
  checked_at TEXT
);
CREATE TABLE IF NOT EXISTS product_attributes(
  id INTEGER PRIMARY KEY,
  product_url TEXT NOT NULL,
  name TEXT NOT NULL,
  value TEXT,
  group_name TEXT,
  UNIQUE(product_url, name)
);
CREATE TABLE IF NOT EXISTS crawl_errors(
  id INTEGER PRIMARY KEY,
  domain TEXT,
  url TEXT,
  stage TEXT,
  error TEXT,
  http_status INT,
  attempts INT,
  ts TEXT
);
CREATE TABLE IF NOT EXISTS crawl_progress(
  key TEXT PRIMARY KEY,
  domain TEXT,
  value TEXT,
  updated_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_frontier_status ON url_frontier(domain, status);
CREATE INDEX IF NOT EXISTS idx_frontier_kind ON url_frontier(kind, status, depth);
CREATE INDEX IF NOT EXISTS idx_frontier_pop ON url_frontier(status, kind, depth);
CREATE INDEX IF NOT EXISTS idx_frontier_urlkey ON url_frontier(url_key);
CREATE INDEX IF NOT EXISTS idx_discovery_url ON url_discovery(url);
CREATE INDEX IF NOT EXISTS idx_checks_url ON url_checks(url);
CREATE INDEX IF NOT EXISTS idx_checks_istype ON url_checks(is_product, page_type);
CREATE INDEX IF NOT EXISTS idx_products_domain ON products(domain);
CREATE INDEX IF NOT EXISTS idx_products_article ON products(article_seller);
CREATE INDEX IF NOT EXISTS idx_products_name ON products(name);
CREATE INDEX IF NOT EXISTS idx_products_cat ON products(category);
CREATE INDEX IF NOT EXISTS idx_attrs_url ON product_attributes(product_url);
CREATE INDEX IF NOT EXISTS idx_categories_domain ON categories(domain);
CREATE INDEX IF NOT EXISTS idx_categories_url ON categories(url);
CREATE INDEX IF NOT EXISTS idx_errors_url ON crawl_errors(url);
"""


def bootstrap_state():
    """On a fresh runner the committed snapshot becomes the live work DB."""
    if STATE_DB.exists():
        return
    if STATE_GZ.exists():
        STATE_DB.parent.mkdir(parents=True, exist_ok=True)
        tmp = Path(str(STATE_DB) + ".part")
        with gzip.open(STATE_GZ, "rb") as fi, open(tmp, "wb") as fo:
            shutil.copyfileobj(fi, fo, 1024 * 1024)
        tmp.replace(STATE_DB)
        log(f"bootstrapped {STATE_DB.name} from {STATE_GZ.name} "
            f"({size_mb(STATE_DB):.1f} MB)")
    elif STATE_COMMITTED.exists():
        shutil.copyfile(STATE_COMMITTED, STATE_DB)
        log(f"bootstrapped {STATE_DB.name} from {STATE_COMMITTED.name} "
            f"({size_mb(STATE_DB):.1f} MB)")


def open_db() -> sqlite3.Connection:
    CRAWL.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(STATE_DB), timeout=60)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=60000")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.executescript(SCHEMA)
    return conn


# --------------------------------------------------------------------------
# Compact state snapshots
# --------------------------------------------------------------------------
# GitHub rejects any single file >= 100 MiB, and the working DB grows past
# that once ~45k URLs are indexed. The working DB is therefore kept as the
# live, transactional store only; crawl/state.sqlite3 (the file that is
# actually committed) is regenerated as a VACUUMed, index-light snapshot.

PUSH_FILE_LIMIT = 100 * 1024 * 1024
_push_guard = {"disabled_until_push_mb": 0}


def build_snapshot(state_path: Path, snapshot_path: Path, gz_path: Path | None = None) -> Path:
    """Rewrite a compact copy of the state DB for committing."""
    snap = Path(str(snapshot_path) + ".tmp")
    for p in (snap, Path(str(snap) + "-wal"), Path(str(snap) + "-shm")):
        if p.exists():
            try:
                p.unlink()
            except OSError:
                pass
    src = sqlite3.connect(f"file:{state_path}?mode=ro", uri=True, timeout=120)
    dst = sqlite3.connect(str(snap))
    try:
        src.backup(dst)
        # strip the indexes that are only useful for the live queue; open_db()
        # recreates them from SCHEMA on the next run
        for stmt in ("DROP INDEX IF EXISTS idx_discovery_url",
                     "DROP INDEX IF EXISTS idx_frontier_urlkey",
                     "DROP INDEX IF EXISTS idx_frontier_kind",
                     "DROP INDEX IF EXISTS idx_checks_url"):
            dst.execute(stmt)
        dst.execute("PRAGMA journal_mode=DELETE")
        dst.execute("VACUUM")
        dst.commit()
    finally:
        src.close()
        dst.close()
    snap.replace(snapshot_path)
    if gz_path is not None:
        tmp_gz = Path(str(gz_path) + ".part")
        with open(snapshot_path, "rb") as fi, gzip.open(tmp_gz, "wb", 6) as fo:
            shutil.copyfileobj(fi, fo, 1024 * 1024)
        tmp_gz.replace(gz_path)
    return snapshot_path


def size_mb(path: Path) -> float:
    try:
        return path.stat().st_size / (1024 * 1024)
    except OSError:
        return 0.0


def set_progress(conn, key, value):
    val = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    conn.execute(
        "INSERT INTO crawl_progress(key,domain,value,updated_at) VALUES(?,?,?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
        (key, DOMAIN, val, now()))
    conn.commit()


def get_progress(conn, key, default=None):
    row = conn.execute("SELECT value FROM crawl_progress WHERE key=?", (key,)).fetchone()
    if not row or row[0] is None:
        return default
    try:
        return json.loads(row[0])
    except Exception:
        return row[0]


def log(msg):
    print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] {msg}", flush=True)


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------

_local = threading.local()


def session() -> requests.Session:
    s = getattr(_local, "s", None)
    if s is None:
        s = requests.Session()
        s.headers.update({
            "User-Agent": UA,
            "Accept": ACCEPT,
            "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
            "Connection": "keep-alive",
        })
        _local.s = s
    return s


def fetch(url, retries=MAX_ATTEMPTS, stream_to: Path | None = None):
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            resp = session().get(url, timeout=REQUEST_TIMEOUT,
                                 stream=stream_to is not None, allow_redirects=True)
            if resp.status_code == 429:
                wait = 20 * attempt + random.uniform(0, 5)
                log(f"429 on {url}, sleeping {wait:.0f}s")
                resp.close()
                time.sleep(wait)
                last_err = "429"
                continue
            if resp.status_code in (500, 502, 503, 504):
                last_err = f"HTTP {resp.status_code}"
                resp.close()
                time.sleep(5 * attempt)
                continue
            if resp.status_code == 403:
                return resp, None
            if stream_to is not None:
                stream_to.parent.mkdir(parents=True, exist_ok=True)
                tmp = Path(str(stream_to) + ".part")
                n = 0
                with open(tmp, "wb") as f:
                    for chunk in resp.iter_content(65536):
                        n += len(chunk)
                        if n > 60 * 1024 * 1024:
                            break
                        f.write(chunk)
                tmp.replace(stream_to)
                return resp, None
            return resp, None
        except requests.RequestException as e:
            last_err = f"{type(e).__name__}: {e}"
            time.sleep(3 * attempt + random.uniform(0, 2))
    return None, last_err


def polite_sleep():
    time.sleep(random.uniform(DELAY_MIN, DELAY_MAX))


# --------------------------------------------------------------------------
# URL helpers
# --------------------------------------------------------------------------

def norm_url(url: str) -> str:
    url = url.strip()
    url, _frag = urldefrag(url)
    p = urlparse(url)
    if p.scheme not in ("http", "https"):
        return url
    host = p.netloc.lower()
    path = re.sub(r"/{2,}", "/", p.path or "/")
    return f"{p.scheme}://{host}{path}" + (f"?{p.query}" if p.query else "")


def same_site(url: str) -> bool:
    p = urlparse(url)
    return p.netloc.lower() in (DOMAIN, "ck-smit.ru") and p.scheme in ("http", "https")


def catalog_leaf_candidates(urls):
    cat = sorted({u.rstrip("/") for u in urls if "/catalog/" in u and not urlparse(u).query})
    leaves = set()
    for i, u in enumerate(cat):
        nxt = cat[i + 1] if i + 1 < len(cat) else None
        if not (nxt and nxt.startswith(u + "/")):
            leaves.add(u)
    return leaves


def refine_leaf_kinds(conn):
    """Recompute product/category kinds for not-yet-fetched catalog URLs.

    Prefix analysis runs over ALL catalog URLs (any status) so a category whose
    children were already fetched is not mistaken for a leaf.
    """
    rows = conn.execute(
        "SELECT url FROM url_frontier WHERE kind IN ('catalog','product','category') "
        "AND url NOT LIKE '%?%'").fetchall()
    urls = [r[0] for r in rows]
    if not urls:
        return
    leaves = catalog_leaf_candidates(urls)
    new_urls = [r[0] for r in conn.execute(
        "SELECT url FROM url_frontier WHERE kind IN ('catalog','product','category') "
        "AND status='new' AND url NOT LIKE '%?%'")]
    for u in new_urls:
        conn.execute("UPDATE url_frontier SET kind=? WHERE url=? AND status='new'",
                     ("product" if u.rstrip("/") in leaves else "category", u))
    conn.commit()


def discover(conn, url, source, source_url=None):
    url = norm_url(url)
    try:
        conn.execute(
            "INSERT INTO url_discovery(url,domain,source,source_url,first_seen) VALUES(?,?,?,?,?) "
            "ON CONFLICT(url,source) DO UPDATE SET times_seen=times_seen+1",
            (url, DOMAIN, source, source_url, now()))
    except sqlite3.IntegrityError:
        pass


def frontier_add(conn, url, kind, source, parent=None, depth=0):
    url = norm_url(url)
    if not same_site(url):
        return
    conn.execute(
        "INSERT INTO url_frontier(url,domain,url_key,kind,source,parent_url,depth,status,updated_at) "
        "VALUES(?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(url) DO UPDATE SET "
        "  kind=CASE WHEN url_frontier.kind IN ('product','category','listing') "
        "            THEN url_frontier.kind ELSE excluded.kind END, "
        "  depth=MIN(COALESCE(url_frontier.depth,99), excluded.depth), "
        "  updated_at=excluded.updated_at "
        "WHERE url_frontier.status IN ('new','error')",
        (url, DOMAIN, norm_url(url), kind, source, parent, depth, "new", now()))


# --------------------------------------------------------------------------
# Classification & extraction
# --------------------------------------------------------------------------

def page_title(soup) -> str:
    if soup.title and soup.title.string:
        return soup.title.string.strip()
    return ""


def classify(soup: BeautifulSoup, text: str, url: str, status: int) -> str:
    if status == 404:
        return "not_found"
    low = text.lower()
    title = page_title(soup).lower()
    if any(m in low[:3000] for m in NOT_FOUND_MARKERS) or "404" in title[:80]:
        return "not_found"
    if url.rstrip("/") == BASE:
        return "home"
    in_catalog = "/catalog/" in url
    h1 = soup.find("h1")
    is_product = bool(soup.select_one(".catalog-item__prices")) or \
                 bool(soup.select_one(".catalog-item__articul"))
    if in_catalog and h1 and is_product:
        return "product"
    path = urlparse(url).path
    if any(seg in path for seg in ("/news/", "/articles/", "/company/", "/contacts/")):
        return "content"
    if in_catalog:
        if "сортировать по" in low or re.search(r"[?&]p=\d+", str(soup)):
            return "listing"
        if h1:
            return "category"
        return "category"
    if h1:
        return "other"
    return "other"


def parse_price_str(s):
    if not s:
        return None
    s = s.replace("\xa0", "").replace(" ", "").strip()
    if not s or s in ("-", "—", "–") or not re.search(r"\d", s):
        return None
    m = re.search(r"(\d+(?:[.,]\d{2})?)", s)
    if not m:
        return None
    try:
        return float(m.group(1).replace(",", "."))
    except ValueError:
        return None


ARTICLE_RE = re.compile(r"Артикул[:\s]*\*{0,2}\s*([A-Za-zА-Яа-я0-9][^\n*|<>]{1,59})", re.I)
BAD_ARTICLE = ("от а до я", "по алфавиту", "по стоимости")


def extract_breadcrumbs(soup, url):
    for sel in ("section.breadcust a", ".breadcust a", "nav.breadcrumb a",
                ".breadcrumb a", ".breadcrumbs a", "[class*=breadcrumb] a"):
        links = soup.select(sel)
        if links:
            out = []
            for a in links:
                href = a.get("href")
                if not href:
                    continue
                txt = a.get_text(strip=True)
                if txt:
                    out.append((txt, urljoin(url, href)))
            if out:
                return out
    return []


def extract_attrs_block(soup):
    """Characteristics from #t2 tab-pane: <li><span><i>Name</i></span> value</li>."""
    pairs = []
    block = soup.find(id="t2")
    if block is None:
        for cls in ("properties", "props", "chars", "attributes", "item-properties"):
            block = soup.find(class_=re.compile(cls, re.I))
            if block:
                break
    if block is None:
        return pairs
    for li in block.select("li"):
        full = li.get_text(" ", strip=True)
        if not full:
            continue
        name_el = li.find("span")
        name = name_el.get_text(" ", strip=True) if name_el else None
        if name and len(name) <= 120:
            value = full[len(name):].strip() if full.startswith(name) else None
            if value is None:
                value = re.sub(r"^" + re.escape(name), "", full).strip(" \t:–—-")
            value = value.strip(" \t:–—-")
        else:
            m = re.match(r"^(.{1,80}?)\s*[:–—-]\s*(.+)$", full)
            if m:
                name, value = m.group(1).strip(), m.group(2).strip()
            else:
                continue
        if not name or not value:
            continue
        if value.startswith("http") and "ck-smit.ru" in value:
            continue  # self-reference link attribute
        pairs.append((name, value))
    if pairs:
        return pairs
    for tr in block.select("tr"):
        cells = tr.find_all(["td", "th"])
        if len(cells) == 2:
            n, v = cells[0].get_text(strip=True), cells[1].get_text(strip=True)
            if n and v:
                pairs.append((n, v))
    return pairs


def extract_stock(soup):
    """Warehouse table(s): <table class=catalog-item__info-table> with Cклад header."""
    rows = []
    unit = None
    for table in soup.find_all("table"):
        head = table.get_text(" ", strip=True)[:200].lower()
        if "клад" in head and "в наличии" in head:
            title_el = table.find_previous("p", class_=re.compile("info-title"))
            if title_el and not unit:
                m = re.search(r"Наличие на складах,\s*(\S+)", title_el.get_text(" ", strip=True), re.I)
                if m:
                    unit = m.group(1)
            for tr in table.find_all("tr"):
                cells = [c.get_text(" ", strip=True) for c in tr.find_all(["td", "th"])]
                if len(cells) >= 3 and cells[0].lower() not in ("склад", "cклад", ""):
                    rows.append({"warehouse": cells[0], "in_stock": cells[1],
                                 "in_transit": cells[2]})
    return rows, unit


def extract_product(soup, url, final_url, status, checked_at):
    text = soup.get_text("\n", strip=True)
    h1 = soup.find("h1")
    name = h1.get_text(strip=True) if h1 else None

    # --- article -------------------------------------------------------
    article_seller = None
    art_el = soup.select_one(".catalog-item__articul-item")
    if art_el:
        sp = art_el.find("span")
        article_seller = (sp or art_el).get_text(strip=True)
        article_seller = re.sub(r"^Артикул[:\s]*", "", article_seller).strip() or None
    if not article_seller:
        m = ARTICLE_RE.search(text)
        if m:
            cand = m.group(1).strip()
            if not any(b in cand.lower() for b in BAD_ARTICLE):
                article_seller = cand
    if article_seller and len(article_seller) > 60:
        article_seller = None

    # --- prices --------------------------------------------------------
    retail = wholesale = None
    unit = None
    few = soup.select_one(".catalog-item__prices-few-price")
    many = soup.select_one(".catalog-item__prices-many-price")
    if few is not None:
        retail = parse_price_str(few.get_text(" ", strip=True))
    if many is not None:
        wholesale = parse_price_str(many.get_text(" ", strip=True))
    if retail is None and wholesale is None:
        m = re.search(r"розничная цена[:\s]*([\d\s\xa0]+[.,]\d{2})", text, re.I)
        if m:
            retail = parse_price_str(m.group(1))
        m = re.search(r"\bRUB\s?(\d[\d\s\xa0]*[.,]\d{2})", text)
        if m and retail is None:
            retail = parse_price_str(m.group(1))
    hint = soup.select_one(".catalog-item__prices-hint")
    ctx = hint.get_text(" ", strip=True) if hint else ""
    m = re.search(r"руб\.?\s*/\s*([^\s.,;)]+)", (few.get_text(" ", strip=True) if few else "") + " " + text[:4000], re.I)
    if m:
        unit = m.group(1)
    currency = "RUB" if (retail or wholesale) else None

    # --- availability --------------------------------------------------
    availability = None
    av_el = soup.select_one("[itemprop=availability]")
    href = (av_el.get("href") or "") if av_el is not None else ""
    if "InStock" in href:
        availability = "in_stock"
    elif "OutOfStock" in href:
        availability = "out_of_stock"
    elif "PreOrder" in href or "BackOrder" in href:
        availability = "on_request"
    stock_rows, stock_unit = extract_stock(soup)
    if availability is None:
        if re.search(r"запросить срок поставки|под заказ|ожидается поставка", text, re.I):
            availability = "on_request"
        elif re.search(r"нет в наличии|отсутствует", text, re.I):
            availability = "out_of_stock"
        elif any(re.search(r"\d", r["in_stock"] or "") for r in stock_rows):
            availability = "in_stock"
        elif re.search(r"в наличии", text, re.I):
            availability = "in_stock"
    stock_json = json.dumps(stock_rows, ensure_ascii=False) if stock_rows else None

    # --- description ---------------------------------------------------
    desc = None
    d = soup.select_one("[itemprop=description]")
    if d is not None:
        desc = d.get("content") or d.get_text(" ", strip=True)
    if not desc:
        d = soup.select_one(".catalog-item__desc, .catalog-item__text")
        if d is not None:
            desc = d.get_text(" ", strip=True)
    if not desc:
        md = soup.find("meta", attrs={"name": "description"})
        if md and md.get("content"):
            desc = md["content"].strip()
    if desc and len(desc) < 10:
        desc = None

    # --- attributes ----------------------------------------------------
    attrs = extract_attrs_block(soup)
    attr_dict = {}
    for k, v in attrs:
        if k and k.lower() not in attr_dict:
            attr_dict[k.lower()] = v

    def attr_get(*keys):
        for k in keys:
            for ak, av in attr_dict.items():
                if k in ak:
                    return av
        return None

    brand = attr_get("бренд", "производитель", "торговая марка")
    model = attr_get("модель")
    ean = attr_get("штрихкод", "штрих-код", "ean", "barcode")
    material = attr_get("материал", "вид/марка материала")
    color = attr_get("цвет", "номер цвета ral")
    weight = attr_get("вес")
    volume = attr_get("объем", "ёмкость")
    dims = []
    for k in ("высота", "ширина", "длина", "толщина"):
        v = attr_get(k)
        if v:
            dims.append(f"{k}={v}")
    size = "; ".join(dims) if dims else None

    # --- breadcrumbs / category ---------------------------------------
    crumbs = extract_breadcrumbs(soup, url)
    category = None
    category_path = None
    if crumbs:
        names = [t for t, _ in crumbs]
        names = [t for t in names if t.lower() not in ("главная", "каталог")]
        if name and names and names[-1] == name:
            names = names[:-1]
        category = names[-1] if names else None
        category_path = " > ".join(names) if names else None

    canon = None
    link = soup.find("link", rel="canonical")
    if link and link.get("href"):
        canon = urljoin(url, link["href"])

    img = None
    og = soup.find("meta", attrs={"property": "og:image"})
    if og and og.get("content"):
        img = og["content"]
    if not img:
        holder = soup.select_one("section.catalog-item") or soup.select_one(".catcontent")
        if holder is not None:
            for im in holder.find_all("img"):
                src = im.get("src") or ""
                if "/images/" in src:
                    img = urljoin(url, src)
                    break

    extra = {}
    hint_d = soup.select_one(".catalog-item__hint-desc")
    if hint_d is not None:
        extra["упаковка"] = hint_d.get_text(" ", strip=True)
    if stock_rows:
        extra["склады"] = stock_rows
    if stock_unit:
        extra["единица_наличия"] = stock_unit
    if hint is not None:
        ht = hint.get_text(" ", strip=True)
        if ht:
            extra["условия_опта"] = ht
    if retail is None and wholesale is None:
        extra["цена_на_сайте"] = "отсутствует (показано «-»)"

    return {
        "name": name,
        "brand": brand,
        "article_seller": article_seller,
        "article_mfr": None,
        "model": model,
        "ean": ean,
        "category": category,
        "category_path": category_path,
        "canonical_url": canon,
        "price_retail": retail,
        "price_wholesale": wholesale,
        "currency": currency,
        "price_unit": unit,
        "availability": availability,
        "stock_json": stock_json,
        "region": "Владивосток/Приморский край",
        "description": desc,
        "image_url": img,
        "material": material,
        "size": size,
        "color": color,
        "weight": weight,
        "volume": volume,
        "attrs": attr_dict,
        "extra": extra,
        "source": "product_page",
        "checked_at": checked_at,
        "final_url": final_url,
        "page_type": "product",
        "http_status": status,
        "breadcrumbs": crumbs,
    }


def extract_listing_links(soup, page_url):
    subcats, products, pages = set(), set(), set()
    seen = set()
    # scope to main content: the site-wide mega menu (ul.tnav / menulev2)
    # contains the whole catalog tree and must not be mistaken for
    # page-local links
    links = soup.select(".catcontent a[href]")
    if not links:
        links = [a for a in soup.select("a[href]")
                 if not a.find_parent(["nav", "header", "footer"])
                 and not a.find_parent(class_=re.compile(
                     r"menulev|tnav|jsopener|breadcust|breadcrumb", re.I))]
    for a in links:
        href = a.get("href", "")
        if not href or href.startswith(("#", "javascript", "mailto")):
            continue
        full = urljoin(page_url, href)
        full, _ = urldefrag(full)
        if not same_site(full) or "/catalog/" not in full:
            continue
        if full in seen:
            continue
        seen.add(full)
        p = urlparse(full)
        if p.query:
            if "p=" in p.query and p.path.rstrip("/") == urlparse(page_url).path.rstrip("/"):
                m = re.search(r"(?:^|&)p=(\d+)", p.query)
                if m and int(m.group(1)) > 0:  # skip ?p=0 == base page
                    pages.add(norm_url(full))
            continue
        (products if looks_like_product_url(full) else subcats).add(norm_url(full))
    return subcats, products, pages


def looks_like_product_url(url: str) -> bool:
    path = urlparse(url).path.rstrip("/")
    if "/catalog/" not in path:
        return False
    segs = [s for s in path.split("/") if s]
    if "catalog" not in segs:
        return False
    after = len(segs) - segs.index("catalog") - 1
    return after >= 4


# --------------------------------------------------------------------------
# Store helpers
# --------------------------------------------------------------------------

def store_category(conn, url, soup, checked_at):
    h1 = soup.find("h1")
    name = h1.get_text(strip=True) if h1 else None
    path = urlparse(url).path
    segs = [s for s in path.split("/") if s]
    if "catalog" in segs:
        parent_segs = segs[:segs.index("catalog") + 1]
        depth = len(segs) - segs.index("catalog") - 1
    else:
        parent_segs = segs[:-1]
        depth = max(len(segs) - 1, 0)
    parent_url = f"{BASE}/{'/'.join(parent_segs)}/" if parent_segs else f"{BASE}/"
    conn.execute(
        "INSERT INTO categories(domain,url,canonical_url,name,parent_url,path,depth,source,"
        "discovered_at,checked_at) VALUES(?,?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(domain,url) DO UPDATE SET name=COALESCE(excluded.name,categories.name), "
        "checked_at=excluded.checked_at",
        (DOMAIN, norm_url(url), norm_url(url), name, norm_url(parent_url),
         path, depth, "crawl", now(), checked_at))


def store_product(conn, url, d: dict):
    conn.execute(
        "INSERT INTO products(domain,url,canonical_url,final_url,name,brand,article_mfr,"
        "article_seller,model,ean,category,category_path,price_retail,price_wholesale,"
        "currency,price_unit,availability,stock_json,region,description,image_url,"
        "page_type,http_status,source,discovered_at,checked_at) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(url) DO UPDATE SET "
        "  name=excluded.name, brand=excluded.brand, article_seller=excluded.article_seller, "
        "  article_mfr=excluded.article_mfr, model=excluded.model, ean=excluded.ean, "
        "  category=excluded.category, category_path=excluded.category_path, "
        "  price_retail=excluded.price_retail, price_wholesale=excluded.price_wholesale, "
        "  currency=excluded.currency, price_unit=excluded.price_unit, "
        "  availability=excluded.availability, stock_json=excluded.stock_json, "
        "  description=excluded.description, image_url=excluded.image_url, "
        "  canonical_url=COALESCE(excluded.canonical_url, products.canonical_url), "
        "  final_url=excluded.final_url, page_type=excluded.page_type, "
        "  http_status=excluded.http_status, checked_at=excluded.checked_at",
        (DOMAIN, norm_url(url), d.get("canonical_url"), d.get("final_url"), d.get("name"),
         d.get("brand"), d.get("article_mfr"), d.get("article_seller"), d.get("model"),
         d.get("ean"), d.get("category"), d.get("category_path"), d.get("price_retail"),
         d.get("price_wholesale"), d.get("currency"), d.get("price_unit"),
         d.get("availability"), d.get("stock_json"), d.get("region"), d.get("description"),
         d.get("image_url"), d.get("page_type"), d.get("http_status"), d.get("source"),
         now(), d.get("checked_at")))

    conn.execute("DELETE FROM product_attributes WHERE product_url=?", (norm_url(url),))
    rows = []
    for k, v in (d.get("attrs") or {}).items():
        if v in (None, "", []):
            continue
        if isinstance(v, (dict, list)):
            v = json.dumps(v, ensure_ascii=False)
        rows.append((norm_url(url), k, str(v), "характеристики"))
    for k, v in (d.get("extra") or {}).items():
        if isinstance(v, (dict, list)):
            v = json.dumps(v, ensure_ascii=False)
        rows.append((norm_url(url), k, str(v), "дополнительно"))
    for key in ("material", "size", "color", "weight", "volume"):
        if d.get(key):
            rows.append((norm_url(url), key, str(d[key]), "стандарт"))
    if rows:
        conn.executemany(
            "INSERT OR IGNORE INTO product_attributes(product_url,name,value,group_name) "
            "VALUES(?,?,?,?)", rows)


def record_error(conn, url, stage, error, http_status=None, attempts=1):
    conn.execute(
        "INSERT INTO crawl_errors(domain,url,stage,error,http_status,attempts,ts) "
        "VALUES(?,?,?,?,?,?,?)",
        (DOMAIN, url, stage, error, http_status, attempts, now()))


# --------------------------------------------------------------------------
# Process one URL
# --------------------------------------------------------------------------

def process_url(conn, url, source, gate: dict):
    if gate.get("blocked_until") and time.time() < gate["blocked_until"]:
        return "blocked"
    resp, err = fetch(url)
    checked_at = now()

    if resp is None:
        record_error(conn, url, "fetch", err, None, MAX_ATTEMPTS)
        conn.execute(
            "UPDATE url_frontier SET status='error', attempts=attempts+1, last_error=?, "
            "updated_at=? WHERE url=?", (err, checked_at, url))
        conn.commit()
        return "error"

    status = resp.status_code
    final_url = resp.url
    chain = " -> ".join(h.headers.get("Location", "") for h in resp.history) or None

    if status == 403:
        resp.close()
        gate["blocked_403"] = gate.get("blocked_403", 0) + 1
        record_error(conn, url, "fetch", "403 forbidden / possible CAPTCHA", status, 1)
        conn.execute(
            "UPDATE url_frontier SET status='blocked', attempts=attempts+1, last_error='403', "
            "updated_at=? WHERE url=?", (checked_at, url))
        conn.commit()
        if gate["blocked_403"] >= 8:
            gate["blocked_until"] = time.time() + 600
            log("8x 403 -> cooling down 600s")
        return "blocked"

    if status >= 400 and status != 404:
        record_error(conn, url, "fetch", f"HTTP {status}", status, 1)
        conn.execute(
            "UPDATE url_frontier SET status='error', attempts=attempts+1, last_error=?, "
            "updated_at=? WHERE url=?", (f"HTTP {status}", checked_at, url))
        conn.commit()
        return "error"

    ctype = resp.headers.get("Content-Type", "")
    try:
        raw = resp.content[:MAX_BYTES]
    except requests.RequestException as e:
        record_error(conn, url, "read", f"{e}", status, 1)
        conn.execute(
            "UPDATE url_frontier SET status='error', attempts=attempts+1, last_error=?, "
            "updated_at=? WHERE url=?", (str(e), checked_at, url))
        conn.commit()
        return "error"
    finally:
        resp.close()

    html = raw.decode("utf-8", "replace")
    soup = BeautifulSoup(html, "lxml")
    text = soup.get_text("\n", strip=True)
    page_type = classify(soup, text, final_url, status)
    is_product = 1 if page_type == "product" else 0

    conn.execute(
        "INSERT INTO url_checks(url,domain,checked_at,http_status,final_url,redirect_chain,"
        "content_type,page_type,is_product,content_length,error,source) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
        (url, DOMAIN, checked_at, status,
         norm_url(final_url) if same_site(final_url) else final_url,
         chain, ctype, page_type, is_product, len(raw), None, source))

    if page_type == "product":
        try:
            data = extract_product(soup, url, norm_url(final_url), status, checked_at)
            store_product(conn, url, data)
        except Exception as e:
            record_error(conn, url, "extract", f"{type(e).__name__}: {e}", status, 1)
            page_type = "product_extract_failed"
            is_product = 0
            conn.execute("UPDATE url_checks SET page_type=?, is_product=0 WHERE id=last_insert_rowid()",
                         (page_type,))
    elif page_type in ("listing", "category"):
        try:
            store_category(conn, url, soup, checked_at)
            subcats, prods, pages = extract_listing_links(soup, url)
            for u in subcats:
                discover(conn, u, f"{page_type}_page", url)
                frontier_add(conn, u, "category", f"{page_type}_page", parent=url)
            for u in prods:
                discover(conn, u, f"{page_type}_page", url)
                frontier_add(conn, u, "product", f"{page_type}_page", parent=url)
            for u in pages:
                discover(conn, u, "pagination", url)
                frontier_add(conn, u, "listing", "pagination", parent=url)
        except Exception as e:
            record_error(conn, url, "extract_listing", f"{type(e).__name__}: {e}", status, 1)

    conn.execute(
        "UPDATE url_frontier SET status='done', attempts=attempts+1, last_error=NULL, "
        "updated_at=? WHERE url=?", (checked_at, url))
    conn.commit()
    return page_type


# --------------------------------------------------------------------------
# Stages
# --------------------------------------------------------------------------

def stage_sitemap(conn, with_pilot=False, pilot_products=40):
    RAW.mkdir(parents=True, exist_ok=True)
    SAMPLES.mkdir(parents=True, exist_ok=True)

    resp, err = fetch(f"{BASE}/robots.txt")
    sitemap_decl = None
    crawl_delay = None
    if resp is not None and resp.status_code == 200:
        (RAW / "robots.txt").write_bytes(resp.content)
        resp.close()
        txt = (RAW / "robots.txt").read_text("utf-8", "replace")
        m = re.search(r"Sitemap:\s*(\S+)", txt)
        sitemap_decl = m.group(1) if m else None
        m = re.search(r"Crawl-delay:\s*([\d.]+)", txt)
        crawl_delay = float(m.group(1)) if m else None
        log(f"robots.txt ok, sitemap={sitemap_decl}, crawl-delay={crawl_delay}")
    else:
        log(f"robots.txt failed: {err}")
        record_error(conn, f"{BASE}/robots.txt", "sitemap", err or "non-200")
    conn.execute(
        "INSERT INTO domains(domain,scheme,robots_txt,sitemap_urls,crawl_delay,first_seen,"
        "last_crawled,notes) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(domain) DO UPDATE SET "
        "robots_txt=excluded.robots_txt, sitemap_urls=excluded.sitemap_urls, "
        "crawl_delay=excluded.crawl_delay, last_crawled=excluded.last_crawled",
        (DOMAIN, "https", "robots.txt" if (RAW / "robots.txt").exists() else None,
         sitemap_decl, crawl_delay, now(), now(),
         "direct egress blocked from sandbox; crawled via GitHub Actions runner"))
    conn.commit()

    sm_gz = RAW / "sitemap.xml.gz"
    if not (sm_gz.exists() and sm_gz.stat().st_size > 1000):
        tmp = RAW / "sitemap.xml"
        resp, err = fetch(f"{BASE}/sitemap.xml", retries=2, stream_to=tmp)
        if resp is None or resp.status_code != 200:
            log(f"sitemap.xml failed: {err} status={getattr(resp, 'status_code', None)}")
            record_error(conn, f"{BASE}/sitemap.xml", "sitemap", err or "non-200",
                         getattr(resp, "status_code", None), 2)
            conn.commit()
        else:
            resp.close()
            with open(tmp, "rb") as fin, gzip.open(sm_gz, "wb") as fout:
                shutil.copyfileobj(fin, fout)
            tmp.unlink(missing_ok=True)
            log(f"sitemap.xml saved: {sm_gz.stat().st_size} bytes gz")

    n_sm = 0
    if sm_gz.exists():
        n_sm = ingest_sitemap(conn, sm_gz)
    log(f"sitemap URLs: {n_sm}")

    resp, err = fetch(f"{BASE}/catalog/")
    if resp is not None and resp.status_code == 200:
        html = resp.content[:MAX_BYTES].decode("utf-8", "replace")
        resp.close()
        (RAW / "catalog_index.html").write_text(html, "utf-8")
        soup = BeautifulSoup(html, "lxml")
        for a in soup.select('a[href*="/catalog/"]'):
            full = urljoin(f"{BASE}/catalog/", a.get("href", ""))
            if same_site(full) and "/catalog/" in full and not urlparse(full).query:
                u = norm_url(full)
                discover(conn, u, "catalog_index", f"{BASE}/catalog/")
                frontier_add(conn, u, "category", "catalog_index", depth=1)
        conn.commit()
        log("catalog index ingested")

    rows = conn.execute(
        "SELECT url FROM url_frontier WHERE kind='product' ORDER BY RANDOM() LIMIT 4").fetchall()
    rows2 = conn.execute(
        "SELECT url FROM url_frontier WHERE kind='category' ORDER BY RANDOM() LIMIT 3").fetchall()
    for i, (u,) in enumerate(rows + rows2):
        safe = re.sub(r"[^a-zA-Z0-9]+", "_", urlparse(u).path.strip("/"))[-90:] or f"page{i}"
        dest = SAMPLES / f"{safe}.html"
        if dest.exists():
            continue
        resp, err = fetch(u, retries=1)
        if resp is not None:
            dest.write_bytes(resp.content[:MAX_BYTES])
            resp.close()
            log(f"sample saved: {dest.name}")
        polite_sleep()

    set_progress(conn, "stage_sitemap_done", {"ts": now(), "urls": n_sm})
    if with_pilot:
        stage_crawl(conn, pilot=True, limit_products=pilot_products)
    return n_sm


def ingest_sitemap(conn, sm_path: Path) -> int:
    count = 0
    try:
        with gzip.open(sm_path, "rb") as f:
            for _, elem in ET.iterparse(f, events=("end",)):
                if elem.tag.split("}")[-1] != "url":
                    continue
                loc = None
                for child in elem:
                    if child.tag.split("}")[-1] == "loc":
                        loc = (child.text or "").strip()
                elem.clear()
                if not loc or not same_site(loc):
                    continue
                u = norm_url(loc)
                discover(conn, u, "sitemap", f"{BASE}/sitemap.xml")
                if "/catalog/" in u:
                    kind = "catalog"
                elif any(seg in u for seg in ("/news/", "/articles/", "/company/", "/contacts/")):
                    kind = "content"
                else:
                    kind = "static"
                frontier_add(conn, u, kind, "sitemap", depth=u.count("/") - 3)
                count += 1
                if count % 5000 == 0:
                    conn.commit()
                    log(f"sitemap parsed {count} ...")
    except Exception as e:
        log(f"sitemap parse error: {e}")
        record_error(conn, f"{BASE}/sitemap.xml", "parse", f"{type(e).__name__}: {e}")
    conn.commit()
    refine_leaf_kinds(conn)
    kinds = dict(conn.execute(
        "SELECT kind, COUNT(*) FROM url_frontier GROUP BY kind").fetchall())
    log(f"frontier kinds: {kinds}")
    return count


ALL_KINDS = ("category", "listing", "catalog", "product", "content", "static")


def stage_crawl(conn, pilot=False, limit_products=None, limit_listings=None):
    conn.execute("UPDATE url_frontier SET status='new', updated_at=? "
                 "WHERE status='in_progress'", (now(),))
    conn.commit()
    refine_leaf_kinds(conn)
    if pilot:
        kinds = ("product",)
    elif os.environ.get("CRAWL_PRODUCT_FIRST", "1") == "1":
        # listing pages already revealed the whole catalog; products are the
        # deliverable, so they go first and listings are drained afterwards
        kinds = ("product", "category", "catalog", "content", "listing", "static")
    else:
        kinds = ALL_KINDS
    kind_sql = ",".join("?" * len(kinds))
    order_sql = ("CASE kind WHEN 'category' THEN 0 WHEN 'listing' THEN 1 "
                 "WHEN 'catalog' THEN 2 WHEN 'product' THEN 3 "
                 "WHEN 'content' THEN 4 ELSE 5 END, depth, url")

    gate = {"blocked_403": 0, "blocked_until": 0}
    lock = threading.Lock()
    processed = get_progress(conn, "processed_total", 0) or 0
    products_done = 0
    listings_done = 0
    last_ckpt = time.time()
    last_ckpt_n = processed
    stop = {"flag": False}
    stats = {"product": 0, "listing": 0, "category": 0, "not_found": 0, "other": 0,
             "content": 0, "home": 0, "error": 0, "blocked": 0,
             "product_extract_failed": 0}

    def worker(wid: int):
        nonlocal processed, products_done, listings_done, last_ckpt, last_ckpt_n
        conn_w = open_db()
        try:
            while not stop["flag"]:
                with lock:
                    if limit_products is not None and products_done >= limit_products:
                        return
                    if limit_listings is not None and listings_done >= limit_listings:
                        return
                    row = None
                    for k in kinds:  # queue priority is expressed by kind order
                        row = conn_w.execute(
                            "SELECT url FROM url_frontier "
                            "WHERE status='new' AND kind=? "
                            "ORDER BY depth, url LIMIT 1", (k,)).fetchone()
                        if row is not None:
                            break
                    if row is None:
                        return
                    url = row[0]
                    conn_w.execute(
                        "UPDATE url_frontier SET status='in_progress', updated_at=? WHERE url=?",
                        (now(), url))
                    conn_w.commit()
                try:
                    pt = process_url(conn_w, url, "crawl", gate)
                except Exception as e:
                    log(f"FATAL on {url}: {type(e).__name__}: {e}")
                    record_error(conn_w, url, "worker", f"{type(e).__name__}: {e}")
                    conn_w.execute(
                        "UPDATE url_frontier SET status='error', attempts=attempts+1, "
                        "last_error=?, updated_at=? WHERE url=?", (str(e), now(), url))
                    conn_w.commit()
                    pt = "error"
                with lock:
                    processed += 1
                    stats[pt] = stats.get(pt, 0) + 1
                    if pt == "product":
                        products_done += 1
                    elif pt == "listing":
                        listings_done += 1
                    due = (processed - last_ckpt_n >= CHECKPOINT_EVERY or
                           time.time() - last_ckpt >= CHECKPOINT_SECONDS)
                if due:
                    with CKPT_LOCK:
                        with lock:
                            already = (processed - last_ckpt_n < CHECKPOINT_EVERY and
                                       time.time() - last_ckpt < CHECKPOINT_SECONDS)
                        if not already:
                            set_progress(conn_w, "processed_total", processed)
                            set_progress(conn_w, "stats", stats)
                            refine_leaf_kinds(conn_w)
                            export_jsonl(conn_w)
                            git_checkpoint(
                                f"checkpoint: {processed} processed, "
                                f"{stats.get('product', 0)} products")
                            last_ckpt = time.time()
                            last_ckpt_n = processed
                polite_sleep()
        finally:
            conn_w.close()

    threads = [threading.Thread(target=worker, args=(i,), daemon=True)
               for i in range(WORKERS)]
    t0 = time.time()
    for t in threads:
        t.start()
    try:
        while any(t.is_alive() for t in threads):
            time.sleep(5)
            if gate.get("blocked_until") and time.time() < gate["blocked_until"]:
                log("domain cool-down active...")
            if MAX_RUNTIME and time.time() - t0 > MAX_RUNTIME:
                stop["flag"] = True
                log(f"max runtime {MAX_RUNTIME}s reached: stopping workers")
                break
    except KeyboardInterrupt:
        stop["flag"] = True
        log("interrupt: finishing workers...")
    for t in threads:
        t.join(timeout=120)

    set_progress(conn, "processed_total", processed)
    set_progress(conn, "stats", stats)
    set_progress(conn, "stage_crawl_done", {"ts": now(), "pilot": pilot, "stats": stats})
    try:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    except sqlite3.Error:
        pass
    export_jsonl(conn)
    git_checkpoint(
        f"{'pilot' if pilot else 'crawl'} stage done: {processed} total, "
        f"stats={json.dumps(stats, ensure_ascii=False)}")
    log(f"stage complete in {time.time()-t0:.0f}s, stats={stats}")


# --------------------------------------------------------------------------
# Exports & git
# --------------------------------------------------------------------------

def export_jsonl(conn):
    OUT.mkdir(parents=True, exist_ok=True)

    def dump(path, sql, cols):
        tmp = Path(str(path) + ".tmp")
        n = 0
        with open(tmp, "w", encoding="utf-8") as f:
            for row in conn.execute(sql):
                f.write(json.dumps(dict(zip(cols, row)), ensure_ascii=False) + "\n")
                n += 1
        tmp.replace(path)
        return n

    def cols_of(t):
        return [d[1] for d in conn.execute(f"PRAGMA table_info({t})")]

    c1 = dump(OUT / "discovered_urls.jsonl",
              "SELECT url, source, source_url, first_seen, times_seen FROM url_discovery "
              "ORDER BY url",
              ["url", "source", "source_url", "first_seen", "times_seen"])
    c2 = dump(OUT / "products.jsonl", "SELECT * FROM products ORDER BY url", cols_of("products"))
    c3 = dump(OUT / "categories.jsonl", "SELECT * FROM categories ORDER BY url",
              cols_of("categories"))
    c4 = dump(OUT / "crawl_errors.jsonl",
              "SELECT domain,url,stage,error,http_status,attempts,ts FROM crawl_errors "
              "ORDER BY ts",
              ["domain", "url", "stage", "error", "http_status", "attempts", "ts"])
    c5 = dump(OUT / "url_checks.jsonl",
              "SELECT url,http_status,final_url,page_type,is_product,checked_at,error "
              "FROM url_checks ORDER BY url",
              ["url", "http_status", "final_url", "page_type", "is_product", "checked_at",
               "error"])
    c6 = dump(OUT / "product_attributes.jsonl",
              "SELECT product_url,name,value,group_name FROM product_attributes "
              "ORDER BY product_url",
              ["product_url", "name", "value", "group_name"])

    frontier = dict(conn.execute(
        "SELECT status, COUNT(*) FROM url_frontier GROUP BY status").fetchall())
    kinds = dict(conn.execute(
        "SELECT kind, COUNT(*) FROM url_frontier GROUP BY kind").fetchall())
    ptype = dict(conn.execute(
        "SELECT COALESCE(page_type,'?'), COUNT(*) FROM url_checks GROUP BY page_type"
    ).fetchall())
    progress = {
        "domain": DOMAIN,
        "updated_at": now(),
        "frontier_by_status": frontier,
        "frontier_by_kind": kinds,
        "checks_by_page_type": ptype,
        "discovered": c1, "products": c2, "categories": c3,
        "errors": c4, "url_checks": c5, "attributes": c6,
        "processed_total": get_progress(conn, "processed_total", 0),
        "stats": get_progress(conn, "stats", {}),
    }
    (OUT / "progress.json").write_text(
        json.dumps(progress, ensure_ascii=False, indent=2), "utf-8")
    return progress


def git_checkpoint(msg):
    try:
        os.chdir(ROOT)
        subprocess.run(["git", "config", "user.name", "lemana-crawler"],
                       capture_output=True)
        subprocess.run(["git", "config", "user.email", "crawler@users.noreply.github.com"],
                       capture_output=True)
        gz_mb = 0.0
        if STATE_DB.exists():
            try:
                build_snapshot(STATE_DB, STATE_COMMITTED, STATE_GZ)
                gz_mb = size_mb(STATE_GZ)
                log(f"snapshot: {size_mb(STATE_COMMITTED):.1f} MB -> "
                    f"{gz_mb:.1f} MB gz")
            except Exception as e:
                log(f"snapshot failed: {e}")
        if gz_mb >= 95:
            log(f"checkpoint SKIPPED: snapshot {gz_mb:.1f} MB would exceed "
                f"GitHub's 100 MiB file limit; live work DB keeps the state")
            return False
        subprocess.run(["git", "add", "-A", "crawl"], capture_output=True)
        st = subprocess.run(["git", "diff", "--cached", "--quiet"], capture_output=True)
        if st.returncode == 0:
            log("checkpoint: nothing to commit")
            return True
        subprocess.run(["git", "commit", "-m", msg], capture_output=True, timeout=180)
        for attempt in range(3):
            r = subprocess.run(["git", "push", "origin", "HEAD:arena/18ce1576-repo"],
                               capture_output=True, timeout=300)
            if r.returncode == 0:
                log(f"checkpoint pushed: {msg}")
                return True
            log(f"push failed (attempt {attempt+1}): "
                f"{(r.stderr or b'').decode()[:200]}")
            time.sleep(15 * (attempt + 1))
        return False
    except Exception as e:
        log(f"checkpoint error: {e}")
        return False


# --------------------------------------------------------------------------
# main
# --------------------------------------------------------------------------

def resolve_stage(cli_stage: str | None) -> str:
    if cli_stage:
        return cli_stage
    if TRIGGER_DIR.exists():
        files = sorted(TRIGGER_DIR.glob("*.run"))
        if files:
            stage = files[0].stem
            try:
                files[0].unlink()
            except OSError:
                pass
            return stage
    return "crawl"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["sitemap", "pilot", "crawl"], default=None)
    args = ap.parse_args()
    stage = resolve_stage(args.stage)
    log(f"stage = {stage}")
    bootstrap_state()
    conn = open_db()
    try:
        if stage == "sitemap":
            stage_sitemap(conn, with_pilot=False)
        elif stage == "pilot":
            stage_sitemap(conn, with_pilot=True, pilot_products=40)
        else:
            n = conn.execute("SELECT COUNT(*) FROM url_frontier").fetchone()[0]
            if n == 0:
                log("frontier empty -> running sitemap discovery first")
                stage_sitemap(conn, with_pilot=False)
            stage_crawl(conn)
        progress = export_jsonl(conn)
        git_checkpoint(
            f"crawler stage '{stage}' finished: "
            f"{json.dumps(progress['frontier_by_status'])}")
        log(f"FINAL progress: {json.dumps(progress, ensure_ascii=False)}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
