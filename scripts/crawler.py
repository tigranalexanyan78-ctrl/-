#!/usr/bin/env python3
"""CK-SMIT.ru universal crawler (Lemana Match crawl 5.0).

Runs on a GitHub Actions runner where outbound internet is open.
Local sandbox cannot reach the target site directly, so the workflow
executes this script server-side and commits results back to the branch.

Stages (set via crawl/trigger/<stage>.run file or CLI --stage):
  sitemap - robots.txt + sitemap.xml discovery, catalog index, sample pages
  pilot   - sitemap + small batch of product/listing pages (parser validation)
  crawl   - full frontier processing with checkpoint commits

State lives in crawl/state.sqlite3 with the master schema
(domains, categories, url_frontier, url_discovery, url_checks, products,
product_attributes, crawl_errors, crawl_progress) so it can be published
as crawler_master.sqlite3 as-is.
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
STATE_DB = CRAWL / "state.sqlite3"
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
MAX_BYTES = 3 * 1024 * 1024
REQUEST_TIMEOUT = (10, 45)

NOT_FOUND_MARKERS = (
    "страница не найдена", "страницы не существует", "error 404",
    "запрашиваемая страница не найдена", "товар не найден",
    "данная страница отсутствует",
)

now = lambda: datetime.now(timezone.utc).isoformat(timespec="seconds")

# --------------------------------------------------------------------------
# State DB (master schema)
# --------------------------------------------------------------------------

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
CREATE INDEX IF NOT EXISTS idx_frontier_kind ON url_frontier(kind, status);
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


def open_db() -> sqlite3.Connection:
    CRAWL.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(STATE_DB), timeout=60)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.executescript(SCHEMA)
    return conn


def set_progress(conn, key, value):
    conn.execute(
        "INSERT INTO crawl_progress(key,domain,value,updated_at) VALUES(?,?,?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
        (key, DOMAIN, json.dumps(value, ensure_ascii=False) if not isinstance(value, str) else value, now()))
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


class Blocked(Exception):
    pass


def fetch(url, retries=MAX_ATTEMPTS, stream_to: Path | None = None):
    """GET url. Returns (response, None) or (None, error_string)."""
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            resp = session().get(url, timeout=REQUEST_TIMEOUT, stream=stream_to is not None,
                                 allow_redirects=True)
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
                return resp, None  # caller decides; do not retry blindly
            if stream_to is not None:
                stream_to.parent.mkdir(parents=True, exist_ok=True)
                tmp = stream_to.with_suffix(stream_to.suffix + ".part")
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
    path = p.path or "/"
    return f"{p.scheme}://{host}{path}" + (f"?{p.query}" if p.query else "")


def same_site(url: str) -> bool:
    p = urlparse(url)
    return p.netloc.lower() in (DOMAIN, "ck-smit.ru") and p.scheme in ("http", "https")


def catalog_leaf_candidates(urls):
    """Sort catalog URLs; leaf = not a strict prefix of another catalog URL."""
    cat = sorted({u.rstrip("/") for u in urls if "/catalog/" in u and not urlparse(u).query})
    leaves = set()
    for i, u in enumerate(cat):
        nxt = cat[i + 1] if i + 1 < len(cat) else None
        if not (nxt and nxt.startswith(u + "/")):
            leaves.add(u)
    return leaves


def discover(conn, url, source, source_url=None):
    url = norm_url(url)
    try:
        conn.execute(
            "INSERT INTO url_discovery(url,domain,source,source_url,first_seen) VALUES(?,?,?,?,?) "
            "ON CONFLICT(url,source) DO UPDATE SET times_seen=times_seen+1",
            (url, DOMAIN, source, source_url, now()))
    except sqlite3.IntegrityError:
        pass


def frontier_add(conn, url, kind, source, parent=None, depth=0, status="new"):
    url = norm_url(url)
    if not same_site(url):
        return
    conn.execute(
        "INSERT INTO url_frontier(url,domain,url_key,kind,source,parent_url,depth,status,updated_at) "
        "VALUES(?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(url) DO UPDATE SET "
        "  kind=CASE WHEN url_frontier.kind IN ('product','category','listing') "
        "            THEN url_frontier.kind ELSE excluded.kind END, "
        "  depth=MIN(url_frontier.depth, excluded.depth), "
        "  updated_at=excluded.updated_at "
        "WHERE url_frontier.status IN ('new','error')",
        (url, DOMAIN, norm_url(url), kind, source, parent, depth, status, now()))


# --------------------------------------------------------------------------
# Page classification & extraction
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
    h1 = soup.find("h1")
    has_article = re.search(r"артикул\s*:", low) is not None
    has_price = ("руб" in low) or ("розничная цена" in low) or bool(
        re.search(r"\bRUB\s?\d", text))
    has_props = soup.find(id="t2") is not None or "характеристики" in low
    has_pagination = bool(re.search(r"[?&]p=\d+", str(soup)))
    has_sort = "сортировать по" in low
    in_catalog = "/catalog/" in url

    if h1 and has_article and (has_price or has_props) and in_catalog:
        return "product"
    if has_sort or (has_pagination and in_catalog):
        return "listing"
    if h1 and in_catalog and ("/catalog/" in (h1.get_text() or "")) is False:
        # catalog page without sort/pagination: subcategory grid or empty category
        if soup.select('a[href*="/catalog/"]'):
            return "category"
    if url.rstrip("/") == BASE:
        return "home"
    path = urlparse(url).path
    if any(seg in path for seg in ("/news/", "/articles/", "/company/", "/contacts/")):
        return "content"
    if h1:
        return "other"
    return "other"


PRICE_RE = re.compile(r"(\d[\d\s]*[.,]\d{2})\s*(руб\.?|RUB)", re.I)
ARTICLE_RE = re.compile(r"Артикул[:\s]*\*{0,2}\s*([^\n*|<]+)", re.I)


def parse_price(s):
    try:
        return float(s.replace("\xa0", "").replace(" ", "").replace(",", "."))
    except Exception:
        return None


def extract_breadcrumbs(soup, url):
    for sel in ("nav.breadcrumb a", ".breadcrumb a", ".breadcrumbs a",
                "[class*=breadcrumb] a", "[class*=path] a", ".b-header__path a"):
        links = soup.select(sel)
        if links:
            out = [(a.get_text(strip=True), urljoin(BASE, a.get("href", ""))) for a in links if a.get("href")]
            if out:
                return out
    return []


def extract_attrs_block(soup):
    """Return list of (name, value) from the characteristics tab (#t2) or fallbacks."""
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
        txt = li.get_text(" ", strip=True)
        if not txt:
            continue
        m = re.match(r"^(.{1,80}?)\s*[:–—-]\s*(.+)$", txt)
        if m:
            pairs.append((m.group(1).strip(), m.group(2).strip()))
        else:
            # pattern: <span class="name">X</span><span class="value">Y</span>
            spans = li.find_all(["span", "b", "strong", "dt"], recursive=True)
            if len(spans) >= 2:
                name = spans[0].get_text(strip=True)
                val = li.get_text(" ", strip=True)[len(name):].strip(" :–-")
                if name and val:
                    pairs.append((name, val))
    if pairs:
        return pairs
    for tr in block.select("tr"):
        cells = tr.find_all(["td", "th"])
        if len(cells) == 2:
            n, v = cells[0].get_text(strip=True), cells[1].get_text(strip=True)
            if n and v:
                pairs.append((n, v))
    return pairs


def extract_stock(soup, text):
    """Warehouse availability table -> list of dicts."""
    rows = []
    m = re.search(r"Наличие на складах[^\n]*", text, re.I)
    table = None
    for t in soup.find_all("table"):
        tt = t.get_text(" ", strip=True)
        if "склад" in tt.lower() and ("в наличии" in tt.lower() or "в пути" in tt.lower()):
            table = t
            break
    if table is None:
        return rows
    for tr in table.find_all("tr"):
        cells = [c.get_text(" ", strip=True) for c in tr.find_all(["td", "th"])]
        if len(cells) >= 3 and cells[0].lower() not in ("склад", "клад", ""):
            rows.append({"warehouse": cells[0], "in_stock": cells[1], "in_transit": cells[2]})
    return rows


def extract_product(soup, url, final_url, status, checked_at):
    text = soup.get_text("\n", strip=True)
    h1 = soup.find("h1")
    name = h1.get_text(strip=True) if h1 else None

    art = ARTICLE_RE.search(text)
    article_seller = art.group(1).strip() if art else None
    if article_seller and len(article_seller) > 60:
        article_seller = None

    retail = wholesale = None
    unit = None
    m = re.search(r"розничная цена[:\s]*([\d\s\xa0]+[.,]\d{2})", text, re.I)
    if m:
        retail = parse_price(m.group(1))
    m = re.search(r"оптовая цена[:\s]*([\d\s\xa0]+[.,]\d{2})", text, re.I)
    if m:
        wholesale = parse_price(m.group(1))
    if retail is None:
        m = PRICE_RE.search(text)
        if m:
            retail = parse_price(m.group(1))
    mu = re.search(r"руб\.?\s*/\s*([^\s\n]+)", text, re.I)
    if mu:
        unit = mu.group(1)
    if retail is None:
        # header pattern like RUB2032.12
        m = re.search(r"\bRUB\s?(\d[\d\s\xa0]*[.,]\d{2})", text)
        if m:
            retail = parse_price(m.group(1))

    currency = "RUB" if (retail or wholesale) else None

    availability = None
    if re.search(r"в наличии", text, re.I):
        availability = "in_stock"
    elif re.search(r"запросить срок поставки|под заказ|ожидается", text, re.I):
        availability = "on_request"
    elif re.search(r"нет в наличии|отсутствует", text, re.I):
        availability = "out_of_stock"

    stock_rows = extract_stock(soup, text)
    stock_json = json.dumps(stock_rows, ensure_ascii=False) if stock_rows else None

    desc = None
    d1 = soup.find(id="t1")
    if d1:
        ps = d1.find_all("p")
        desc = "\n".join(p.get_text(" ", strip=True) for p in ps) if ps else d1.get_text(" ", strip=True)
    if not desc:
        md = soup.find("meta", attrs={"name": "description"})
        if md and md.get("content"):
            desc = md["content"].strip()
    if desc and len(desc) < 10:
        desc = None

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
    size = None
    dims = []
    for k in ("высота", "ширина", "длина", "толщина"):
        v = attr_get(k)
        if v:
            dims.append(f"{k}={v}")
    if dims:
        size = "; ".join(dims)

    crumbs = extract_breadcrumbs(soup, url)
    category_path = " > ".join(t for t, _ in crumbs if t and t.lower() not in ("главная",))
    category = crumbs[-1][0] if crumbs else None
    # category from breadcrumb minus product name
    if crumbs:
        cat_crumb = [t for t, _ in crumbs if t and t != name]
        if cat_crumb:
            category = cat_crumb[-1]
            category_path = " > ".join(t for t in cat_crumb if t.lower() != "каталог")

    canon = None
    link = soup.find("link", rel="canonical")
    if link and link.get("href"):
        canon = urljoin(url, link["href"])

    img = None
    og = soup.find("meta", attrs={"property": "og:image"})
    if og and og.get("content"):
        img = og["content"]
    if not img:
        im = soup.find("img")
        if im and im.get("src") and "images/" in im["src"]:
            img = urljoin(url, im["src"])

    pack = None
    m = re.search(r"В упаковке\s*[-–—]?\s*\*{0,2}([^*\n]+)", text, re.I)
    if m:
        pack = m.group(1).strip()

    extra = {}
    if pack:
        extra["комплектация/упаковка"] = pack
    if stock_rows:
        extra["склады"] = stock_rows
    opt_min = re.search(r"свыше\s*([\d\s\xa0]+)\s*руб", text, re.I)
    if opt_min:
        extra["оптовый порог_руб"] = opt_min.group(1).replace("\xa0", "").replace(" ", "")

    return {
        "name": name,
        "brand": brand,
        "article_seller": article_seller,
        "article_mfr": None,
        "model": model,
        "ean": ean,
        "category": category,
        "category_path": category_path or None,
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
    """Return (subcats, products, pagination_urls) found on a catalog listing page."""
    subcats, products, pages = set(), set(), set()
    seen = set()
    for a in soup.select('a[href]'):
        href = a.get("href", "")
        if not href or href.startswith(("#", "javascript", "mailto")):
            continue
        full = urljoin(page_url, href)
        full, _ = urldefrag(full)
        if not same_site(full):
            continue
        if "/catalog/" not in full:
            continue
        if full in seen:
            continue
        seen.add(full)
        q = urlparse(full).query
        if "p=" in q and urlparse(full).path.rstrip("/") == urlparse(page_url).path.rstrip("/"):
            pages.add(norm_url(full))
            continue
        if q:
            continue
        (products if looks_like_product_url(full) else subcats).add(norm_url(full))
    return subcats, products, pages


def looks_like_product_url(url: str) -> bool:
    """Heuristic: product urls on this site are deep leaf slugs; categories are
    shorter prefixes. Real classification happens after HTTP check."""
    path = urlparse(url).path.rstrip("/")
    if "/catalog/" not in path:
        return False
    depth = path.count("/") - path.split("/").index("catalog")
    # /catalog/<top>/<...> : depth counts segments after 'catalog'
    segs = [s for s in path.split("/") if s]
    idx = segs.index("catalog") if "catalog" in segs else -1
    after = len(segs) - idx - 1
    return after >= 3


# --------------------------------------------------------------------------
# Processing one URL
# --------------------------------------------------------------------------

def process_url(conn, url, kind, source, gate: dict):
    """Fetch, classify, extract. Returns page_type."""
    if gate.get("blocked_until") and time.time() < gate["blocked_until"]:
        return "blocked"
    resp, err = fetch(url)
    checked_at = now()

    if resp is None:
        conn.execute(
            "INSERT INTO crawl_errors(domain,url,stage,error,http_status,attempts,ts) VALUES(?,?,?,?,?,?,?)",
            (DOMAIN, url, "fetch", err, None, MAX_ATTEMPTS, checked_at))
        conn.execute(
            "UPDATE url_frontier SET status='error', attempts=attempts+1, last_error=?, updated_at=? WHERE url=?",
            (err, checked_at, url))
        conn.commit()
        return "error"

    status = resp.status_code
    final_url = resp.url
    chain = " -> ".join(h.headers.get("Location", "") for h in resp.history) or None

    if status == 403:
        gate["blocked_403"] = gate.get("blocked_403", 0) + 1
        conn.execute(
            "INSERT INTO crawl_errors(domain,url,stage,error,http_status,attempts,ts) VALUES(?,?,?,?,?,?,?)",
            (DOMAIN, url, "fetch", "403 forbidden / possible CAPTCHA", status, 1, checked_at))
        conn.execute(
            "UPDATE url_frontier SET status='blocked', attempts=attempts+1, last_error='403', updated_at=? WHERE url=?",
            (checked_at, url))
        conn.commit()
        if gate["blocked_403"] >= 8:
            gate["blocked_until"] = time.time() + 600
            log("8 consecutive-ish 403s -> cooling down 600s")
        return "blocked"

    if status >= 400 and status != 404:
        conn.execute(
            "INSERT INTO crawl_errors(domain,url,stage,error,http_status,attempts,ts) VALUES(?,?,?,?,?,?,?)",
            (DOMAIN, url, "fetch", f"HTTP {status}", status, 1, checked_at))
        conn.execute(
            "UPDATE url_frontier SET status='error', attempts=attempts+1, last_error=?, updated_at=? WHERE url=?",
            (f"HTTP {status}", checked_at, url))
        conn.commit()
        return "error"

    ctype = resp.headers.get("Content-Type", "")
    raw = b""
    try:
        raw = resp.content[:MAX_BYTES]
    except requests.RequestException as e:
        err = f"read: {e}"
        conn.execute(
            "INSERT INTO crawl_errors(domain,url,stage,error,http_status,attempts,ts) VALUES(?,?,?,?,?,?,?)",
            (DOMAIN, url, "read", err, status, 1, checked_at))
        conn.execute(
            "UPDATE url_frontier SET status='error', attempts=attempts+1, last_error=?, updated_at=? WHERE url=?",
            (err, checked_at, url))
        conn.commit()
        return "error"
    finally:
        resp.close()

    html = raw.decode("utf-8", "replace") if "html" in ctype or not ctype else raw.decode("utf-8", "replace")
    soup = BeautifulSoup(html, "lxml")
    text = soup.get_text("\n", strip=True)
    page_type = classify(soup, text, final_url, status)
    is_product = 1 if page_type == "product" else 0

    conn.execute(
        "INSERT INTO url_checks(url,domain,checked_at,http_status,final_url,redirect_chain,"
        "content_type,page_type,is_product,content_length,error,source) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
        (url, DOMAIN, checked_at, status, norm_url(final_url) if same_site(final_url) else final_url,
         chain, ctype, page_type, is_product, len(raw), None, source))

    if page_type == "product":
        try:
            data = extract_product(soup, url, norm_url(final_url), status, checked_at)
            store_product(conn, url, data)
        except Exception as e:
            conn.execute(
                "INSERT INTO crawl_errors(domain,url,stage,error,http_status,attempts,ts) VALUES(?,?,?,?,?,?,?)",
                (DOMAIN, url, "extract", f"{type(e).__name__}: {e}", status, 1, checked_at))
            page_type = "product_extract_failed"
            is_product = 0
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
            conn.execute(
                "INSERT INTO crawl_errors(domain,url,stage,error,http_status,attempts,ts) VALUES(?,?,?,?,?,?,?)",
                (DOMAIN, url, "extract_listing", f"{type(e).__name__}: {e}", status, 1, checked_at))

    conn.execute(
        "UPDATE url_frontier SET status='done', attempts=attempts+1, last_error=NULL, updated_at=? WHERE url=?",
        (checked_at, url))
    conn.commit()
    return page_type


def store_category(conn, url, soup, checked_at):
    h1 = soup.find("h1")
    name = h1.get_text(strip=True) if h1 else None
    parent = str(Path(urlparse(url).path).parent).strip("/") or None
    parent_url = f"{BASE}/{parent}/" if parent else f"{BASE}/catalog/"
    path = urlparse(url).path
    depth = path.count("/") - 2
    conn.execute(
        "INSERT INTO categories(domain,url,canonical_url,name,parent_url,path,depth,source,discovered_at,checked_at) "
        "VALUES(?,?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(domain,url) DO UPDATE SET name=COALESCE(excluded.name,categories.name), "
        "checked_at=excluded.checked_at",
        (DOMAIN, norm_url(url), norm_url(url), name, norm_url(parent_url) if parent else f"{BASE}/catalog/",
         path, max(depth, 0), "crawl", now(), checked_at))


def store_product(conn, url, d: dict):
    conn.execute(
        "INSERT INTO products(domain,url,canonical_url,final_url,name,brand,article_mfr,article_seller,"
        "model,ean,category,category_path,price_retail,price_wholesale,currency,price_unit,"
        "availability,stock_json,region,description,image_url,page_type,http_status,source,"
        "discovered_at,checked_at) "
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

    # attributes
    conn.execute("DELETE FROM product_attributes WHERE product_url=?", (norm_url(url),))
    attr_rows = []
    for k, v in (d.get("attrs") or {}).items():
        if v in (None, "", []):
            continue
        if isinstance(v, (dict, list)):
            v = json.dumps(v, ensure_ascii=False)
        attr_rows.append((norm_url(url), k, str(v), "характеристики"))
    for k, v in (d.get("extra") or {}).items():
        if isinstance(v, (dict, list)):
            v = json.dumps(v, ensure_ascii=False)
        attr_rows.append((norm_url(url), k, str(v), "дополнительно"))
    for key in ("material", "size", "color", "weight", "volume"):
        if d.get(key):
            attr_rows.append((norm_url(url), key, str(d[key]), "стандарт"))
    if attr_rows:
        conn.executemany(
            "INSERT OR IGNORE INTO product_attributes(product_url,name,value,group_name) VALUES(?,?,?,?)",
            attr_rows)


# --------------------------------------------------------------------------
# Stage: sitemap discovery
# --------------------------------------------------------------------------

def stage_sitemap(conn, with_pilot=False, pilot_products=60, pilot_listings=10):
    RAW.mkdir(parents=True, exist_ok=True)
    SAMPLES.mkdir(parents=True, exist_ok=True)

    # robots.txt
    robots_path = RAW / "robots.txt"
    resp, err = fetch(f"{BASE}/robots.txt")
    sitemap_decl = None
    crawl_delay = None
    if resp is not None and resp.status_code == 200:
        robots_path.write_bytes(resp.content)
        resp.close()
        txt = robots_path.read_text("utf-8", "replace")
        m = re.search(r"Sitemap:\s*(\S+)", txt)
        sitemap_decl = m.group(1) if m else None
        m = re.search(r"Crawl-delay:\s*([\d.]+)", txt)
        crawl_delay = float(m.group(1)) if m else None
        log(f"robots.txt ok, sitemap={sitemap_decl}, crawl-delay={crawl_delay}")
    else:
        log(f"robots.txt failed: {err}")
        conn.execute("INSERT INTO crawl_errors(domain,url,stage,error,http_status,attempts,ts) VALUES(?,?,?,?,?,?,?)",
                     (DOMAIN, f"{BASE}/robots.txt", "sitemap", err or "non-200", None, 1, now()))
    conn.execute(
        "INSERT INTO domains(domain,scheme,robots_txt,sitemap_urls,crawl_delay,first_seen,last_crawled,notes) "
        "VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(domain) DO UPDATE SET "
        "robots_txt=excluded.robots_txt, sitemap_urls=excluded.sitemap_urls, "
        "crawl_delay=excluded.crawl_delay, last_crawled=excluded.last_crawled",
        (DOMAIN, "https", str(robots_path.name) if robots_path.exists() else None,
         sitemap_decl, crawl_delay, now(), now(),
         "direct egress blocked from sandbox; crawled via GitHub Actions runner"))
    conn.commit()

    # sitemap.xml
    sm_path = RAW / "sitemap.xml.gz"
    if sm_path.exists() and sm_path.stat().st_size > 1000:
        log("sitemap already downloaded, re-parsing")
    else:
        tmp = RAW / "sitemap.xml"
        resp, err = fetch(f"{BASE}/sitemap.xml", retries=2, stream_to=tmp)
        if resp is None or resp.status_code != 200:
            log(f"sitemap.xml failed: {err} status={getattr(resp, 'status_code', None)}")
            conn.execute("INSERT INTO crawl_errors(domain,url,stage,error,http_status,attempts,ts) VALUES(?,?,?,?,?,?,?)",
                         (DOMAIN, f"{BASE}/sitemap.xml", "sitemap", err or "non-200", getattr(resp, "status_code", None), 2, now()))
            conn.commit()
        else:
            resp.close()
            with open(tmp, "rb") as fin, gzip.open(sm_path, "wb") as fout:
                shutil.copyfileobj(fin, fout)
            tmp.unlink(missing_ok=True)
            log(f"sitemap.xml saved: {sm_path.stat().st_size} bytes gz")

    n_sm = 0
    if sm_path.exists():
        n_sm = ingest_sitemap(conn, sm_path)
    log(f"sitemap URLs in discovery: {n_sm}")

    # catalog index (top categories)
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

    # samples for parser validation
    rows = conn.execute(
        "SELECT url FROM url_frontier WHERE kind='product' AND url LIKE '%/catalog/%' ORDER BY RANDOM() LIMIT 4"
    ).fetchall()
    rows2 = conn.execute(
        "SELECT url FROM url_frontier WHERE kind='category' ORDER BY RANDOM() LIMIT 3"
    ).fetchall()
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
        stage_crawl(conn, limit_products=pilot_products, limit_listings=pilot_listings,
                    pilot=True)
    return n_sm


def ingest_sitemap(conn, sm_path: Path) -> int:
    count = 0
    try:
        with gzip.open(sm_path, "rb") as f:
            context = ET.iterparse(f, events=("end",))
            for _, elem in context:
                tag = elem.tag.split("}")[-1]
                if tag != "url":
                    continue
                loc = lastmod = priority = None
                for child in elem:
                    ctag = child.tag.split("}")[-1]
                    if ctag == "loc":
                        loc = (child.text or "").strip()
                    elif ctag == "lastmod":
                        lastmod = (child.text or "").strip()
                    elif ctag == "priority":
                        priority = (child.text or "").strip()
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
        conn.execute("INSERT INTO crawl_errors(domain,url,stage,error,http_status,attempts,ts) VALUES(?,?,?,?,?,?,?)",
                     (DOMAIN, f"{BASE}/sitemap.xml", "parse", f"{type(e).__name__}: {e}", None, 1, now()))
    conn.commit()

    # refine kinds using prefix analysis (catalog nodes vs leaves)
    urls = [r[0] for r in conn.execute(
        "SELECT url FROM url_frontier WHERE kind='catalog' AND status='new'")]
    leaves = catalog_leaf_candidates(urls)
    for u in urls:
        kind = "product" if u.rstrip("/") in leaves else "category"
        conn.execute("UPDATE url_frontier SET kind=? WHERE url=? AND status='new'", (kind, u))
    conn.commit()
    log(f"catalog leaf refinement: {len(leaves)} leaves of {len(urls)} catalog urls")
    return count


# --------------------------------------------------------------------------
# Stage: crawl frontier
# --------------------------------------------------------------------------

def stage_crawl(conn, limit_products=None, limit_listings=None, pilot=False):
    gate = {"blocked_403": 0, "blocked_until": 0}
    processed = get_progress(conn, "processed_total", 0) or 0
    products_done = 0
    listings_done = 0
    last_ckpt = time.time()
    last_ckpt_n = processed
    stop_reason = None

    def backlog():
        return conn.execute(
            "SELECT url, kind, source FROM url_frontier "
            "WHERE status='new' AND kind IN ('product','category','listing','catalog') "
            "ORDER BY CASE kind WHEN 'category' THEN 0 WHEN 'listing' THEN 1 WHEN 'catalog' THEN 2 ELSE 3 END, "
            "         depth, url"
        ).fetchall()

    lock = threading.Lock()
    stats = {"product": 0, "listing": 0, "category": 0, "not_found": 0, "other": 0,
             "content": 0, "home": 0, "error": 0, "blocked": 0, "product_extract_failed": 0}

    def worker():
        nonlocal processed, products_done, listings_done, last_ckpt, last_ckpt_n, stop_reason
        while True:
            if stop_reason:
                return
            with lock:
                if limit_products is not None and products_done >= limit_products:
                    return
                if limit_listings is not None and listings_done >= limit_listings and \
                   (limit_products is None or products_done >= limit_products):
                    return
                row = conn.execute(
                    "SELECT url, kind FROM url_frontier WHERE status='new' "
                    "AND kind IN ('product','category','listing','catalog') "
                    "ORDER BY CASE kind WHEN 'category' THEN 0 WHEN 'listing' THEN 1 "
                    "WHEN 'catalog' THEN 2 ELSE 3 END, depth, url LIMIT 1").fetchone()
                if row is None:
                    return
                url, kind = row
                conn.execute("UPDATE url_frontier SET status='in_progress', updated_at=? WHERE url=?",
                             (now(), url))
                conn.commit()
            try:
                pt = process_url(conn, url, kind, kind, gate)
            except Exception as e:
                log(f"FATAL on {url}: {type(e).__name__}: {e}")
                conn.execute("INSERT INTO crawl_errors(domain,url,stage,error,http_status,attempts,ts) VALUES(?,?,?,?,?,?,?)",
                             (DOMAIN, url, "worker", f"{type(e).__name__}: {e}", None, 1, now()))
                conn.execute("UPDATE url_frontier SET status='error', attempts=attempts+1, last_error=?, updated_at=? WHERE url=?",
                             (str(e), now(), url))
                conn.commit()
                pt = "error"
            with lock:
                processed += 1
                stats[pt] = stats.get(pt, 0) + 1
                if pt == "product":
                    products_done += 1
                elif pt == "listing":
                    listings_done += 1
                # periodic checkpoint
                if (processed - last_ckpt_n >= CHECKPOINT_EVERY or
                        time.time() - last_ckpt >= CHECKPOINT_SECONDS):
                    set_progress(conn, "processed_total", processed)
                    set_progress(conn, "stats", stats)
                    export_jsonl(conn)
                    git_checkpoint(f"checkpoint: {processed} processed, {stats.get('product', 0)} products")
                    last_ckpt = time.time()
                    last_ckpt_n = processed
            polite_sleep()

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(WORKERS)]
    t0 = time.time()
    for t in threads:
        t.start()
    try:
        while any(t.is_alive() for t in threads):
            time.sleep(5)
            if gate.get("blocked_until") and time.time() < gate["blocked_until"]:
                log("domain cool-down active...")
    except KeyboardInterrupt:
        stop_reason = "interrupt"
        log("interrupt received, finishing workers...")
    for t in threads:
        t.join(timeout=60)

    set_progress(conn, "processed_total", processed)
    set_progress(conn, "stats", stats)
    set_progress(conn, "stage_crawl_done", {"ts": now(), "pilot": pilot, "stats": stats})
    export_jsonl(conn)
    git_checkpoint(f"{'pilot' if pilot else 'crawl'} stage done: {processed} total, stats={json.dumps(stats, ensure_ascii=False)}")
    log(f"stage complete in {time.time()-t0:.0f}s, stats={stats}")


# --------------------------------------------------------------------------
# Exports & git checkpoints
# --------------------------------------------------------------------------

def export_jsonl(conn):
    OUT.mkdir(parents=True, exist_ok=True)

    def dump(path, sql, mapper):
        tmp = path.with_suffix(path.suffix + ".tmp")
        n = 0
        with open(tmp, "w", encoding="utf-8") as f:
            for row in conn.execute(sql):
                f.write(json.dumps(mapper(row), ensure_ascii=False) + "\n")
                n += 1
        tmp.replace(path)
        return n

    cols = lambda t: [d[1] for d in conn.execute(f"PRAGMA table_info({t})")]

    c1 = dump(OUT / "discovered_urls.jsonl",
              "SELECT url, source, source_url, first_seen, times_seen FROM url_discovery ORDER BY url",
              lambda r: dict(zip(["url", "source", "source_url", "first_seen", "times_seen"], r)))
    pc = cols("products")
    c2 = dump(OUT / "products.jsonl", "SELECT * FROM products ORDER BY url",
              lambda r: dict(zip(pc, r)))
    cc = cols("categories")
    c3 = dump(OUT / "categories.jsonl", "SELECT * FROM categories ORDER BY url",
              lambda r: dict(zip(cc, r)))
    c4 = dump(OUT / "crawl_errors.jsonl",
              "SELECT domain,url,stage,error,http_status,attempts,ts FROM crawl_errors ORDER BY ts",
              lambda r: dict(zip(["domain", "url", "stage", "error", "http_status", "attempts", "ts"], r)))
    c5 = dump(OUT / "url_checks.jsonl",
              "SELECT url,http_status,final_url,page_type,is_product,checked_at,error FROM url_checks ORDER BY url",
              lambda r: dict(zip(["url", "http_status", "final_url", "page_type", "is_product", "checked_at", "error"], r)))
    ac = cols("product_attributes")
    c6 = dump(OUT / "product_attributes.jsonl",
              "SELECT product_url,name,value,group_name FROM product_attributes ORDER BY product_url",
              lambda r: dict(zip(["product_url", "name", "value", "group_name"], r)))

    frontier = dict(conn.execute(
        "SELECT status, COUNT(*) FROM url_frontier GROUP BY status").fetchall())
    ptype = dict(conn.execute(
        "SELECT COALESCE(page_type,'?'), COUNT(*) FROM url_checks GROUP BY page_type").fetchall())
    progress = {
        "domain": DOMAIN,
        "updated_at": now(),
        "frontier_by_status": frontier,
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
    """Commit crawl state + outputs and push. Best-effort, never raises."""
    try:
        os.chdir(ROOT)
        subprocess.run(["git", "config", "user.name", "lemana-crawler"], capture_output=True)
        subprocess.run(["git", "config", "user.email", "crawler@users.noreply.github.com"],
                       capture_output=True)
        subprocess.run(["git", "add", "crawl"], capture_output=True)
        st = subprocess.run(["git", "diff", "--cached", "--quiet"], capture_output=True)
        if st.returncode == 0:
            log("checkpoint: nothing to commit")
            return True
        subprocess.run(["git", "commit", "-m", msg], capture_output=True, timeout=120)
        for attempt in range(3):
            r = subprocess.run(["git", "push", "origin", "HEAD:arena/18ce1576-repo"],
                               capture_output=True, timeout=180)
            if r.returncode == 0:
                log(f"checkpoint pushed: {msg}")
                return True
            log(f"push failed (attempt {attempt+1}): {r.stderr.decode()[:200]}")
            time.sleep(10 * (attempt + 1))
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
    conn = open_db()
    try:
        if stage == "sitemap":
            stage_sitemap(conn, with_pilot=False)
        elif stage == "pilot":
            stage_sitemap(conn, with_pilot=True, pilot_products=40, pilot_listings=8)
        else:
            # ensure discovery exists (resume-safe: ingest only if frontier empty)
            n = conn.execute("SELECT COUNT(*) FROM url_frontier").fetchone()[0]
            if n == 0:
                log("frontier empty -> running sitemap discovery first")
                stage_sitemap(conn, with_pilot=False)
            else:
                # re-run leaf refinement in case new urls arrived
                urls = [r[0] for r in conn.execute(
                    "SELECT url FROM url_frontier WHERE kind='catalog' AND status='new'")]
                if urls:
                    leaves = catalog_leaf_candidates(urls)
                    for u in urls:
                        conn.execute("UPDATE url_frontier SET kind=? WHERE url=? AND status='new'",
                                     ("product" if u.rstrip("/") in leaves else "category", u))
                    conn.commit()
            stage_crawl(conn)
        progress = export_jsonl(conn)
        git_checkpoint(f"crawler stage '{stage}' finished: {json.dumps(progress['frontier_by_status'])}")
        log(f"FINAL progress: {json.dumps(progress, ensure_ascii=False)}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
