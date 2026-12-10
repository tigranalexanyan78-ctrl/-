#!/usr/bin/env python3
"""Publish crawl results: crawl/state.sqlite3 -> crawler_master.sqlite3
plus the CSV/JSONL export set required by the crawl spec.

Outputs (UTF-8, comma-separated):
  out/all_discovered_urls.csv
  out/verified_product_urls.csv
  out/products_full.csv
  out/product_attributes.jsonl
  out/categories.csv
  out/crawl_errors.csv
  out/crawl_progress.csv
  crawler_master.sqlite3  (repo root)
"""
from __future__ import annotations

import csv
import json
import shutil
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / "crawl" / "state.sqlite3"
MASTER = ROOT / "crawler_master.sqlite3"
OUT = ROOT / "crawl" / "out"


def dump_csv(conn, sql, path, headers=None):
    cur = conn.execute(sql)
    cols = [d[0] for d in cur.description] if cur.description else (headers or [])
    n = 0
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for row in cur:
            w.writerow(["" if v is None else v for v in row])
            n += 1
    return n


def main():
    if not STATE.exists():
        print(f"missing {STATE}", file=sys.stderr)
        return 1
    OUT.mkdir(parents=True, exist_ok=True)

    # master copy (fresh snapshot each publish)
    if MASTER.exists():
        MASTER.unlink()
    shutil.copy2(STATE, MASTER)
    conn = sqlite3.connect(str(MASTER))
    conn.execute("PRAGMA journal_mode=DELETE")

    stats = {}
    stats["all_discovered_urls.csv"] = dump_csv(
        conn,
        "SELECT url, source, source_url, first_seen, times_seen FROM url_discovery "
        "ORDER BY url",
        OUT / "all_discovered_urls.csv")

    stats["verified_product_urls.csv"] = dump_csv(
        conn,
        "SELECT url, http_status, final_url, page_type, checked_at FROM url_checks "
        "WHERE is_product=1 ORDER BY url",
        OUT / "verified_product_urls.csv")

    stats["products_full.csv"] = dump_csv(
        conn,
        "SELECT url, canonical_url, final_url, name, brand, article_seller, article_mfr, "
        "model, ean, category, category_path, price_retail, price_wholesale, currency, "
        "price_unit, availability, stock_json, region, description, image_url, "
        "http_status, source, discovered_at, checked_at FROM products ORDER BY url",
        OUT / "products_full.csv")

    n_attr = 0
    with open(OUT / "product_attributes.jsonl", "w", encoding="utf-8") as f:
        for row in conn.execute(
                "SELECT a.product_url, p.name, a.name, a.value, a.group_name "
                "FROM product_attributes a LEFT JOIN products p ON p.url = a.product_url "
                "ORDER BY a.product_url, a.name"):
            f.write(json.dumps({
                "product_url": row[0], "product_name": row[1],
                "attribute": row[2], "value": row[3], "group": row[4],
            }, ensure_ascii=False) + "\n")
            n_attr += 1
    stats["product_attributes.jsonl"] = n_attr

    stats["categories.csv"] = dump_csv(
        conn,
        "SELECT domain, url, name, parent_url, path, depth, source, discovered_at, checked_at "
        "FROM categories ORDER BY path",
        OUT / "categories.csv")

    stats["crawl_errors.csv"] = dump_csv(
        conn,
        "SELECT domain, url, stage, error, http_status, attempts, ts FROM crawl_errors ORDER BY ts",
        OUT / "crawl_errors.csv")

    stats["crawl_progress.csv"] = dump_csv(
        conn,
        "SELECT key, domain, value, updated_at FROM crawl_progress ORDER BY key",
        OUT / "crawl_progress.csv")

    # sanity / summary
    total_disc = conn.execute("SELECT COUNT(DISTINCT url) FROM url_discovery").fetchone()[0]
    verified = conn.execute("SELECT COUNT(*) FROM url_checks WHERE is_product=1").fetchone()[0]
    products = conn.execute("SELECT COUNT(*) FROM products").fetchone()[0]
    attrs = conn.execute("SELECT COUNT(*) FROM product_attributes").fetchone()[0]
    dupes = conn.execute(
        "SELECT COUNT(*) FROM (SELECT article_seller FROM products "
        "WHERE article_seller IS NOT NULL AND article_seller<>'' "
        "GROUP BY article_seller HAVING COUNT(*)>1)").fetchone()[0]
    frontier = dict(conn.execute("SELECT status, COUNT(*) FROM url_frontier GROUP BY status").fetchall())
    ptypes = dict(conn.execute(
        "SELECT COALESCE(page_type,'?'), COUNT(*) FROM url_checks GROUP BY page_type").fetchall())

    summary = {
        "discovered_unique_urls": total_disc,
        "verified_product_urls": verified,
        "extracted_products": products,
        "attributes_rows": attrs,
        "articles_with_multiple_urls": dupes,
        "frontier": frontier,
        "page_types": ptypes,
        "files": {k: v for k, v in stats.items()},
    }
    (OUT / "publish_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), "utf-8")
    conn.close()
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
