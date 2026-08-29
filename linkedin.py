#!/usr/bin/env python3
import argparse
import asyncio
import csv
import os
import sqlite3
import time
from urllib.parse import urlparse, parse_qs, unquote, quote_plus

from pydoll.browser.chromium import Chrome
from pydoll.browser.options import ChromiumOptions

# ---------------------------------------------------------------------------
# SQLite setup (progress tracking / resume support)
# ---------------------------------------------------------------------------
def init_db(conn):
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS results (
            row_index INTEGER PRIMARY KEY,
            linkedin_url TEXT,
            search_engine TEXT,
            status TEXT DEFAULT 'pending'
        )
        """
    )
    conn.commit()


def get_status(conn, row_index):
    cur = conn.execute(
        "SELECT status, linkedin_url, search_engine FROM results WHERE row_index = ?",
        (row_index,),
    )
    return cur.fetchone()


def upsert_pending(conn, row_index):
    conn.execute(
        """
        INSERT INTO results (row_index, status)
        VALUES (?, 'pending')
        ON CONFLICT(row_index) DO NOTHING
        """,
        (row_index,),
    )
    conn.commit()


def update_result(conn, row_index, linkedin_url, engine):
    conn.execute(
        """
        UPDATE results
        SET linkedin_url = ?, search_engine = ?, status = 'done'
        WHERE row_index = ?
        """,
        (linkedin_url, engine, row_index),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# URL helpers
# ---------------------------------------------------------------------------
def extract_real_url(href):
    if not href:
        return href
    if href.startswith("//"):
        href = "https:" + href
    parsed = urlparse(href)
    if "duckduckgo.com" in parsed.netloc and parsed.path == "/l/":
        qs = parse_qs(parsed.query)
        if "uddg" in qs:
            return unquote(qs["uddg"][0])
    if "bing.com" in parsed.netloc and parsed.path.startswith("/ck/"):
        qs = parse_qs(parsed.query)
        if "u" in qs:
            u = qs["u"][0]
            if u.startswith("a1"):
                import base64
                try:
                    decoded = base64.urlsafe_b64decode(u[2:] + "==").decode(
                        "utf-8", errors="ignore"
                    )
                    return decoded
                except Exception:
                    return href
            return u
    return href


def is_linkedin_url(url):
    return bool(url) and "linkedin.com/in/" in url


# ---------------------------------------------------------------------------
# Per-engine search functions (pydoll / async)
# ---------------------------------------------------------------------------
async def _first_result(links):
    """Scan all result links; prefer a LinkedIn match, else fall back to first valid URL."""
    fallback = None
    for link in links:
        try:
            href = link.get_attribute("href")
            print(f"Link: → {href}")
        except Exception as e:
            print(f"Error occurred while processing link: {e}")
            continue
        real = extract_real_url(href)
        if not real:
            continue
        if is_linkedin_url(real):
            return real
        if fallback is None:
            fallback = real
    return fallback


async def search_bing(page, query):
    url = f"https://www.bing.com/search?q={quote_plus(query)}"
    await page.go_to(url, timeout=20)
    await asyncio.sleep(1.5)
    links = await page.query("h2 a", timeout=20, find_all=True)
    if not links:
        return None
    return await _first_result(links)


async def search_yandex(page, query):
    url = f"https://yandex.com/search/?text={quote_plus(query)}"
    await page.go_to(url, timeout=20)
    await asyncio.sleep(1.5)
    links = await page.query(
        "a.OrganicTitle-Link",
        timeout=20,
        find_all=True
    )
    if not links:
        return None
    return await _first_result(links)


async def search_brave(page, query):
    url = f"https://search.brave.com/search?q={quote_plus(query)}"
    await page.go_to(url, timeout=20)
    await asyncio.sleep(1.5)
    links = await page.query(
        "div.result-content a[target='_self']",
        timeout=20,
        find_all=True
    )
    if not links:
        return None
    return await _first_result(links)


ENGINES = [
    ("brave", search_brave),
    ("yandex", search_yandex),
    ("bing", search_bing),
]


async def find_linkedin_url(page, query):
    """Try each engine in order. Returns (url_or_empty, engine_used)."""
    if not query:
        return "", ""
    for engine_name, search_fn in ENGINES:
        try:
            first_url = await search_fn(page, query)
        except Exception as e:
            print(f"  [{engine_name}] error: {e}")
            first_url = None
        if first_url:
            if is_linkedin_url(first_url):
                return first_url, engine_name
            return "", engine_name  # got a result, but not linkedin -> stop
        else:
            print(f"  [{engine_name}] no result / failed, falling back...")
            await asyncio.sleep(1)
    return "", "none"


# ---------------------------------------------------------------------------
# CSV helpers
# ---------------------------------------------------------------------------
def read_csv(path, has_header):
    with open(path, "r", newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        rows = list(reader)
    if not rows:
        return [], []
    if has_header:
        return rows[0], rows[1:]
    return [], rows


def write_csv(path, header, rows, has_header):
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        if has_header:
            writer.writerow(header)
        writer.writerows(rows)


def col_value(row, one_based_index):
    idx = one_based_index - 1
    if 0 <= idx < len(row):
        return row[idx].strip()
    return ""


def parse_column_list(raw):
    """Parse a comma-separated string of 1-based column indices, e.g. '1,3,5'."""
    if raw is None:
        return []
    parts = [p.strip() for p in str(raw).split(",") if p.strip() != ""]
    try:
        return [int(p) for p in parts]
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"Invalid column list {raw!r}: expected comma-separated integers, e.g. '1,2,3'"
        )


def combined_col_value(row, indices):
    """Join the values from multiple 1-based column indices, skipping empties."""
    values = [col_value(row, i) for i in indices]
    return " ".join(v for v in values if v)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def parse_args():
    parser = argparse.ArgumentParser(
        description="Search LinkedIn profile URLs for rows in a CSV file."
    )
    parser.add_argument("--csv", required=True, help="Path to the input CSV file.")
    parser.add_argument(
        "--column", type=str, required=True,
        help="1-based index (or comma-separated indices, e.g. '1,2,3') of "
             "the column(s) to search on (e.g. name, company)."
    )
    parser.add_argument(
        "--output", default=None,
        help="Path to write the result CSV to. Defaults to overwriting --csv."
    )
    parser.add_argument(
        "--db", default=None,
        help="Path to the SQLite progress DB. Defaults to '<csv>.sqlite3'."
    )
    parser.add_argument(
        "--no-header", action="store_true",
        help="Pass this if the CSV has no header row."
    )
    parser.add_argument(
        "--headless", action="store_true",
        help="Run the browser headless (default: visible, like the original script)."
    )
    parser.add_argument(
        "--delay", type=float, default=1.5,
        help="Seconds to sleep between searches (default: 1.5)."
    )
    return parser.parse_args()


def build_browser_options(headless: bool) -> ChromiumOptions:
    options = ChromiumOptions()
    options.add_argument('--start-maximized')
    options.add_argument('--disable-notifications')
    options.block_notifications = True
    return options


async def run(args):
    has_header = not args.no_header
    output_path = args.output or args.csv
    db_path = args.db or f"{args.csv}.sqlite3"
    search_cols = parse_column_list(args.column)
    if not search_cols:
        raise SystemExit("--column must contain at least one column index.")

    header, rows = read_csv(args.csv, has_header)
    if not rows:
        print(f"No data rows found in {args.csv}")
        return

    # Ensure the header has a "linkedin_url" column at the end (if header used)
    if has_header:
        if "linkedin_url" not in header:
            header = header + ["linkedin_url"]
        li_col_idx = header.index("linkedin_url")
    else:
        # Without a header, just make sure every row has a trailing slot.
        li_col_idx = None

    # Make sure every row has enough columns for the linkedin_url slot.
    max_cols = max(len(r) for r in rows)
    target_len = max(max_cols, (li_col_idx + 1) if li_col_idx is not None else max_cols + 1)
    for r in rows:
        while len(r) < target_len:
            r.append("")
    if li_col_idx is None:
        li_col_idx = target_len - 1  # last column holds the linkedin url

    conn = sqlite3.connect(db_path)
    init_db(conn)

    options = build_browser_options(args.headless)

    async with Chrome(options=options) as browser:
        page = await browser.start()

        for idx, row in enumerate(rows):
            existing = get_status(conn, idx)
            if existing and existing[0] == "done":
                # Already searched in a previous run -> just reuse the value.
                row[li_col_idx] = existing[1] or ""
                continue

            upsert_pending(conn, idx)
            search_terms = combined_col_value(row, search_cols)
            query = f"{search_terms} linkedin".strip()
            print(f"[row {idx}] Searching: {search_terms!r}")

            linkedin_url, engine = await find_linkedin_url(page, query)
            update_result(conn, idx, linkedin_url, engine)
            row[li_col_idx] = linkedin_url
            print(f"  -> {linkedin_url or '(not found)'} (via {engine})")

            await asyncio.sleep(args.delay)  # be polite, avoid rate limiting/blocking

    write_csv(output_path, header, rows, has_header)
    conn.close()
    print(f"Done. CSV written to: {output_path} | progress DB: {db_path}")


def main():
    args = parse_args()
    asyncio.run(run(args))


if __name__ == "__main__":
    main()