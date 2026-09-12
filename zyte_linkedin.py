#!/usr/bin/env python3
import argparse
import base64
import csv
import os
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlparse, parse_qs, unquote, quote_plus

import requests
from bs4 import BeautifulSoup

# ---------------------------------------------------------------------------
# Zyte API setup
# ---------------------------------------------------------------------------
ZYTE_API_URL = "https://api.zyte.com/v1/extract"

# Thread-local session pool so each worker thread reuses its own connection
# instead of sharing (and contending on) a single requests.Session.
_thread_local = threading.local()


def get_session():
    if not hasattr(_thread_local, "session"):
        _thread_local.session = requests.Session()
    return _thread_local.session


def zyte_fetch_html(url, api_key, timeout=60, retries=2):
    """Fetch a page's rendered HTML via the Zyte API (browser rendering),
    replacing what a real local browser used to do for us."""
    session = get_session()
    payload = {
        "url": url,
        "browserHtml": True,
    }
    last_err = None
    for attempt in range(retries + 1):
        try:
            resp = session.post(
                ZYTE_API_URL,
                auth=(api_key, ""),
                json=payload,
                timeout=timeout,
            )
            resp.raise_for_status()
            data = resp.json()
            html = data.get("browserHtml")
            if html:
                return html
            # Fallback: some responses may only carry raw httpResponseBody.
            body_b64 = data.get("httpResponseBody")
            if body_b64:
                return base64.b64decode(body_b64).decode("utf-8", errors="ignore")
            return ""
        except Exception as e:
            last_err = e
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"Zyte fetch failed for {url}: {last_err}")


# ---------------------------------------------------------------------------
# SQLite setup (progress tracking / resume support)
# ---------------------------------------------------------------------------
def init_db(conn):
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS results (
            row_index INTEGER PRIMARY KEY,
            linkedin_url TEXT,
            title TEXT,
            search_engine TEXT,
            status TEXT DEFAULT 'pending'
        )
        """
    )
    conn.commit()
    _ensure_title_column(conn)


def _ensure_title_column(conn):
    """Backward compatibility: DBs created by an older version of this script
    won't have the 'title' column yet. Add it if missing."""
    cols = [row[1] for row in conn.execute("PRAGMA table_info(results)")]
    if "title" not in cols:
        conn.execute("ALTER TABLE results ADD COLUMN title TEXT")
        conn.commit()


def get_status(conn, row_index):
    cur = conn.execute(
        "SELECT status, linkedin_url, title, search_engine FROM results WHERE row_index = ?",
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


def update_result(conn, row_index, linkedin_url, title, engine):
    conn.execute(
        """
        UPDATE results
        SET linkedin_url = ?, title = ?, search_engine = ?, status = 'done'
        WHERE row_index = ?
        """,
        (linkedin_url, title, engine, row_index),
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
                try:
                    decoded = base64.urlsafe_b64decode(u[2:] + "==").decode(
                        "utf-8", errors="ignore"
                    )
                    return decoded
                except Exception:
                    return href
            return u
    if "google.com" in parsed.netloc and parsed.path == "/url":
        qs = parse_qs(parsed.query)
        if "q" in qs:
            return qs["q"][0]
        if "url" in qs:
            return qs["url"][0]
    return href


def is_linkedin_url(url):
    return bool(url) and "linkedin.com/in/" in url


# ---------------------------------------------------------------------------
# Title extraction helpers
# ---------------------------------------------------------------------------
def _element_text(el):
    """Read the best available visible text for a BeautifulSoup element.

    Some result markup (e.g. Brave's line-clamped div.title) visually
    truncates the text with CSS but stashes the full string in the HTML
    'title' attribute for the tooltip, so check that before falling back
    to get_text().
    """
    if el is None:
        return ""
    attr_text = el.get("title")
    if attr_text:
        return attr_text.strip()
    text = el.get_text(strip=True)
    return text.strip() if text else ""


def extract_title(link, title_selector=None):
    """Best-effort extraction of the raw title/snippet text for a result link."""
    try:
        if title_selector:
            title_el = link.select_one(title_selector)
            if title_el:
                text = _element_text(title_el)
                if text:
                    return clean_title(text)
        text = _element_text(link)
        return clean_title(text) if text else ""
    except Exception:
        return ""


def clean_title(raw_title):
    """Turn a raw search-result headline like
    'Richard An - Senior Manager at Realtek Semiconductor ...'
    into just the job title, e.g. 'Senior Manager'.

    This is heuristic (search engines don't give us structured data), so it
    may not be perfect for every snippet format.
    """
    if not raw_title:
        return ""
    text = raw_title.strip()
    if text.endswith("..."):
        text = text[:-3].strip()
    text = text.rstrip(". ").strip()

    # LinkedIn snippets are usually "Name - Title at Company" / "Name | Title - Company"
    title_part = text
    for sep in (" - ", " – ", " — ", " | "):
        if sep in text:
            parts = text.split(sep)
            if len(parts) >= 2:
                title_part = parts[1]
                break

    for at_sep in (" at ", " @ "):
        if at_sep in title_part:
            title_part = title_part.split(at_sep)[0]
            break

    return title_part.strip(" .-|")


# ---------------------------------------------------------------------------
# Per-engine search functions (Zyte fetch + BeautifulSoup parse)
# ---------------------------------------------------------------------------
def _first_result(links, want_title=False, title_selector=None):
    """Scan all result links; prefer a LinkedIn match, else fall back to first
    valid URL. Returns (url, title) - title is '' when want_title is False or
    no title could be extracted."""
    fallback = None
    fallback_title = ""
    for link in links:
        try:
            href = link.get("href")
            print(f"Link: → {href}")
        except Exception as e:
            print(f"Error occurred while processing link: {e}")
            continue
        real = extract_real_url(href)
        if not real:
            continue

        title = ""
        if want_title:
            title = extract_title(link, title_selector)

        if is_linkedin_url(real):
            return real, title
        if fallback is None:
            fallback = real
            fallback_title = title
    return fallback, fallback_title


def search_google(query, api_key, want_title=False):
    url = f"https://www.google.com/search?q={quote_plus(query)}"
    html = zyte_fetch_html(url, api_key)
    if not html:
        return None, ""
    soup = BeautifulSoup(html, "html.parser")
    # Google's organic result links.
    links = soup.select("div.yuRUbf a, div.MjjYud a[href]")
    if not links:
        return None, ""
    # The <h3> headline lives inside the result anchor.
    return _first_result(links, want_title, title_selector="h3")


def search_bing(query, api_key, want_title=False):
    url = f"https://www.bing.com/search?q={quote_plus(query)}"
    html = zyte_fetch_html(url, api_key)
    if not html:
        return None, ""
    soup = BeautifulSoup(html, "html.parser")
    links = soup.select("h2 a")
    if not links:
        return None, ""
    # Bing's <a> itself wraps the headline text, so no separate title selector.
    return _first_result(links, want_title, title_selector=None)


def search_yandex(query, api_key, want_title=False):
    url = f"https://yandex.com/search/?text={quote_plus(query)}"
    html = zyte_fetch_html(url, api_key)
    if not html:
        return None, ""
    soup = BeautifulSoup(html, "html.parser")
    links = soup.select("a.OrganicTitle-Link")
    if not links:
        return None, ""
    # Yandex result titles aren't reliably extractable from this markup, so we
    # never attempt it here even when --title was requested.
    return _first_result(links, want_title=False, title_selector=None)


def search_brave(query, api_key, want_title=False):
    url = f"https://search.brave.com/search?q={quote_plus(query)}"
    html = zyte_fetch_html(url, api_key)
    if not html:
        return None, ""
    soup = BeautifulSoup(html, "html.parser")
    links = soup.select("div.result-content a[target='_self']")
    if not links:
        return None, ""
    return _first_result(links, want_title, title_selector="div.title")


ENGINES = [
    ("brave", search_brave),
    # ("google", search_google),
    ("yandex", search_yandex),
    # ("bing", search_bing),
]


def find_linkedin_url(query, api_key, want_title=False):
    """Try each engine in order. Returns (url_or_empty, title_or_empty, engine_used)."""
    if not query:
        return "", "", ""
    for engine_name, search_fn in ENGINES:
        try:
            first_url, first_title = search_fn(query, api_key, want_title)
            print(f"  [{engine_name}] first result: {first_url or '(none)'}; title: {first_title or '(none)'}")
        except Exception as e:
            print(f"  [{engine_name}] error: {e}")
            first_url, first_title = None, ""
        if first_url:
            if is_linkedin_url(first_url):
                return first_url, first_title, engine_name
            return "", "", engine_name  # got a result, but not linkedin -> stop
        else:
            print(f"  [{engine_name}] no result / failed, falling back...")
            time.sleep(1)
    return "", "", "none"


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
        "--delay", type=float, default=1.5,
        help="Seconds to sleep between searches on each worker thread (default: 1.5)."
    )
    parser.add_argument(
        "--title", action="store_true",
        help="Also extract a job-title snippet for each result and add a "
             "'title' column to the output CSV. Supported on Google, Bing, "
             "and Brave; Yandex results never include a title."
    )
    parser.add_argument(
        "--threads", type=int, default=5,
        help="Number of rows to process concurrently via Zyte (default: 5)."
    )
    parser.add_argument(
        "--zyte-api-key", default=None,
        help="Zyte API key. Defaults to the ZYTE_API_KEY environment variable."
    )
    return parser.parse_args()


def process_row(idx, row, search_cols, li_col_idx, title_col_idx, args,
                 conn, db_lock):
    """Look up (or reuse) the LinkedIn URL for a single row. Runs in a worker
    thread; all SQLite access is serialized via db_lock since a single
    sqlite3 connection is shared across threads."""
    with db_lock:
        existing = get_status(conn, idx)
        if existing and existing[0] == "done":
            # Already searched in a previous run -> just reuse the value.
            row[li_col_idx] = existing[1] or ""
            if args.title and title_col_idx is not None:
                row[title_col_idx] = existing[2] or ""
            return
        upsert_pending(conn, idx)

    search_terms = combined_col_value(row, search_cols)
    query = f"{search_terms} linkedin".strip()
    print(f"[row {idx}] Searching: {search_terms!r}")

    linkedin_url, title, engine = find_linkedin_url(
        query, args.zyte_api_key, want_title=args.title
    )

    with db_lock:
        update_result(conn, idx, linkedin_url, title, engine)

    row[li_col_idx] = linkedin_url
    if args.title and title_col_idx is not None:
        row[title_col_idx] = title

    title_note = f" title={title!r}" if args.title else ""
    print(f"  -> {linkedin_url or '(not found)'}{title_note} (via {engine})")

    if args.delay:
        time.sleep(args.delay)


def run(args):
    api_key = args.zyte_api_key or os.environ.get("ZYTE_API_KEY")
    if not api_key:
        raise SystemExit(
            "A Zyte API key is required. Pass --zyte-api-key or set the "
            "ZYTE_API_KEY environment variable."
        )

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

    # Ensure the header has "linkedin_url" (and, if requested, "title") columns.
    if has_header:
        if "linkedin_url" not in header:
            header = header + ["linkedin_url"]
        li_col_idx = header.index("linkedin_url")

        if args.title:
            if "title" not in header:
                header = header + ["title"]
            title_col_idx = header.index("title")
        else:
            title_col_idx = None

        max_cols = max(len(r) for r in rows)
        target_len = max(max_cols, len(header))
    else:
        # Without a header, just append fresh trailing slot(s) for the new columns.
        max_cols = max(len(r) for r in rows)
        extra_slots = 2 if args.title else 1
        target_len = max_cols + extra_slots
        li_col_idx = max_cols
        title_col_idx = max_cols + 1 if args.title else None

    # Make sure every row has enough columns for the new slot(s).
    for r in rows:
        while len(r) < target_len:
            r.append("")

    # check_same_thread=False because the connection is shared across worker
    # threads; all access to it is serialized with db_lock below.
    conn = sqlite3.connect(db_path, check_same_thread=False)
    init_db(conn)
    db_lock = threading.Lock()

    with ThreadPoolExecutor(max_workers=args.threads) as executor:
        futures = {
            executor.submit(
                process_row, idx, row, search_cols, li_col_idx, title_col_idx,
                args, conn, db_lock,
            ): idx
            for idx, row in enumerate(rows)
        }
        for future in as_completed(futures):
            idx = futures[future]
            try:
                future.result()
            except Exception as e:
                print(f"[row {idx}] failed: {e}")

    write_csv(output_path, header, rows, has_header)
    conn.close()
    print(f"Done. CSV written to: {output_path} | progress DB: {db_path}")


def main():
    args = parse_args()
    run(args)


if __name__ == "__main__":
    main()