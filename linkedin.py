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
                import base64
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
async def _element_text(el):
    """Try a few common ways of reading an element's visible text.

    pydoll's WebElement.text is an *async property* (await el.text, calling
    it as el.text() fails since it's a coroutine object, not callable), and
    get_attribute() is a *synchronous* method (no await; it reads from the
    attributes snapshot captured when the element was located, so awaiting
    its return value raises TypeError and was being swallowed below).
    """
    if el is None:
        return ""
    try:
        text = await el.text
        if text:
            return text.strip()
    except Exception:
        pass
    # Some result markup (e.g. Brave's line-clamped div.title) visually
    # truncates the text with CSS but stashes the full string in the HTML
    # 'title' attribute for the tooltip. Check that before innerText/
    # textContent, which can come back empty for such elements.
    for attr in ("title", "innerText", "textContent"):
        try:
            text = el.get_attribute(attr)
            if text:
                return text.strip()
        except Exception:
            pass
    return ""


async def extract_title(link, title_selector=None):
    """Best-effort extraction of the raw title/snippet text for a result link."""
    try:
        if title_selector:
            try:
                title_el = await link.query(title_selector, timeout=5)
                print(f"  Found title element for selector {title_selector}: {title_el}")
            except Exception:
                title_el = None
            if title_el:
                text = await _element_text(title_el)
                if text:
                    return clean_title(text)
        text = await _element_text(link)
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
# Per-engine search functions (pydoll / async)
# ---------------------------------------------------------------------------
async def _first_result(links, want_title=False, title_selector=None):
    """Scan all result links; prefer a LinkedIn match, else fall back to first
    valid URL. Returns (url, title) - title is '' when want_title is False or
    no title could be extracted."""
    fallback = None
    fallback_title = ""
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

        title = ""
        if want_title:
            title = await extract_title(link, title_selector)

        if is_linkedin_url(real):
            return real, title
        if fallback is None:
            fallback = real
            fallback_title = title
    return fallback, fallback_title


async def search_google(page, query, want_title=False):
    url = f"https://www.google.com/search?q={quote_plus(query)}"
    await page.go_to(url, timeout=20)
    await asyncio.sleep(1.5)
    # Google's organic result links carry this jsname attribute as of 2026.
    links = await page.query("div#rso span[jsaction*='trigger'] a']", timeout=20, find_all=True)
    if not links:
        # Fallback in case Google changes the jsname/markup.
        links = await page.query("div.yuRUbf a, div.MjjYud a[href]", timeout=10, find_all=True)
    if not links:
        return None, ""
    # The <h3> headline lives inside the result anchor.
    return await _first_result(links, want_title, title_selector="h3")


async def search_bing(page, query, want_title=False):
    url = f"https://www.bing.com/search?q={quote_plus(query)}"
    await page.go_to(url, timeout=20)
    await asyncio.sleep(1.5)
    links = await page.query("h2 a", timeout=20, find_all=True)
    if not links:
        return None, ""
    # Bing's <a> itself wraps the headline text, so no separate title selector.
    return await _first_result(links, want_title, title_selector=None)


async def search_yandex(page, query, want_title=False):
    url = f"https://yandex.com/search/?text={quote_plus(query)}"
    await page.go_to(url, timeout=20)
    await asyncio.sleep(1.5)
    links = await page.query(
        "a.OrganicTitle-Link",
        timeout=20,
        find_all=True
    )
    if not links:
        return None, ""
    # Yandex result titles aren't reliably extractable from this markup, so we
    # never attempt it here even when --title was requested.
    return await _first_result(links, want_title=False, title_selector=None)


async def search_brave(page, query, want_title=False):
    url = f"https://search.brave.com/search?q={quote_plus(query)}"
    await page.go_to(url, timeout=20)
    await asyncio.sleep(1.5)
    links = await page.query(
        "div.result-content a[target='_self']",
        timeout=20,
        find_all=True
    )
    if not links:
        return None, ""
    return await _first_result(links, want_title, title_selector="div.title")


ENGINES = [
    ("brave", search_brave),
    # ("google", search_google),
    ("yandex", search_yandex),
    # ("bing", search_bing),
]


async def find_linkedin_url(page, query, want_title=False):
    """Try each engine in order. Returns (url_or_empty, title_or_empty, engine_used)."""
    if not query:
        return "", "", ""
    for engine_name, search_fn in ENGINES:
        try:
            first_url, first_title = await search_fn(page, query, want_title)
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
            await asyncio.sleep(1)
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
        "--headless", action="store_true",
        help="Run the browser headless (default: visible, like the original script)."
    )
    parser.add_argument(
        "--delay", type=float, default=1.5,
        help="Seconds to sleep between searches (default: 1.5)."
    )
    parser.add_argument(
        "--title", action="store_true",
        help="Also extract a job-title snippet for each result and add a "
             "'title' column to the output CSV. Supported on Google, Bing, "
             "and Brave; Yandex results never include a title."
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
                if args.title and title_col_idx is not None:
                    row[title_col_idx] = existing[2] or ""
                continue

            upsert_pending(conn, idx)
            search_terms = combined_col_value(row, search_cols)
            query = f"{search_terms} linkedin".strip()
            print(f"[row {idx}] Searching: {search_terms!r}")

            linkedin_url, title, engine = await find_linkedin_url(
                page, query, want_title=args.title
            )
            update_result(conn, idx, linkedin_url, title, engine)
            row[li_col_idx] = linkedin_url
            if args.title and title_col_idx is not None:
                row[title_col_idx] = title

            title_note = f" title={title!r}" if args.title else ""
            print(f"  -> {linkedin_url or '(not found)'}{title_note} (via {engine})")

            await asyncio.sleep(args.delay)  # be polite, avoid rate limiting/blocking

    write_csv(output_path, header, rows, has_header)
    conn.close()
    print(f"Done. CSV written to: {output_path} | progress DB: {db_path}")


def main():
    args = parse_args()
    asyncio.run(run(args))


if __name__ == "__main__":
    main()