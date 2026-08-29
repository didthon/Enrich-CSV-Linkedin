# Enrich-CSV-Linkedin
search LinkedIn profile URLs for rows in a CSV file using Pydoll

### Usage:

    python linkedin.py --csv csv_path.csv --column 1
    python linkedin.py --csv csv_path.csv --column 1,2,3

#### Behavior:

    - Reads csv_path.csv
    - For each row, builds a search query from the value(s) in --column
      (1-based, comma-separated for multiple columns)
    - Searches Yandex / Brave (same engines as the original script) for a
      LinkedIn profile URL
    - Writes the result back into csv_path.csv, adding/overwriting a
      "linkedin_url" column as the LAST column
    - Uses a local SQLite DB (<csv_path>.sqlite3) to track progress so the
      script can be safely re-run / resumed without re-searching rows that
      are already done.

### Notes:

    - Column indices are 1-based (--column 1 = first column), matching the
      way the user described the CLI.
    - By default the CSV is assumed to have a header row; the header row is
      preserved and a "linkedin_url" header is appended/reused.
    - Use --no-header if your CSV has no header row.

### Browser engine:

    - This version drives the browser with pydoll (real Chrome over the
      Chrome DevTools Protocol) instead of Playwright. pydoll launches an
      actual Chrome install, which tends to trigger far fewer CAPTCHA
      challenges than Playwright's bundled Chromium.