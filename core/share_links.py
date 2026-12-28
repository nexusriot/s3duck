"""Share links for a selection, as something to paste or to file.

One presigned link is a line to paste into a chat. Fifty are a list somebody
has to match back to files, so the two outputs differ: the clipboard gets the
bare links, one per line and in selection order, and the CSV says which key
each link is for and when it stops working.

Rows are ``(key, url)``.
"""

import csv
import io
from datetime import datetime, timedelta, timezone

CSV_HEADER = ("key", "url", "expires_utc")


def links_text(rows) -> str:
    """The links alone, one per line."""
    return "\n".join(url for _key, url in rows or [])


def expiry_stamp(expires_sec, now=None) -> str:
    """When a link minted *now* stops working, as an ISO-8601 UTC time."""
    now = now or datetime.now(timezone.utc)
    return (now + timedelta(seconds=int(expires_sec or 0))).strftime(
        "%Y-%m-%dT%H:%M:%SZ")


def links_csv(rows, expires_sec, now=None) -> str:
    """``key,url,expires_utc`` with a header row."""
    out = io.StringIO()
    # \r\n is what the csv module writes and what spreadsheets expect.
    writer = csv.writer(out)
    writer.writerow(CSV_HEADER)
    stamp = expiry_stamp(expires_sec, now)
    for key, url in rows or []:
        writer.writerow((key, url, stamp))
    return out.getvalue()
