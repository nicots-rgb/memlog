"""Zero-dependency local Google adapter (Calendar, filtered Gmail, Drive metadata) for memlog.

Uses pure Python stdlib OAuth2 PKCE + loopback redirect (http://127.0.0.1:<port>) and
encrypts refresh/access tokens via Windows DPAPI (`memlog.secrets`) into
`<vault>/secrets/google-token.sec`.

Hybrid architecture:
- Calendar: full event title, time, location, attendees, short description indexed locally.
- Gmail: smart-filtered metadata + snippets indexed locally with index-time `category`
  (`personal`, `travel`, `receipt`, `update`), skipping promos/social/forums/spam/newsletters;
  full email body is fetched lazily on demand via `fetch_google_item_detail`.
- Drive: file metadata (name, mimeType, dates, owners) indexed locally; document text is
  exported/read lazily on demand via `fetch_google_item_detail`.
"""

from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
import email.utils
import hashlib
import html
import http.server
import json
import re
import secrets as pysecrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import webbrowser
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from memlog.schema import cjk_pad, open_db, rebuild_threads_table, set_meta, sync_fts_incremental
from memlog.secrets import read_secret_file, write_secret_file

GOOGLE_SCOPES = [
    "https://www.googleapis.com/auth/calendar.readonly",
    "https://www.googleapis.com/auth/gmail.readonly",
    "https://www.googleapis.com/auth/drive.readonly",
    "https://www.googleapis.com/auth/userinfo.email",
]

AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
TOKEN_URL = "https://oauth2.googleapis.com/token"
USERINFO_URL = "https://www.googleapis.com/oauth2/v2/userinfo"
CALENDAR_BASE = "https://www.googleapis.com/calendar/v3"
GMAIL_BASE = "https://gmail.googleapis.com/gmail/v1/users/me"
DRIVE_BASE = "https://www.googleapis.com/drive/v3"

RE_TRAVEL = re.compile(
    r"(?i)\b(?:flight|boarding pass|itinerary|e-ticket|eticket|booking confirmation|hotel confirmation|"
    r"reservation confirmed|check-in|airbnb|booking\.com|agoda|trip\.com|expedia|klook|cathay|ana|jal|"
    r"singapore airlines|emirates|united airlines|delta air|air china|china eastern|train ticket|rail)\b"
)
RE_RECEIPT = re.compile(
    r"(?i)\b(?:receipt|invoice|order confirmation|your order|payment received|ticket confirmation|"
    r"eventbrite|luma|concert|subscription|billing statement)\b"
)
RE_NOREPLY = re.compile(r"(?i)(?:no-?reply|donotreply|notifications?@|newsletter|mailer-daemon|updates?@|marketing@|digest@)")
RE_HTML_TAG = re.compile(r"<[^>]+>")


def _token_path(vault_dir: Path) -> Path:
    return vault_dir / "secrets" / "google-token.sec"


def _load_client_secret(path: Path) -> tuple[str, str]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    cfg = raw.get("installed") or raw.get("web") or raw
    cid = (cfg.get("client_id") or "").strip()
    csec = (cfg.get("client_secret") or "").strip()
    if not cid or not csec:
        raise ValueError(f"Invalid Google OAuth client_secret.json at {path} (missing client_id/client_secret)")
    return cid, csec


def _http_json(
    url: str,
    access_token: str | None = None,
    post_form: dict[str, str] | None = None,
    timeout: int = 30,
) -> dict[str, Any]:
    headers = {"Accept": "application/json"}
    if access_token:
        headers["Authorization"] = f"Bearer {access_token}"
    data = None
    method = "GET"
    if post_form is not None:
        method = "POST"
        data = urllib.parse.urlencode(post_form).encode("utf-8")
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8", errors="replace"))
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")[:400]
        raise RuntimeError(f"Google API HTTP {e.code} on {url.split('?')[0]}: {body}") from e


def _http_text(url: str, access_token: str, max_bytes: int = 24_000, timeout: int = 30) -> str:
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {access_token}"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read(max_bytes)
    return raw.decode("utf-8", errors="replace")


def authorize_google(vault_dir: Path, client_secret_path: Path | None = None) -> dict[str, Any]:
    """Run one-time local OAuth2 Desktop PKCE login in the browser and save DPAPI-encrypted token."""
    cs_path = client_secret_path or (vault_dir / "secrets" / "client_secret.json")
    if not cs_path.exists():
        raise FileNotFoundError(
            f"Google Desktop OAuth client_secret.json not found at {cs_path}. "
            "Download a Desktop OAuth Client ID JSON from Google Cloud Console (enabling Gmail, Calendar, and Drive APIs) "
            f"and save it to {cs_path}."
        )

    client_id, client_secret = _load_client_secret(cs_path)
    verifier = pysecrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")
    state = pysecrets.token_urlsafe(24)

    result_box: dict[str, Any] = {}
    done_evt = threading.Event()

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            if qs.get("state", [""])[0] != state:
                result_box["error"] = "OAuth state mismatch"
            elif "error" in qs:
                result_box["error"] = qs["error"][0]
            elif "code" in qs:
                result_box["code"] = qs["code"][0]
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            msg = (
                "<h2>memlog authorized!</h2><p>You can close this tab and return to your terminal.</p>"
                if "code" in result_box
                else f"<h2>Authorization failed</h2><p>{html.escape(str(result_box.get('error', 'unknown')))}</p>"
            )
            self.wfile.write(msg.encode("utf-8"))
            done_evt.set()

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = http.server.HTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    redirect_uri = f"http://127.0.0.1:{port}"
    srv_thread = threading.Thread(target=server.handle_request, daemon=True)
    srv_thread.start()

    params = {
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "response_type": "code",
        "scope": " ".join(GOOGLE_SCOPES),
        "access_type": "offline",
        "prompt": "consent",
        "state": state,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
    }
    url = f"{AUTH_URL}?{urllib.parse.urlencode(params)}"
    webbrowser.open(url)
    print(f"Opened browser for read-only Google authorization. If it did not open, visit:\n{url}", flush=True)

    if not done_evt.wait(timeout=300):
        server.server_close()
        raise TimeoutError("Timed out waiting for Google OAuth browser callback (300s).")
    server.server_close()

    if "error" in result_box or "code" not in result_box:
        raise RuntimeError(f"Google OAuth failed: {result_box.get('error', 'no code received')}")

    tok = _http_json(
        TOKEN_URL,
        post_form={
            "client_id": client_id,
            "client_secret": client_secret,
            "code": result_box["code"],
            "code_verifier": verifier,
            "grant_type": "authorization_code",
            "redirect_uri": redirect_uri,
        },
    )
    access_token = tok["access_token"]
    refresh_token = tok.get("refresh_token")
    if not refresh_token:
        raise RuntimeError("Google did not return a refresh_token (revoke prior app access or retry with prompt=consent).")

    uinfo = _http_json(USERINFO_URL, access_token=access_token)
    email_addr = uinfo.get("email", "")

    payload = {
        "client_id": client_id,
        "client_secret": client_secret,
        "refresh_token": refresh_token,
        "access_token": access_token,
        "expires_at": int(time.time()) + int(tok.get("expires_in", 3600)) - 60,
        "email": email_addr,
        "scopes": GOOGLE_SCOPES,
    }
    tpath = _token_path(vault_dir)
    write_secret_file(tpath, json.dumps(payload).encode("utf-8"), description="memlog-google-oauth")
    return {"status": "authorized", "email": email_addr, "token_file": str(tpath), "scopes": GOOGLE_SCOPES}


def _get_valid_token(vault_dir: Path) -> tuple[str, dict[str, Any]]:
    tpath = _token_path(vault_dir)
    if not tpath.exists():
        raise FileNotFoundError(f"Google OAuth token not found at {tpath}. Run 'memlog auth google' first.")
    tok = json.loads(read_secret_file(tpath).decode("utf-8"))
    if int(tok.get("expires_at", 0)) > int(time.time()) + 30 and tok.get("access_token"):
        return str(tok["access_token"]), tok
    refreshed = _http_json(
        TOKEN_URL,
        post_form={
            "client_id": tok["client_id"],
            "client_secret": tok["client_secret"],
            "refresh_token": tok["refresh_token"],
            "grant_type": "refresh_token",
        },
    )
    tok["access_token"] = refreshed["access_token"]
    tok["expires_at"] = int(time.time()) + int(refreshed.get("expires_in", 3600)) - 60
    write_secret_file(tpath, json.dumps(tok).encode("utf-8"), description="memlog-google-oauth")
    return str(tok["access_token"]), tok


def classify_email(headers: dict[str, str], label_ids: list[str], snippet: str) -> tuple[bool, str]:
    """Decide whether to index an email locally and assign its index-time `category`.

    Returns (keep: bool, category: str).
    """
    labels = set(label_ids or [])
    if labels & {"SPAM", "TRASH"}:
        return False, "spam"
    is_sent = "SENT" in labels
    subj = headers.get("subject", "")
    frm = headers.get("from", "")
    has_unsub = bool(headers.get("list-unsubscribe", "").strip())
    combo = f"{subj} {frm} {snippet}"

    if RE_TRAVEL.search(combo):
        return True, "travel"
    if RE_RECEIPT.search(combo):
        return True, "receipt"
    if is_sent:
        return True, "personal"
    if labels & {"CATEGORY_PROMOTIONS", "CATEGORY_SOCIAL", "CATEGORY_FORUMS"}:
        return False, "promo"
    if has_unsub:
        return False, "promo"
    if RE_NOREPLY.search(frm):
        # Keep non-promo important updates only if explicitly in Primary/Important
        if "IMPORTANT" in labels or "CATEGORY_PERSONAL" in labels:
            return True, "update"
        return False, "promo"
    return True, "personal"


def _parse_iso_to_local(raw: str, local_tz: timezone) -> datetime | None:
    s = (raw or "").strip()
    if not s:
        return None
    if len(s) == 10 and re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=local_tz)
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=local_tz)
        return dt.astimezone(local_tz)
    except ValueError:
        return None


def _replace_snapshot(conn, source: str, rows: list[tuple]) -> None:
    """Refresh a complete source window without invalidating retained event IDs."""
    incoming = {row[1] for row in rows}
    with conn:
        old = conn.execute("SELECT id, source_id FROM events WHERE source = ?", (source,)).fetchall()
        conn.executemany("DELETE FROM events WHERE id = ?",
                         [(rid,) for rid, key in old if key not in incoming])
        conn.executemany(
            """
            INSERT INTO events
            (source, source_id, ts, date_local, time_local, thread_id, thread_name, is_group,
             sender_id, sender_name, is_self, event_type, text, location_name, lat, lon, meta_json, category)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(source, source_id) DO UPDATE SET
                ts=excluded.ts, date_local=excluded.date_local, time_local=excluded.time_local,
                thread_id=excluded.thread_id, thread_name=excluded.thread_name, is_group=excluded.is_group,
                sender_id=excluded.sender_id, sender_name=excluded.sender_name, is_self=excluded.is_self,
                event_type=excluded.event_type, text=excluded.text, location_name=excluded.location_name,
                lat=excluded.lat, lon=excluded.lon, meta_json=excluded.meta_json, category=excluded.category
            """,
            rows,
        )
        # FTS is standalone. Keep this source consistent even if the next API call fails.
        conn.executemany("DELETE FROM events_fts WHERE rowid = ?", [(row[0],) for row in old])
        current = conn.execute(
            "SELECT id, text, thread_name, sender_name, location_name FROM events WHERE source = ?",
            (source,),
        )
        conn.executemany(
            "INSERT INTO events_fts(rowid, text, thread_name, sender_name, location_name) VALUES (?,?,?,?,?)",
            [(row[0], *(cjk_pad(value) for value in row[1:])) for row in current],
        )


def _sync_calendar(conn, access_token: str, local_tz: timezone, self_name: str, self_email: str) -> dict[str, Any]:
    time_min = (datetime.now(timezone.utc) - timedelta(days=3650)).strftime("%Y-%m-%dT00:00:00Z")
    time_max = (datetime.now(timezone.utc) + timedelta(days=365)).strftime("%Y-%m-%dT23:59:59Z")
    rows: list[tuple] = []
    page_token = None
    pages = 0
    while pages < 30:
        pages += 1
        qs = {
            "singleEvents": "true",
            "orderBy": "startTime",
            "timeMin": time_min,
            "timeMax": time_max,
            "maxResults": "250",
        }
        if page_token:
            qs["pageToken"] = page_token
        data = _http_json(f"{CALENDAR_BASE}/calendars/primary/events?{urllib.parse.urlencode(qs)}", access_token=access_token)
        for ev in data.get("items", []):
            if ev.get("status") == "cancelled":
                continue
            start_obj = ev.get("start") or {}
            start_raw = start_obj.get("dateTime") or start_obj.get("date") or ""
            dt = _parse_iso_to_local(start_raw, local_tz)
            if not dt:
                continue
            eid = ev.get("id", "")
            summary = (ev.get("summary") or "(Untitled event)").strip()
            loc = (ev.get("location") or "").strip() or None
            attendees = [
                (a.get("displayName") or a.get("email") or "").strip()
                for a in (ev.get("attendees") or [])
                if not a.get("self")
            ]
            attendees = [a for a in attendees if a]
            desc = re.sub(r"\s+", " ", RE_HTML_TAG.sub(" ", ev.get("description") or "")).strip()[:240]
            parts = [f"[Calendar] {summary}"]
            if loc:
                parts.append(f"@ {loc}")
            if attendees:
                parts.append(f"with {', '.join(attendees[:6])}")
            if desc:
                parts.append(f"— {desc}")
            txt = " ".join(parts)
            meta = {
                "event_id": eid,
                "summary": summary,
                "attendees": attendees[:12],
                "all_day": "date" in start_obj and "dateTime" not in start_obj,
                "html_link": ev.get("htmlLink", ""),
            }
            rows.append(
                (
                    "calendar",
                    f"gcal:{eid}:{dt.strftime('%Y%m%d')}",
                    int(dt.timestamp()),
                    dt.strftime("%Y-%m-%d"),
                    dt.strftime("%H:%M:%S"),
                    "calendar",
                    "Google Calendar",
                    0,
                    self_email or "self",
                    self_name,
                    1,
                    "calendar",
                    txt,
                    loc,
                    None,
                    None,
                    json.dumps(meta, ensure_ascii=False),
                    "calendar",
                )
            )
        page_token = data.get("nextPageToken")
        if not page_token:
            break

    if page_token:
        raise RuntimeError("Calendar page limit reached; previous snapshot retained")
    _replace_snapshot(conn, "calendar", rows)
    return {"events_indexed": len(rows)}


def _sync_gmail(
    conn,
    access_token: str,
    local_tz: timezone,
    self_name: str,
    self_email: str,
    years: int = 5,
    max_messages: int = 3000,
    full_rebuild: bool = False,
) -> dict[str, Any]:
    # Incremental cutoff based on latest indexed gmail ts
    last_ts = 0
    if not full_rebuild:
        row = conn.execute("SELECT MAX(ts) FROM events WHERE source = 'gmail'").fetchone()
        if row and row[0]:
            last_ts = int(row[0]) - 86400  # 1-day overlap (INSERT OR IGNORE deduplicates cleanly)

    if last_ts > 0:
        q = f"after:{last_ts} -in:spam -in:trash -category:promotions -category:social -category:forums"
    else:
        q = f"newer_than:{max(1, int(years))}y -in:spam -in:trash -category:promotions -category:social -category:forums"

    msg_ids: list[str] = []
    page_token = None
    while len(msg_ids) < max_messages:
        qs = {"q": q, "maxResults": str(min(500, max_messages - len(msg_ids)))}
        if page_token:
            qs["pageToken"] = page_token
        data = _http_json(f"{GMAIL_BASE}/messages?{urllib.parse.urlencode(qs)}", access_token=access_token)
        for m in data.get("messages", []):
            if m.get("id"):
                msg_ids.append(str(m["id"]))
        page_token = data.get("nextPageToken")
        if not page_token:
            break

    # Skip messages already stored in SQLite
    existing = {
        r[0]
        for r in conn.execute("SELECT source_id FROM events WHERE source = 'gmail'").fetchall()
    }
    to_fetch = [mid for mid in msg_ids if mid not in existing]

    rows: list[tuple] = []
    skipped = 0
    by_cat: dict[str, int] = {}
    meta_headers = ["From", "To", "Subject", "Date", "List-Unsubscribe"]

    def _fetch_one(mid: str) -> tuple[str, dict[str, Any] | None]:
        qs_parts = [("format", "metadata")] + [("metadataHeaders", h) for h in meta_headers]
        url = f"{GMAIL_BASE}/messages/{urllib.parse.quote(mid)}?{urllib.parse.urlencode(qs_parts)}"
        for attempt in range(4):
            try:
                return mid, _http_json(url, access_token=access_token)
            except Exception as e:
                if "429" in str(e) or "403" in str(e) or "503" in str(e):
                    time.sleep(0.6 * (2**attempt))
                    continue
                return mid, None
        return mid, None

    with ThreadPoolExecutor(max_workers=5) as pool:
        fetched_items = list(pool.map(_fetch_one, to_fetch))

    for mid, m in fetched_items:
        if not m:
            continue
        labels = m.get("labelIds") or []
        hdrs = {
            (h.get("name") or "").lower(): (h.get("value") or "").strip()
            for h in (m.get("payload", {}).get("headers") or [])
        }
        snippet = html.unescape((m.get("snippet") or "").strip())
        keep, cat = classify_email(hdrs, labels, snippet)
        if not keep:
            skipped += 1
            continue

        ms_raw = m.get("internalDate")
        if ms_raw and str(ms_raw).isdigit():
            ts = int(ms_raw) // 1000
            dt = datetime.fromtimestamp(ts, tz=local_tz)
        else:
            try:
                dt = email.utils.parsedate_to_datetime(hdrs.get("date", "")).astimezone(local_tz)
                ts = int(dt.timestamp())
            except Exception:
                continue

        is_self = 1 if "SENT" in labels else 0
        frm = hdrs.get("from", "")
        to_h = hdrs.get("to", "")
        subj = hdrs.get("subject", "(No subject)")
        sender_disp = self_name if is_self else (email.utils.parseaddr(frm)[0] or email.utils.parseaddr(frm)[1] or frm)[:80]
        counterpart = (email.utils.parseaddr(to_h)[0] or email.utils.parseaddr(to_h)[1] or to_h)[:80] if is_self else sender_disp
        txt = f"[Email · {cat}] {subj} — {'To: ' + counterpart if is_self else 'From: ' + sender_disp} | {snippet[:260]}"
        meta = {
            "gmail_id": mid,
            "gmail_thread_id": m.get("threadId", ""),
            "from": frm,
            "to": to_h,
            "subject": subj,
            "labels": labels,
            "category": cat,
        }
        rows.append(
            (
                "gmail",
                mid,
                ts,
                dt.strftime("%Y-%m-%d"),
                dt.strftime("%H:%M:%S"),
                f"gmail:{m.get('threadId', mid)}",
                counterpart or "Gmail",
                0,
                email.utils.parseaddr(frm)[1] or frm,
                sender_disp,
                is_self,
                "email",
                txt,
                None,
                None,
                None,
                json.dumps(meta, ensure_ascii=False),
                cat,
            )
        )
        by_cat[cat] = by_cat.get(cat, 0) + 1

    if rows:
        conn.executemany(
            """
            INSERT OR IGNORE INTO events
            (source, source_id, ts, date_local, time_local, thread_id, thread_name, is_group,
             sender_id, sender_name, is_self, event_type, text, location_name, lat, lon, meta_json, category)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            rows,
        )
        conn.commit()
    return {
        "candidates_listed": len(msg_ids),
        "new_fetched": len(to_fetch),
        "indexed": len(rows),
        "filtered_out": skipped,
        "by_category": by_cat,
    }


def _sync_drive(conn, access_token: str, local_tz: timezone, self_name: str, self_email: str, max_files: int = 1000) -> dict[str, Any]:
    rows: list[tuple] = []
    page_token = None
    while len(rows) < max_files:
        qs = {
            "q": "trashed = false and mimeType != 'application/vnd.google-apps.folder'",
            "fields": "nextPageToken,files(id,name,mimeType,createdTime,modifiedTime,webViewLink,owners(displayName,emailAddress))",
            "orderBy": "modifiedTime desc",
            "pageSize": str(min(200, max_files - len(rows))),
        }
        if page_token:
            qs["pageToken"] = page_token
        data = _http_json(f"{DRIVE_BASE}/files?{urllib.parse.urlencode(qs)}", access_token=access_token)
        for f in data.get("files", []):
            fid = f.get("id", "")
            name = (f.get("name") or "").strip()
            if not fid or not name:
                continue
            mtime = f.get("modifiedTime") or f.get("createdTime") or ""
            dt = _parse_iso_to_local(mtime, local_tz)
            if not dt:
                continue
            mime = f.get("mimeType", "")
            short_type = (
                "Doc" if "document" in mime else
                "Sheet" if "spreadsheet" in mime else
                "Slides" if "presentation" in mime else
                "PDF" if "pdf" in mime else
                "File"
            )
            owners = [o.get("displayName") or o.get("emailAddress") or "" for o in (f.get("owners") or [])]
            is_self = 1 if any(self_email and self_email.lower() == (o.get("emailAddress") or "").lower() for o in (f.get("owners") or [])) else 0
            txt = f"[Drive · {short_type}] {name} (modified {dt.strftime('%Y-%m-%d')})"
            meta = {
                "file_id": fid,
                "mime_type": mime,
                "created_time": f.get("createdTime", ""),
                "modified_time": mtime,
                "owners": owners[:3],
                "web_view_link": f.get("webViewLink", ""),
            }
            rows.append(
                (
                    "gdrive",
                    fid,
                    int(dt.timestamp()),
                    dt.strftime("%Y-%m-%d"),
                    dt.strftime("%H:%M:%S"),
                    "gdrive",
                    "Google Drive",
                    0,
                    self_email or "self",
                    self_name if is_self else (owners[0] if owners else "Drive"),
                    is_self,
                    "drive",
                    txt,
                    None,
                    None,
                    None,
                    json.dumps(meta, ensure_ascii=False),
                    "drive",
                )
            )
        page_token = data.get("nextPageToken")
        if not page_token:
            break

    _replace_snapshot(conn, "gdrive", rows)
    return {"files_indexed": len(rows)}


def sync_google(
    vault_dir: Path,
    self_name: str = "Me",
    tz_offset_hours: int = 8,
    services: list[str] | None = None,
    gmail_years: int = 5,
    gmail_max: int = 3000,
    full_rebuild: bool = False,
) -> dict[str, Any]:
    """Incrementally sync personal Google Calendar, filtered Gmail, and Drive metadata into life.sqlite."""
    t0 = time.time()
    local_tz = timezone(timedelta(hours=tz_offset_hours))
    access_token, tok = _get_valid_token(vault_dir)
    self_email = str(tok.get("email", ""))
    wanted = [s.strip().lower() for s in (services or ["calendar", "gmail", "gdrive"]) if s.strip()]

    db_path = vault_dir / "life.sqlite"
    conn = open_db(db_path, readonly=False)
    out: dict[str, Any] = {"source": "google", "email": self_email, "services": {}}

    if "calendar" in wanted:
        out["services"]["calendar"] = _sync_calendar(conn, access_token, local_tz, self_name, self_email)
    if "gmail" in wanted:
        out["services"]["gmail"] = _sync_gmail(
            conn,
            access_token,
            local_tz,
            self_name,
            self_email,
            years=gmail_years,
            max_messages=gmail_max,
            full_rebuild=full_rebuild,
        )
    if "gdrive" in wanted:
        out["services"]["gdrive"] = _sync_drive(conn, access_token, local_tz, self_name, self_email)

    fts_added = sync_fts_incremental(conn, rebuild=True)
    rebuild_threads_table(conn)
    set_meta(conn, "last_google_sync_at", datetime.now(local_tz).isoformat())
    conn.commit()
    conn.close()

    out["fts_rows"] = fts_added
    out["elapsed_sec"] = round(time.time() - t0, 2)
    return out


def _extract_gmail_plain_body(payload: dict[str, Any]) -> str:
    """Recursively extract clean plain-text body from a Gmail API message payload."""
    mime = (payload.get("mimeType") or "").lower()
    body_data = (payload.get("body") or {}).get("data")
    if body_data and mime == "text/plain":
        return base64.urlsafe_b64decode(body_data + "===").decode("utf-8", errors="replace").strip()

    parts = payload.get("parts") or []
    plain_chunks: list[str] = []
    html_chunks: list[str] = []
    for p in parts:
        pm = (p.get("mimeType") or "").lower()
        if pm == "text/plain":
            d = (p.get("body") or {}).get("data")
            if d:
                plain_chunks.append(base64.urlsafe_b64decode(d + "===").decode("utf-8", errors="replace"))
        elif pm == "text/html":
            d = (p.get("body") or {}).get("data")
            if d:
                raw_h = base64.urlsafe_b64decode(d + "===").decode("utf-8", errors="replace")
                clean_h = html.unescape(RE_HTML_TAG.sub(" ", raw_h))
                html_chunks.append(re.sub(r"\s+", " ", clean_h).strip())
        elif p.get("parts"):
            sub = _extract_gmail_plain_body(p)
            if sub:
                plain_chunks.append(sub)

    if plain_chunks:
        return "\n".join(plain_chunks).strip()
    if html_chunks:
        return "\n".join(html_chunks).strip()
    if body_data:
        raw = base64.urlsafe_b64decode(body_data + "===").decode("utf-8", errors="replace")
        if "html" in mime:
            raw = html.unescape(RE_HTML_TAG.sub(" ", raw))
            raw = re.sub(r"\s+", " ", raw)
        return raw.strip()
    return ""


def fetch_google_item_detail(vault_dir: Path, source: str, source_id: str, meta: dict[str, Any]) -> dict[str, Any]:
    """Lazy on-demand full body/document fetcher called ONLY by `fetch_detail(event_id)`."""
    access_token, _ = _get_valid_token(vault_dir)
    if source == "gmail":
        mid = str(meta.get("gmail_id") or source_id)
        data = _http_json(f"{GMAIL_BASE}/messages/{urllib.parse.quote(mid)}?format=full", access_token=access_token)
        body = _extract_gmail_plain_body(data.get("payload") or {})
        return {"full_body": body[:12_000], "body_truncated": len(body) > 12_000}

    if source == "gdrive":
        fid = str(meta.get("file_id") or source_id)
        mime = str(meta.get("mime_type") or "")
        if mime == "application/vnd.google-apps.document":
            txt = _http_text(f"{DRIVE_BASE}/files/{urllib.parse.quote(fid)}/export?mimeType=text/plain", access_token)
            return {"document_text": txt[:12_000], "text_truncated": len(txt) > 12_000}
        if mime == "application/vnd.google-apps.spreadsheet":
            txt = _http_text(f"{DRIVE_BASE}/files/{urllib.parse.quote(fid)}/export?mimeType=text/csv", access_token)
            return {"document_text": txt[:12_000], "text_truncated": len(txt) > 12_000}
        if mime.startswith("text/") or mime in ("application/json", "application/xml"):
            txt = _http_text(f"{DRIVE_BASE}/files/{urllib.parse.quote(fid)}?alt=media", access_token)
            return {"document_text": txt[:12_000], "text_truncated": len(txt) > 12_000}
        return {"document_note": f"Binary/non-text Drive file ({mime}); open via web_view_link in meta."}

    return {}
