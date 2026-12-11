"""Read-only Personal Telegram DM adapter for memlog via local Telegram MCP reader.

Talks over localhost Streamable HTTP MCP (default http://127.0.0.1:18766/mcp) to an
already-running read-only TDLib MCP server (never opens a competing TDLib session).
Indexes ONLY 1-on-1 private DMs (skipping groups, supergroups, channels, and obvious bots)
with per-chat incremental message_id cursors in `sync_state`.
"""

from __future__ import annotations

import ctypes
import ctypes.wintypes as wt
import json
import os
import re
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from memlog.schema import open_db, rebuild_threads_table, set_meta, sync_fts_incremental

BOT_TITLE_RE = re.compile(r"(?i)(?:^botfather$|\bbot\b|trade buddy|^nt\s+(?:local|hermes)$)")


class _DataBlob(ctypes.Structure):
    _fields_ = [("cbData", wt.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]


def _dpapi_unprotect_hex(hexblob: str) -> str:
    raw = bytes.fromhex(hexblob)
    buf = ctypes.create_string_buffer(raw, len(raw))
    inp = _DataBlob(len(raw), ctypes.cast(buf, ctypes.POINTER(ctypes.c_char)))
    out = _DataBlob()
    if not ctypes.windll.crypt32.CryptUnprotectData(ctypes.byref(inp), None, None, None, None, 0, ctypes.byref(out)):
        raise OSError("DPAPI failed to decrypt local Telegram reader key.")
    try:
        return ctypes.string_at(out.pbData, out.cbData).decode("utf-16-le")
    finally:
        ctypes.windll.kernel32.LocalFree(out.pbData)


def _load_reader_key(secrets_path: Path | None = None) -> str:
    env_key = os.environ.get("MEMLOG_TELEGRAM_KEY", "").strip()
    if env_key:
        return env_key
    sec_file = secrets_path or (Path.home() / ".claude-telegram-reader" / "secrets.json")
    if not sec_file.exists():
        raise FileNotFoundError(
            f"Local Telegram reader secrets not found at {sec_file}. "
            "Set MEMLOG_TELEGRAM_KEY or configure the local read-only Telegram MCP reader."
        )
    data = json.loads(sec_file.read_text(encoding="utf-8"))
    for k in ("mcp_key", "local_key", "api_key", "key"):
        if k in data and data[k]:
            val = str(data[k])
            if os.name == "nt" and re.fullmatch(r"[0-9a-fA-F]{32,}", val):
                return _dpapi_unprotect_hex(val)
            return val
    raise KeyError(f"No MCP bearer key found in {sec_file}")


class _LocalMcpClient:
    def __init__(self, url: str, bearer_key: str) -> None:
        self.url = url
        self.bearer_key = bearer_key
        self.sid: str | None = None
        self._rid = 0

    def _post(self, method: str, params: dict[str, Any] | None = None, notify: bool = False) -> dict[str, Any] | None:
        body: dict[str, Any] = {"jsonrpc": "2.0", "method": method, "params": params or {}}
        if not notify:
            self._rid += 1
            body["id"] = self._rid
        headers = {
            "Authorization": f"Bearer {self.bearer_key}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if self.sid:
            headers["Mcp-Session-Id"] = self.sid
        req = urllib.request.Request(self.url, data=json.dumps(body).encode("utf-8"), method="POST", headers=headers)
        with urllib.request.urlopen(req, timeout=30) as resp:
            self.sid = resp.headers.get("Mcp-Session-Id") or self.sid
            raw = resp.read().decode("utf-8", errors="replace")
        if not raw.strip():
            return None
        if raw.lstrip().startswith("{"):
            return json.loads(raw)
        data_lines = [ln[5:].strip() for ln in raw.splitlines() if ln.startswith("data:")]
        return json.loads(data_lines[-1]) if data_lines else None

    def initialize(self) -> None:
        self._post(
            "initialize",
            {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "memlog", "version": "1.0"}},
        )
        self._post("notifications/initialized", notify=True)

    def call(self, tool_name: str, arguments: dict[str, Any]) -> Any:
        res = self._post("tools/call", {"name": tool_name, "arguments": arguments})
        content = (res or {}).get("result", {}).get("content", [])
        text = "".join(c.get("text", "") for c in content if isinstance(c, dict))
        if not text.strip():
            return None
        try:
            return json.loads(text)
        except ValueError:
            return text


def _is_skipped_dm(chat: dict[str, Any], me_id: int | None) -> bool:
    cid = chat.get("chatId")
    if cid is None:
        return True
    if int(cid) in (777000, 93372553) or (me_id is not None and int(cid) == int(me_id)):
        return True
    uname = (chat.get("username") or "").strip().lower()
    if uname.endswith("bot"):
        return True
    title = (chat.get("title") or "").strip()
    if not title or BOT_TITLE_RE.search(title):
        return True
    return False


def sync_telegram_dms(
    vault_dir: Path,
    self_name: str = "Me",
    tz_offset_hours: int = 8,
    reader_url: str = "http://127.0.0.1:18766/mcp",
    secrets_path: Path | None = None,
    max_chats: int = 120,
    max_per_chat: int = 500,
    full_rebuild: bool = False,
) -> dict[str, Any]:
    """Incrementally sync personal 1-on-1 Telegram DMs into life.sqlite."""
    t0 = time.time()
    local_tz = timezone(timedelta(hours=tz_offset_hours))
    key = _load_reader_key(secrets_path)
    client = _LocalMcpClient(reader_url, key)
    client.initialize()

    me = client.call("get_me", {}) or {}
    me_id = me.get("userId")
    if self_name == "Me" and me.get("firstName"):
        self_name = str(me["firstName"])

    chats = client.call("list_chats", {"filter": "private", "limit": min(200, max(20, int(max_chats)))}) or []
    if not isinstance(chats, list):
        chats = []

    db_path = vault_dir / "life.sqlite"
    conn = open_db(db_path, readonly=False)

    cursors = (
        {}
        if full_rebuild
        else {
            r["scope"]: int(r["cursor"])
            for r in conn.execute("SELECT scope, cursor FROM sync_state WHERE source = 'telegram'").fetchall()
            if str(r["cursor"]).isdigit()
        }
    )

    chats_synced = 0
    chats_skipped = 0
    inserted = 0
    rows_batch: list[tuple] = []

    for chat in chats:
        if _is_skipped_dm(chat, me_id):
            chats_skipped += 1
            continue
        cid = int(chat["chatId"])
        title = (chat.get("title") or f"tg_{cid}").strip()
        tid = f"tg:{cid}"
        last_seen_id = cursors.get(tid, 0)
        newest_id = last_seen_id

        # Page backwards from latest until we hit last_seen_id or max_per_chat.
        # Note: TDLib often returns only 1 cached message when from_message_id=0,
        # so always follow up at least once with from_message_id=min_id.
        from_id = 0
        seen_ids: set[int] = set()
        collected: list[dict[str, Any]] = []
        pages = 0
        while len(collected) < max_per_chat and pages < 12:
            pages += 1
            page = client.call(
                "get_history",
                {"chat_id": cid, "limit": min(100, max_per_chat - len(collected)), "from_message_id": from_id},
            )
            if not isinstance(page, list) or not page:
                break
            hit_cursor = False
            new_in_page = 0
            min_id = None
            for m in page:
                mid = int(m.get("messageId") or 0)
                if min_id is None or mid < min_id:
                    min_id = mid
                if mid in seen_ids:
                    continue
                seen_ids.add(mid)
                if mid <= last_seen_id:
                    hit_cursor = True
                    continue
                if mid > newest_id:
                    newest_id = mid
                collected.append(m)
                new_in_page += 1
            if hit_cursor or min_id is None or min_id == from_id:
                break
            if pages > 1 and new_in_page == 0:
                break
            from_id = min_id

        if not collected:
            continue

        # Skip pure one-way broadcast bots (0 outgoing messages and >15 incoming)
        has_self = any(me_id is not None and m.get("senderId") == me_id for m in collected)
        if not has_self and last_seen_id == 0 and len(collected) >= 15:
            chats_skipped += 1
            continue

        chats_synced += 1
        for m in collected:
            mid = int(m.get("messageId") or 0)
            ts = int(m.get("date") or 0)
            if ts <= 0:
                continue
            dt = datetime.fromtimestamp(ts, tz=local_tz)
            sid_raw = m.get("senderId")
            is_self = 1 if (me_id is not None and sid_raw == me_id) else 0
            sender_name = self_name if is_self else (str(m.get("senderName") or title).strip() or title)
            txt = (m.get("text") or "").strip()
            media = m.get("mediaType")
            etype = "text"
            if not txt and media:
                etype = "photo" if media == "photo" else ("file" if media in ("document", "video", "voice", "audio") else "text")
                txt = f"[{media}]"
            elif media and txt:
                txt = f"[{media}] {txt}"
            if not txt:
                continue
            meta = {}
            if media:
                meta["media_type"] = media
            if m.get("replyToMessageId"):
                meta["reply_to"] = m["replyToMessageId"]
            rows_batch.append(
                (
                    "telegram",
                    f"{cid}:{mid}",
                    ts,
                    dt.strftime("%Y-%m-%d"),
                    dt.strftime("%H:%M:%S"),
                    tid,
                    title,
                    0,
                    str(sid_raw or ""),
                    sender_name,
                    is_self,
                    etype,
                    txt,
                    None,
                    None,
                    None,
                    json.dumps(meta, ensure_ascii=False) if meta else None,
                    "personal",
                )
            )
            inserted += 1

        if newest_id > last_seen_id:
            conn.execute(
                "INSERT OR REPLACE INTO sync_state(source, scope, cursor, updated_at) VALUES (?,?,?,?)",
                ("telegram", tid, str(newest_id), datetime.now(local_tz).isoformat()),
            )

    if rows_batch:
        conn.executemany(
            """
            INSERT OR IGNORE INTO events
            (source, source_id, ts, date_local, time_local, thread_id, thread_name, is_group,
             sender_id, sender_name, is_self, event_type, text, location_name, lat, lon, meta_json, category)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            rows_batch,
        )
        conn.commit()

    fts_added = sync_fts_incremental(conn, rebuild=False) if rows_batch else 0
    if rows_batch:
        rebuild_threads_table(conn)
    set_meta(conn, "last_telegram_sync_at", datetime.now(local_tz).isoformat())
    conn.commit()
    conn.close()

    return {
        "source": "telegram",
        "chats_scanned": len(chats),
        "chats_synced": chats_synced,
        "chats_skipped": chats_skipped,
        "events_inserted": inserted,
        "fts_added": fts_added,
        "elapsed_sec": round(time.time() - t0, 2),
    }
