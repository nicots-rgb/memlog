"""SQLite + CJK-aware FTS5 schema and read-only query engine for memlog."""

from __future__ import annotations

import json
import re
import sqlite3
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

RE_CJK = re.compile(r"([\u4e00-\u9fff\u3400-\u4dbf\uf900-\ufaff])")
RE_QUOTED = re.compile(r'"([^"]+)"')
RE_WORD_OR_CJK = re.compile(r"[\w\u4e00-\u9fff\u3400-\u4dbf\uf900-\ufaff]+", re.UNICODE)

SEARCHABLE_TYPES = (
    "text",
    "quote",
    "location",
    "link",
    "file",
    "transfer",
    "system",
    "moment",
    "photo",
    "email",
    "calendar",
    "note",
)

SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA temp_store = MEMORY;

CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT
);

CREATE TABLE IF NOT EXISTS sync_state (
    source TEXT NOT NULL,
    scope TEXT NOT NULL,
    cursor TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (source, scope)
);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    source_id TEXT NOT NULL,
    ts INTEGER NOT NULL,
    date_local TEXT NOT NULL,
    time_local TEXT NOT NULL,
    thread_id TEXT,
    thread_name TEXT,
    is_group INTEGER DEFAULT 0,
    sender_id TEXT,
    sender_name TEXT,
    is_self INTEGER DEFAULT 0,
    event_type TEXT NOT NULL,
    text TEXT,
    location_name TEXT,
    lat REAL,
    lon REAL,
    meta_json TEXT,
    UNIQUE(source, source_id)
);

CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts);
CREATE INDEX IF NOT EXISTS idx_events_date ON events(date_local);
CREATE INDEX IF NOT EXISTS idx_events_thread ON events(thread_id, ts);
CREATE INDEX IF NOT EXISTS idx_events_thread_name ON events(thread_name, ts);
CREATE INDEX IF NOT EXISTS idx_events_source_type ON events(source, event_type);
CREATE INDEX IF NOT EXISTS idx_events_self_date ON events(is_self, date_local);

CREATE VIRTUAL TABLE IF NOT EXISTS events_fts USING fts5(
    text,
    thread_name,
    sender_name,
    location_name,
    tokenize='unicode61 remove_diacritics 2'
);
"""


def cjk_pad(s: str | None) -> str:
    if not s:
        return ""
    return RE_CJK.sub(r" \1 ", s)


def open_db(db_path: Path, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        if not db_path.exists():
            raise FileNotFoundError(f"memlog database not found: {db_path}")
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        return conn
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA_SQL)
    return conn


def get_meta(conn: sqlite3.Connection, key: str, default: str = "") -> str:
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return str(row[0]) if row else default


def set_meta(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)", (key, value))


def sync_fts_incremental(conn: sqlite3.Connection, rebuild: bool = False) -> int:
    """Index any events not yet present in events_fts (or rebuild from scratch)."""
    if rebuild:
        conn.execute("DELETE FROM events_fts")
        last_id = 0
    else:
        last_id = int(get_meta(conn, "fts_last_event_id", "0") or "0")

    placeholders = ",".join("?" for _ in SEARCHABLE_TYPES)
    cur = conn.execute(
        f"SELECT id, text, thread_name, sender_name, location_name FROM events "
        f"WHERE id > ? AND event_type IN ({placeholders}) "
        f"AND (length(COALESCE(text, '')) > 0 OR length(COALESCE(location_name, '')) > 0) "
        f"ORDER BY id ASC",
        (last_id, *SEARCHABLE_TYPES),
    )

    batch = []
    added = 0
    max_id = last_id
    for row in cur:
        rid = row[0]
        max_id = rid
        batch.append((rid, cjk_pad(row[1]), cjk_pad(row[2]), cjk_pad(row[3]), cjk_pad(row[4])))
        if len(batch) >= 20000:
            conn.executemany(
                "INSERT OR REPLACE INTO events_fts(rowid, text, thread_name, sender_name, location_name) "
                "VALUES (?,?,?,?,?)",
                batch,
            )
            added += len(batch)
            batch.clear()
    if batch:
        conn.executemany(
            "INSERT OR REPLACE INTO events_fts(rowid, text, thread_name, sender_name, location_name) "
            "VALUES (?,?,?,?,?)",
            batch,
        )
        added += len(batch)

    if added > 0 or rebuild:
        if rebuild or added >= 10000:
            conn.execute("INSERT INTO events_fts(events_fts) VALUES ('optimize')")
        set_meta(conn, "fts_last_event_id", str(max_id))
        total_events = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        set_meta(conn, "total_events", str(total_events))
        conn.commit()
    return added


def build_fts_query(raw_query: str) -> str:
    """Turn a natural user/LLM query into a safe, CJK-aware FTS5 MATCH expression."""
    q = (raw_query or "").strip()
    if not q:
        return ""

    parts: list[str] = []
    # Extract explicit quoted phrases first
    pos = 0
    for m in RE_QUOTED.finditer(q):
        before = q[pos : m.start()]
        parts.extend(_tokenize_unquoted(before))
        phrase = cjk_pad(m.group(1)).strip()
        phrase = re.sub(r"\s+", " ", phrase).replace('"', "")
        if phrase:
            parts.append(f'"{phrase}"')
        pos = m.end()
    parts.extend(_tokenize_unquoted(q[pos:]))
    return " ".join(parts)


def _tokenize_unquoted(segment: str) -> list[str]:
    out: list[str] = []
    for tok in RE_WORD_OR_CJK.findall(segment):
        up = tok.upper()
        if up in ("OR", "AND", "NOT"):
            # Only keep boolean operators if there is already a left-hand term
            if out and out[-1] not in ("OR", "AND", "NOT"):
                out.append(up)
            continue
        if RE_CJK.search(tok):
            padded = re.sub(r"\s+", " ", cjk_pad(tok)).strip()
            out.append(f'"{padded}"')
        else:
            out.append(f'"{tok}"')
    # Trim trailing dangling boolean operator
    while out and out[-1] in ("OR", "AND", "NOT"):
        out.pop()
    return out


def _trim(s: str | None, max_len: int = 240) -> str:
    if not s:
        return ""
    s = re.sub(r"\s+", " ", s).strip()
    if len(s) <= max_len:
        return s
    return s[: max_len - 1] + "…"


def search_life(
    conn: sqlite3.Connection,
    query: str,
    person: str | None = None,
    source: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    self_only: bool = False,
    limit: int = 15,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    limit = max(1, min(int(limit), 50))
    fts_q = build_fts_query(query)
    if not fts_q:
        return {"error": "Empty query", "results": []}

    where = ["events_fts MATCH ?"]
    params: list[Any] = [fts_q]
    if person:
        like = f"%{person.strip()}%"
        where.append("(e.thread_name LIKE ? OR e.sender_name LIKE ?)")
        params.extend([like, like])
    if source:
        where.append("e.source = ?")
        params.append(source.strip())
    if date_from:
        where.append("e.date_local >= ?")
        params.append(date_from.strip())
    if date_to:
        where.append("e.date_local <= ?")
        params.append(date_to.strip())
    if self_only:
        where.append("e.is_self = 1")

    sql = f"""
        SELECT e.id, e.source, e.date_local, e.time_local, e.thread_name, e.is_group,
               e.sender_name, e.is_self, e.event_type, e.text, e.location_name
        FROM events_fts f
        JOIN events e ON e.id = f.rowid
        WHERE {' AND '.join(where)}
        ORDER BY bm25(events_fts)
        LIMIT ?
    """
    params.append(limit)
    rows = conn.execute(sql, params).fetchall()
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)

    results = []
    for r in rows:
        item = {
            "event_id": r["id"],
            "date": r["date_local"],
            "time": r["time_local"],
            "source": r["source"],
            "thread": r["thread_name"],
            "is_group": bool(r["is_group"]),
            "sender": r["sender_name"],
            "is_self": bool(r["is_self"]),
            "type": r["event_type"],
            "text": _trim(r["text"], 260),
        }
        if r["location_name"]:
            item["location"] = r["location_name"]
        results.append(item)

    return {
        "query": query,
        "fts_query": fts_q,
        "count": len(results),
        "elapsed_ms": elapsed_ms,
        "results": results,
    }


def day_snapshot(
    conn: sqlite3.Connection,
    date_str: str,
    window_days: int = 0,
    include_groups: bool = False,
    limit: int = 160,
    time_from: str | None = None,
    time_to: str | None = None,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    window_days = max(0, min(int(window_days), 7))
    limit = max(10, min(int(limit), 300))

    center = datetime.strptime(date_str.strip(), "%Y-%m-%d").date()
    d_start = (center - timedelta(days=window_days)).isoformat()
    d_end = (center + timedelta(days=window_days)).isoformat()

    # Optional HH:MM or HH:MM:SS slice within each day (mainly for drilling into afternoon/evening)
    t_from = (time_from or "").strip()
    t_to = (time_to or "").strip()
    if len(t_from) == 5:
        t_from += ":00"
    if len(t_to) == 5:
        t_to += ":59"

    # 1. Locations / photos / calendar / email anchors across the window
    anchors = conn.execute(
        """
        SELECT id, source, date_local, time_local, thread_name, sender_name, event_type, text, location_name, lat, lon
        FROM events
        WHERE date_local BETWEEN ? AND ?
          AND (location_name IS NOT NULL OR source IN ('photo', 'calendar', 'email', 'wechat_moments'))
        ORDER BY ts ASC
        LIMIT 40
        """,
        (d_start, d_end),
    ).fetchall()

    # 2. Active threads summary (separates 1-on-1 from noisy groups)
    threads_1to1 = conn.execute(
        """
        SELECT thread_name, COUNT(*) AS total, SUM(is_self) AS self_msgs
        FROM events
        WHERE date_local BETWEEN ? AND ? AND is_group = 0 AND source = 'wechat'
        GROUP BY thread_name
        ORDER BY self_msgs DESC, total DESC
        LIMIT 12
        """,
        (d_start, d_end),
    ).fetchall()

    threads_groups = conn.execute(
        """
        SELECT thread_name, COUNT(*) AS total, SUM(is_self) AS self_msgs
        FROM events
        WHERE date_local BETWEEN ? AND ? AND is_group = 1 AND source = 'wechat'
        GROUP BY thread_name
        ORDER BY self_msgs DESC, total DESC
        LIMIT 8
        """,
        (d_start, d_end),
    ).fetchall()

    # 3. High-signal message timeline (balanced per day so earlier days never starve center/later days)
    if include_groups:
        filter_sql = "event_type IN ('text','quote','location','link','transfer','file','moment','photo','email','calendar')"
    else:
        # Include all 1-on-1 messages (both sides) + your own messages in groups + any locations/non-chat anchors
        filter_sql = (
            "(is_group = 0 OR is_self = 1 OR location_name IS NOT NULL OR source != 'wechat') "
            "AND event_type IN ('text','quote','location','link','transfer','file','moment','photo','email','calendar')"
        )

    day_list = [(center + timedelta(days=delta)).isoformat() for delta in range(-window_days, window_days + 1)]
    if len(day_list) == 1:
        day_budgets = {day_list[0]: limit}
    else:
        # Give center day half the budget and split the rest across surrounding days
        center_budget = max(20, limit // 2)
        side_budget = max(10, (limit - center_budget) // (len(day_list) - 1))
        day_budgets = {d: (center_budget if d == center.isoformat() else side_budget) for d in day_list}

    rows = []
    truncated = False
    for d in day_list:
        b = day_budgets[d]
        d_where = [f"date_local = ?", filter_sql]
        d_params: list[Any] = [d]
        if t_from:
            d_where.append("time_local >= ?")
            d_params.append(t_from)
        if t_to:
            d_where.append("time_local <= ?")
            d_params.append(t_to)
        d_params.append(b + 1)
        d_rows = conn.execute(
            f"""
            SELECT id, source, date_local, time_local, thread_name, is_group, sender_name, is_self, event_type, text, location_name
            FROM events
            WHERE {' AND '.join(d_where)}
            ORDER BY ts ASC
            LIMIT ?
            """,
            d_params,
        ).fetchall()
        if len(d_rows) > b:
            truncated = True
            d_rows = d_rows[:b]
        rows.extend(d_rows)

    total_in_window = conn.execute(
        "SELECT COUNT(*), SUM(is_self) FROM events WHERE date_local BETWEEN ? AND ?",
        (d_start, d_end),
    ).fetchone()

    elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)

    return {
        "center_date": date_str,
        "range": f"{d_start} to {d_end}",
        "total_events_in_window": total_in_window[0] or 0,
        "self_events_in_window": total_in_window[1] or 0,
        "elapsed_ms": elapsed_ms,
        "anchors_and_locations": [
            {
                "event_id": r["id"],
                "date": r["date_local"],
                "time": r["time_local"],
                "source": r["source"],
                "thread": r["thread_name"],
                "sender": r["sender_name"],
                "type": r["event_type"],
                "location": r["location_name"],
                "lat": r["lat"],
                "lon": r["lon"],
                "text": _trim(r["text"], 180),
            }
            for r in anchors
        ],
        "active_1on1_chats": [
            {"thread": r["thread_name"], "total": r["total"], "from_self": r["self_msgs"] or 0}
            for r in threads_1to1
        ],
        "active_group_chats": [
            {"thread": r["thread_name"], "total": r["total"], "from_self": r["self_msgs"] or 0}
            for r in threads_groups
        ],
        "timeline": [
            {
                "event_id": r["id"],
                "date": r["date_local"],
                "time": r["time_local"],
                "thread": r["thread_name"],
                "is_group": bool(r["is_group"]),
                "sender": r["sender_name"],
                "type": r["event_type"],
                "text": _trim(r["text"], 220),
            }
            for r in rows
        ],
        "truncated": truncated,
    }


def get_thread_context(
    conn: sqlite3.Connection,
    event_id: int,
    before: int = 12,
    after: int = 12,
) -> dict[str, Any]:
    before = max(0, min(int(before), 40))
    after = max(0, min(int(after), 40))

    anchor = conn.execute(
        "SELECT id, source, ts, date_local, time_local, thread_id, thread_name, is_group, sender_name, is_self, event_type, text, location_name "
        "FROM events WHERE id = ?",
        (int(event_id),),
    ).fetchone()
    if not anchor:
        return {"error": f"Event {event_id} not found"}

    prev_rows = conn.execute(
        """
        SELECT id, date_local, time_local, sender_name, is_self, event_type, text, location_name
        FROM events
        WHERE thread_id = ? AND (ts < ? OR (ts = ? AND id < ?))
        ORDER BY ts DESC, id DESC
        LIMIT ?
        """,
        (anchor["thread_id"], anchor["ts"], anchor["ts"], anchor["id"], before),
    ).fetchall()
    prev_rows.reverse()

    next_rows = conn.execute(
        """
        SELECT id, date_local, time_local, sender_name, is_self, event_type, text, location_name
        FROM events
        WHERE thread_id = ? AND (ts > ? OR (ts = ? AND id > ?))
        ORDER BY ts ASC, id ASC
        LIMIT ?
        """,
        (anchor["thread_id"], anchor["ts"], anchor["ts"], anchor["id"], after),
    ).fetchall()

    def fmt(r, is_anchor: bool = False) -> dict[str, Any]:
        d = {
            "event_id": r["id"],
            "date": r["date_local"],
            "time": r["time_local"],
            "sender": r["sender_name"],
            "type": r["event_type"],
            "text": _trim(r["text"], 320),
        }
        if r["location_name"]:
            d["location"] = r["location_name"]
        if is_anchor:
            d["anchor"] = True
        return d

    messages = [fmt(r) for r in prev_rows] + [fmt(anchor, is_anchor=True)] + [fmt(r) for r in next_rows]
    return {
        "anchor_event_id": anchor["id"],
        "source": anchor["source"],
        "thread": anchor["thread_name"],
        "is_group": bool(anchor["is_group"]),
        "count": len(messages),
        "messages": messages,
    }


def person_summary(conn: sqlite3.Connection, name: str, limit: int = 15) -> dict[str, Any]:
    t0 = time.perf_counter()
    q = (name or "").strip()
    if not q:
        return {"error": "Empty name"}
    like = f"%{q}%"

    threads = conn.execute(
        """
        SELECT thread_id, thread_name, is_group,
               COUNT(*) AS total,
               SUM(is_self) AS from_self,
               MIN(date_local) AS first_date,
               MAX(date_local) AS last_date
        FROM events
        WHERE thread_name LIKE ? OR sender_name LIKE ?
        GROUP BY thread_id, thread_name, is_group
        ORDER BY is_group ASC, total DESC
        LIMIT 10
        """,
        (like, like),
    ).fetchall()

    if not threads:
        return {"query": q, "matched_threads": [], "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1)}

    primary = threads[0]
    by_year = conn.execute(
        """
        SELECT substr(date_local, 1, 4) AS yr, COUNT(*) AS total, SUM(is_self) AS from_self
        FROM events
        WHERE thread_id = ?
        GROUP BY yr
        ORDER BY yr ASC
        """,
        (primary["thread_id"],),
    ).fetchall()

    recent_locs = conn.execute(
        """
        SELECT id, date_local, time_local, sender_name, location_name
        FROM events
        WHERE thread_id = ? AND location_name IS NOT NULL
        ORDER BY ts DESC
        LIMIT 10
        """,
        (primary["thread_id"],),
    ).fetchall()

    recent_msgs = conn.execute(
        """
        SELECT id, date_local, time_local, sender_name, event_type, text
        FROM events
        WHERE thread_id = ? AND event_type IN ('text','quote','location','link')
        ORDER BY ts DESC
        LIMIT ?
        """,
        (primary["thread_id"], max(1, min(int(limit), 30))),
    ).fetchall()
    recent_msgs.reverse()

    return {
        "query": q,
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
        "matched_threads": [
            {
                "thread": r["thread_name"],
                "is_group": bool(r["is_group"]),
                "total": r["total"],
                "from_self": r["from_self"] or 0,
                "first_date": r["first_date"],
                "last_date": r["last_date"],
            }
            for r in threads
        ],
        "primary_thread": primary["thread_name"],
        "primary_by_year": [
            {"year": r["yr"], "total": r["total"], "from_self": r["from_self"] or 0}
            for r in by_year
        ],
        "recent_locations": [
            {
                "event_id": r["id"],
                "date": r["date_local"],
                "sender": r["sender_name"],
                "location": r["location_name"],
            }
            for r in recent_locs
        ],
        "recent_messages": [
            {
                "event_id": r["id"],
                "date": r["date_local"],
                "time": r["time_local"],
                "sender": r["sender_name"],
                "text": _trim(r["text"], 200),
            }
            for r in recent_msgs
        ],
    }


def on_this_day(conn: sqlite3.Connection, month_day: str, include_groups: bool = False) -> dict[str, Any]:
    t0 = time.perf_counter()
    md = month_day.strip()
    if not re.fullmatch(r"\d{2}-\d{2}", md):
        return {"error": "month_day must be in MM-DD format (e.g. '12-10')"}

    years = [
        r[0]
        for r in conn.execute(
            "SELECT DISTINCT substr(date_local, 1, 4) AS yr FROM events WHERE substr(date_local, 6, 5) = ? ORDER BY yr ASC",
            (md,),
        ).fetchall()
    ]

    entries = []
    for yr in years:
        d = f"{yr}-{md}"
        totals = conn.execute(
            "SELECT COUNT(*), SUM(is_self) FROM events WHERE date_local = ?",
            (d,),
        ).fetchone()
        top_chats = conn.execute(
            """
            SELECT thread_name, COUNT(*) AS c
            FROM events
            WHERE date_local = ? AND is_self = 1
            GROUP BY thread_name
            ORDER BY c DESC
            LIMIT 5
            """,
            (d,),
        ).fetchall()
        locs = conn.execute(
            "SELECT DISTINCT location_name FROM events WHERE date_local = ? AND location_name IS NOT NULL LIMIT 6",
            (d,),
        ).fetchall()

        sample_filter = "1=1" if include_groups else "(is_group = 0 OR is_self = 1)"
        samples = conn.execute(
            f"""
            SELECT id, time_local, thread_name, sender_name, text
            FROM events
            WHERE date_local = ? AND {sample_filter}
              AND event_type IN ('text','quote','location','photo','calendar','email','moment')
              AND length(COALESCE(text, '')) > 0
            ORDER BY ts ASC
            LIMIT 8
            """,
            (d,),
        ).fetchall()

        entries.append(
            {
                "date": d,
                "total_events": totals[0] or 0,
                "from_self": totals[1] or 0,
                "top_threads": [{"thread": r["thread_name"], "from_self": r["c"]} for r in top_chats],
                "locations": [r[0] for r in locs],
                "highlights": [
                    {
                        "event_id": r["id"],
                        "time": r["time_local"],
                        "thread": r["thread_name"],
                        "sender": r["sender_name"],
                        "text": _trim(r["text"], 140),
                    }
                    for r in samples
                ],
            }
        )

    return {
        "month_day": md,
        "years_found": len(entries),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
        "years": entries,
    }


def life_stats(conn: sqlite3.Connection) -> dict[str, Any]:
    total, self_cnt, min_d, max_d = conn.execute(
        "SELECT COUNT(*), SUM(is_self), MIN(date_local), MAX(date_local) FROM events"
    ).fetchone()
    by_source = conn.execute(
        "SELECT source, COUNT(*) AS c, MIN(date_local) AS mn, MAX(date_local) AS mx FROM events GROUP BY source ORDER BY c DESC"
    ).fetchall()
    by_year = conn.execute(
        "SELECT substr(date_local, 1, 4) AS yr, COUNT(*) AS c, SUM(is_self) AS s FROM events GROUP BY yr ORDER BY yr ASC"
    ).fetchall()
    loc_cnt = conn.execute("SELECT COUNT(*) FROM events WHERE location_name IS NOT NULL").fetchone()[0]
    top_people = conn.execute(
        """
        SELECT thread_name, COUNT(*) AS total, SUM(is_self) AS from_self, MIN(date_local) AS first_d, MAX(date_local) AS last_d
        FROM events
        WHERE is_group = 0 AND source = 'wechat'
        GROUP BY thread_name
        ORDER BY from_self DESC, total DESC
        LIMIT 12
        """
    ).fetchall()
    return {
        "total_events": total or 0,
        "self_events": self_cnt or 0,
        "location_events": loc_cnt or 0,
        "date_span": {"from": min_d, "to": max_d},
        "last_sync": get_meta(conn, "last_sync_at", ""),
        "sources": [
            {"source": r["source"], "events": r["c"], "from": r["mn"], "to": r["mx"]}
            for r in by_source
        ],
        "by_year": [
            {"year": r["yr"], "events": r["c"], "from_self": r["s"] or 0}
            for r in by_year
        ],
        "top_1on1_threads": [
            {
                "thread": r["thread_name"],
                "total": r["total"],
                "from_self": r["from_self"] or 0,
                "first_date": r["first_d"],
                "last_date": r["last_d"],
            }
            for r in top_people
        ],
    }
