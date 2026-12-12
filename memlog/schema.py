"""SQLite + CJK-aware FTS5 schema, discovery primitives, and curated profiles layer for memlog."""

from __future__ import annotations

import json
import re
import sqlite3
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from memlog.geo import haversine_km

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
    "drive",
    "note",
)

MEANINGFUL_TYPES = (
    "text",
    "quote",
    "location",
    "link",
    "transfer",
    "file",
    "moment",
    "photo",
    "email",
    "calendar",
    "drive",
)

CHAT_SOURCES = ("wechat", "telegram")
NON_PERSON_SOURCES = ("photo", "calendar", "gmail", "gdrive")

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
    category TEXT DEFAULT '',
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

CREATE TABLE IF NOT EXISTS threads (
    thread_id TEXT PRIMARY KEY,
    thread_name TEXT NOT NULL,
    source TEXT NOT NULL,
    is_group INTEGER NOT NULL DEFAULT 0,
    total INTEGER NOT NULL DEFAULT 0,
    from_self INTEGER NOT NULL DEFAULT 0,
    self_ratio REAL NOT NULL DEFAULT 0.0,
    first_date TEXT,
    last_date TEXT,
    active_days INTEGER NOT NULL DEFAULT 0,
    years_active INTEGER NOT NULL DEFAULT 0,
    msgs_per_active_day REAL NOT NULL DEFAULT 0.0,
    late_night_msgs INTEGER NOT NULL DEFAULT 0,
    late_night_ratio REAL NOT NULL DEFAULT 0.0,
    location_pins INTEGER NOT NULL DEFAULT 0,
    peak_month TEXT,
    peak_month_msgs INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_threads_name ON threads(thread_name);
CREATE INDEX IF NOT EXISTS idx_threads_total ON threads(is_group, total DESC);

CREATE TABLE IF NOT EXISTS profiles (
    key TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    title TEXT NOT NULL,
    relation TEXT DEFAULT '',
    thread_id TEXT,
    summary TEXT NOT NULL,
    facts_json TEXT NOT NULL DEFAULT '{}',
    aliases_json TEXT NOT NULL DEFAULT '[]',
    user_verified INTEGER NOT NULL DEFAULT 0,
    as_of_date TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_profiles_kind ON profiles(kind);
CREATE INDEX IF NOT EXISTS idx_profiles_title ON profiles(title);
CREATE INDEX IF NOT EXISTS idx_profiles_thread ON profiles(thread_id);

CREATE TABLE IF NOT EXISTS profile_revisions (
    rev_id INTEGER PRIMARY KEY AUTOINCREMENT,
    key TEXT NOT NULL,
    title TEXT NOT NULL,
    relation TEXT DEFAULT '',
    summary TEXT NOT NULL,
    facts_json TEXT NOT NULL,
    user_verified INTEGER NOT NULL,
    as_of_date TEXT NOT NULL,
    archived_at TEXT NOT NULL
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
        conn = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        return conn
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA_SQL)
    _ensure_v1_migrations(conn)
    return conn


def _has_col(conn: sqlite3.Connection, table: str, col: str) -> bool:
    try:
        cols = {r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        return col in cols
    except Exception:
        return False


def _ensure_v1_migrations(conn: sqlite3.Connection) -> None:
    """Idempotently migrate pre-v1.0 databases to include category + aliases columns."""
    if not _has_col(conn, "events", "category"):
        conn.execute("ALTER TABLE events ADD COLUMN category TEXT DEFAULT ''")
    if not _has_col(conn, "profiles", "aliases_json"):
        conn.execute("ALTER TABLE profiles ADD COLUMN aliases_json TEXT NOT NULL DEFAULT '[]'")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_source_cat ON events(source, category)")
    conn.commit()


def get_meta(conn: sqlite3.Connection, key: str, default: str = "") -> str:
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return str(row[0]) if row else default


def set_meta(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)", (key, value))


def _has_table(conn: sqlite3.Connection, name: str) -> bool:
    return (
        conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone()
        is not None
    )


def rebuild_threads_table(conn: sqlite3.Connection) -> int:
    """Recompute fast per-thread behavioral summary table (~1-2s for 600K events)."""
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS threads (
            thread_id TEXT PRIMARY KEY,
            thread_name TEXT NOT NULL,
            source TEXT NOT NULL,
            is_group INTEGER NOT NULL DEFAULT 0,
            total INTEGER NOT NULL DEFAULT 0,
            from_self INTEGER NOT NULL DEFAULT 0,
            self_ratio REAL NOT NULL DEFAULT 0.0,
            first_date TEXT,
            last_date TEXT,
            active_days INTEGER NOT NULL DEFAULT 0,
            years_active INTEGER NOT NULL DEFAULT 0,
            msgs_per_active_day REAL NOT NULL DEFAULT 0.0,
            late_night_msgs INTEGER NOT NULL DEFAULT 0,
            late_night_ratio REAL NOT NULL DEFAULT 0.0,
            location_pins INTEGER NOT NULL DEFAULT 0,
            peak_month TEXT,
            peak_month_msgs INTEGER NOT NULL DEFAULT 0
        );
        DELETE FROM threads;
        """
    )

    # Peak month per thread
    peak_map: dict[str, tuple[str, int]] = {}
    for tid, ym, cnt in conn.execute(
        """
        SELECT thread_id, substr(date_local, 1, 7) AS ym, COUNT(*) AS c
        FROM events
        WHERE thread_id IS NOT NULL
        GROUP BY thread_id, ym
        """
    ):
        prev = peak_map.get(tid)
        if prev is None or cnt > prev[1]:
            peak_map[tid] = (ym, cnt)

    rows = conn.execute(
        """
        SELECT
            thread_id,
            MAX(thread_name) AS thread_name,
            MAX(source) AS source,
            MAX(is_group) AS is_group,
            COUNT(*) AS total,
            SUM(is_self) AS from_self,
            MIN(date_local) AS first_date,
            MAX(date_local) AS last_date,
            COUNT(DISTINCT date_local) AS active_days,
            COUNT(DISTINCT substr(date_local, 1, 4)) AS years_active,
            SUM(CASE WHEN time_local >= '23:00:00' OR time_local < '03:00:00' THEN 1 ELSE 0 END) AS late_night_msgs,
            SUM(CASE WHEN location_name IS NOT NULL THEN 1 ELSE 0 END) AS location_pins
        FROM events
        WHERE thread_id IS NOT NULL
        GROUP BY thread_id
        """
    ).fetchall()

    to_insert = []
    for r in rows:
        tid = r["thread_id"]
        total = r["total"] or 0
        from_self = r["from_self"] or 0
        active_days = r["active_days"] or 1
        late_n = r["late_night_msgs"] or 0
        pm, pm_c = peak_map.get(tid, ("", 0))
        to_insert.append(
            (
                tid,
                r["thread_name"] or tid,
                r["source"] or "unknown",
                r["is_group"] or 0,
                total,
                from_self,
                round(from_self / total, 3) if total else 0.0,
                r["first_date"],
                r["last_date"],
                r["active_days"] or 0,
                r["years_active"] or 0,
                round(total / active_days, 2),
                late_n,
                round(late_n / total, 3) if total else 0.0,
                r["location_pins"] or 0,
                pm,
                pm_c,
            )
        )

    conn.executemany(
        """
        INSERT INTO threads
        (thread_id, thread_name, source, is_group, total, from_self, self_ratio,
         first_date, last_date, active_days, years_active, msgs_per_active_day,
         late_night_msgs, late_night_ratio, location_pins, peak_month, peak_month_msgs)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        to_insert,
    )
    set_meta(conn, "threads_rebuilt_at", datetime.now(timezone.utc).isoformat())
    conn.commit()
    return len(to_insert)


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


def build_fts_query(raw_query: str, text_only: bool = False) -> str:
    """Turn a natural user/LLM query into a safe, CJK-aware FTS5 MATCH expression."""
    q = (raw_query or "").strip()
    if not q:
        return ""

    parts: list[str] = []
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
    expr = " ".join(parts).strip()
    if not expr:
        return ""
    if text_only:
        return f"{{text location_name}} : ({expr})"
    return expr


def _tokenize_unquoted(segment: str) -> list[str]:
    out: list[str] = []
    for tok in RE_WORD_OR_CJK.findall(segment):
        up = tok.upper()
        if up in ("OR", "AND", "NOT"):
            if out and out[-1] not in ("OR", "AND", "NOT"):
                out.append(up)
            continue
        if RE_CJK.search(tok):
            padded = re.sub(r"\s+", " ", cjk_pad(tok)).strip()
            out.append(f'"{padded}"')
        else:
            out.append(f'"{tok}"')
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


def _adjacent_messages(
    conn: sqlite3.Connection,
    thread_id: str | None,
    ts: int,
    event_id: int,
    window: int = 2,
) -> list[dict[str, Any]]:
    if not thread_id or window <= 0:
        return []
    prev_rows = conn.execute(
        """
        SELECT id, date_local, time_local, sender_name, event_type, text
        FROM events
        WHERE thread_id = ? AND (ts < ? OR (ts = ? AND id < ?))
          AND length(COALESCE(text, '')) > 0
        ORDER BY ts DESC, id DESC
        LIMIT ?
        """,
        (thread_id, ts, ts, event_id, window),
    ).fetchall()
    prev_rows.reverse()
    next_rows = conn.execute(
        """
        SELECT id, date_local, time_local, sender_name, event_type, text
        FROM events
        WHERE thread_id = ? AND (ts > ? OR (ts = ? AND id > ?))
          AND length(COALESCE(text, '')) > 0
        ORDER BY ts ASC, id ASC
        LIMIT ?
        """,
        (thread_id, ts, ts, event_id, window),
    ).fetchall()
    return [
        {
            "event_id": r["id"],
            "date": r["date_local"],
            "time": r["time_local"],
            "sender": r["sender_name"],
            "text": _trim(r["text"], 160),
        }
        for r in [*prev_rows, *next_rows]
    ]


def _word_boundary_match(needle: str, haystack: str) -> bool:
    if not needle or not haystack:
        return False
    return re.search(rf"(?i)(?:^|[\s_\-\.\(\)\[\]/,:;@]){re.escape(needle)}(?:$|[\s_\-\.\(\)\[\]/,:;@])", haystack) is not None


def _profile_aliases_for_query(conn: sqlite3.Connection, q: str) -> list[dict[str, Any]]:
    """Find saved person profiles matching title, key, or any stored alias."""
    if not _has_table(conn, "profiles"):
        return []
    ql = q.strip().lower()
    if not ql:
        return []
    has_aliases = _has_col(conn, "profiles", "aliases_json")
    rows = conn.execute(
        "SELECT * FROM profiles WHERE kind = 'person' ORDER BY user_verified DESC, updated_at DESC"
    ).fetchall()
    hits: list[dict[str, Any]] = []
    for r in rows:
        title_l = (r["title"] or "").strip().lower()
        key_l = (r["key"] or "").strip().lower()
        aliases: list[str] = []
        if has_aliases:
            try:
                aliases = [str(a).strip() for a in json.loads(r["aliases_json"] or "[]") if str(a).strip()]
            except Exception:
                aliases = []
        alias_ls = [a.lower() for a in aliases]
        if ql == title_l or ql == key_l or f"person:{_slug(q)}" == key_l or ql in alias_ls:
            hits.append({"row": r, "aliases": aliases, "match": "profile_alias"})
    return hits


def resolve_person(conn: sqlite3.Connection, person: str, limit: int = 10) -> dict[str, Any]:
    """Resolve a natural name or alias to ranked candidate threads across chat sources.

    Ranking: (0) saved profile/alias match, (1) exact thread_name, (2) word-boundary match,
    (3) substring match; within each tier, 1-on-1 precedes groups and higher volume wins.
    """
    t0 = time.perf_counter()
    q = (person or "").strip()
    if not q:
        return {"error": "Empty person query", "candidates": []}
    limit = max(1, min(int(limit), 30))
    ql = q.lower()
    like = f"%{q}%"

    candidates_map: dict[str, dict[str, Any]] = {}

    def _add_thread_row(row: sqlite3.Row, rank: int, reason: str, profile_key: str | None = None, aliases: list[str] | None = None) -> None:
        tid = row["thread_id"]
        if not tid:
            return
        entry = {
            "thread_id": tid,
            "thread": row["thread_name"],
            "source": row["source"] if "source" in row.keys() else "wechat",
            "is_group": bool(row["is_group"]),
            "total": row["total"] or 0,
            "from_self": row["from_self"] or 0,
            "first_date": row["first_date"],
            "last_date": row["last_date"],
            "match_reason": reason,
            "_rank": rank,
        }
        if profile_key:
            entry["profile_key"] = profile_key
        if aliases:
            entry["aliases"] = aliases
        prev = candidates_map.get(tid)
        if prev is None or rank < prev["_rank"]:
            candidates_map[tid] = entry

    # Tier 0: saved profile exact/alias match -> fetch its bound thread_id directly
    prof_hits = _profile_aliases_for_query(conn, q)
    for ph in prof_hits:
        pr = ph["row"]
        tid = pr["thread_id"]
        if tid:
            if _has_table(conn, "threads"):
                tr = conn.execute("SELECT * FROM threads WHERE thread_id = ?", (tid,)).fetchone()
            else:
                tr = conn.execute(
                    "SELECT thread_id, MAX(thread_name) AS thread_name, MAX(source) AS source, MAX(is_group) AS is_group, "
                    "COUNT(*) AS total, SUM(is_self) AS from_self, MIN(date_local) AS first_date, MAX(date_local) AS last_date "
                    "FROM events WHERE thread_id = ? GROUP BY thread_id",
                    (tid,),
                ).fetchone()
            if tr:
                _add_thread_row(tr, 0, "profile_alias", profile_key=pr["key"], aliases=ph["aliases"])

    # Tier 1-3: scan matching threads from threads table (or events fallback)
    non_person_ph = ",".join("?" for _ in NON_PERSON_SOURCES)
    if _has_table(conn, "threads"):
        trows = conn.execute(
            f"SELECT * FROM threads WHERE thread_name LIKE ? AND source NOT IN ({non_person_ph}) ORDER BY is_group ASC, total DESC LIMIT 60",
            (like, *NON_PERSON_SOURCES),
        ).fetchall()
    else:
        trows = conn.execute(
            f"""
            SELECT thread_id, MAX(thread_name) AS thread_name, MAX(source) AS source, MAX(is_group) AS is_group,
                   COUNT(*) AS total, SUM(is_self) AS from_self,
                   MIN(date_local) AS first_date, MAX(date_local) AS last_date
            FROM events
            WHERE thread_name LIKE ? AND source NOT IN ({non_person_ph})
            GROUP BY thread_id
            ORDER BY is_group ASC, total DESC
            LIMIT 60
            """,
            (like, *NON_PERSON_SOURCES),
        ).fetchall()

    for tr in trows:
        tname = tr["thread_name"] or ""
        if tname.lower() == ql:
            rank, reason = 1, "exact"
        elif _word_boundary_match(q, tname):
            rank, reason = 2, "word_boundary"
        else:
            rank, reason = 3, "substring"
        _add_thread_row(tr, rank, reason)

    ranked = sorted(
        candidates_map.values(),
        key=lambda c: (c["_rank"], 1 if c["is_group"] else 0, -(c["total"] or 0)),
    )[:limit]

    # Clean internal sort key
    for c in ranked:
        c.pop("_rank", None)

    # Check if top candidate looks weak/ambiguous (e.g., low volume decoy when real person has an emoji/nickname handle)
    ambiguous = False
    if not ranked:
        ambiguous = True
    elif len(ranked) > 1 and ranked[0]["match_reason"] != "profile_alias":
        top1on1 = [c for c in ranked if not c["is_group"]]
        if len(top1on1) > 1 and top1on1[0]["total"] < 20 and top1on1[1]["total"] >= top1on1[0]["total"] * 5:
            ambiguous = True
    elif ranked[0]["match_reason"] == "substring" and ranked[0]["total"] < 15:
        ambiguous = True

    return {
        "query": q,
        "ambiguous": ambiguous,
        "count": len(ranked),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
        "candidates": ranked,
    }


def _resolve_person_thread(conn: sqlite3.Connection, name: str) -> sqlite3.Row | None:
    """Resolve a fuzzy person/chat name or saved alias to the best matching thread row."""
    res = resolve_person(conn, name, limit=1)
    cands = res.get("candidates") or []
    if not cands:
        return None
    tid = cands[0]["thread_id"]
    if _has_table(conn, "threads"):
        tr = conn.execute("SELECT * FROM threads WHERE thread_id = ?", (tid,)).fetchone()
        if tr:
            return tr
    return conn.execute(
        """
        SELECT thread_id, MAX(thread_name) AS thread_name, MAX(source) AS source, MAX(is_group) AS is_group,
               COUNT(*) AS total, SUM(is_self) AS from_self,
               MIN(date_local) AS first_date, MAX(date_local) AS last_date
        FROM events
        WHERE thread_id = ?
        GROUP BY thread_id
        """,
        (tid,),
    ).fetchone()


def search_life(
    conn: sqlite3.Connection,
    query: str,
    person: str | None = None,
    exclude_person: str | None = None,
    source: str | None = None,
    sources: list[str] | None = None,
    category: str | None = None,
    exclude_categories: list[str] | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    self_only: bool = False,
    text_only: bool = False,
    with_context: bool = False,
    group_by: str | None = None,
    include_groups: bool = True,
    offset: int = 0,
    limit: int = 15,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    limit = max(1, min(int(limit), 50))
    offset = max(0, int(offset))
    fts_q = build_fts_query(query, text_only=text_only)
    if not fts_q:
        return {"error": "Empty query", "results": []}

    has_cat = _has_col(conn, "events", "category")
    base_where = ["events_fts MATCH ?"]
    base_params: list[Any] = [fts_q]
    if person:
        # Resolve alias if one exists so searching person="Robert" also finds bound thread
        resolved = _resolve_person_thread(conn, person)
        like = f"%{person.strip()}%"
        if resolved and resolved["thread_name"] and resolved["thread_name"].lower() != person.strip().lower():
            base_where.append("(e.thread_id = ? OR e.thread_name LIKE ? OR e.sender_name LIKE ?)")
            base_params.extend([resolved["thread_id"], like, like])
        else:
            base_where.append("(e.thread_name LIKE ? OR e.sender_name LIKE ?)")
            base_params.extend([like, like])
    if exclude_person:
        ex_like = f"%{exclude_person.strip()}%"
        base_where.append("COALESCE(e.thread_name, '') NOT LIKE ?")
        base_params.append(ex_like)
    if date_from:
        base_where.append("e.date_local >= ?")
        base_params.append(date_from.strip())
    if date_to:
        base_where.append("e.date_local <= ?")
        base_params.append(date_to.strip())
    if self_only:
        base_where.append("e.is_self = 1")
    if not include_groups:
        base_where.append("e.is_group = 0")
    if has_cat and category:
        base_where.append("COALESCE(e.category, '') = ?")
        base_params.append(category.strip().lower())
    if has_cat and exclude_categories:
        ex_cats = [c.strip().lower() for c in exclude_categories if c and c.strip()]
        if ex_cats:
            ph = ",".join("?" for _ in ex_cats)
            base_where.append(f"COALESCE(e.category, '') NOT IN ({ph})")
            base_params.extend(ex_cats)

    # Lightweight per-source hit counts BEFORE source filter so caller can triage across all sources
    src_counts_rows = conn.execute(
        f"""
        SELECT e.source, COUNT(*) AS c
        FROM events_fts f
        JOIN events e ON e.id = f.rowid
        WHERE {' AND '.join(base_where)}
        GROUP BY e.source
        """,
        base_params,
    ).fetchall()
    hits_by_source = {r["source"]: r["c"] for r in src_counts_rows}

    where = list(base_where)
    params = list(base_params)
    src_list: list[str] = []
    if sources:
        src_list.extend(s.strip().lower() for s in sources if s and s.strip())
    if source and source.strip():
        src_list.append(source.strip().lower())
    if src_list:
        uniq_src = sorted(set(src_list))
        ph = ",".join("?" for _ in uniq_src)
        where.append(f"e.source IN ({ph})")
        params.extend(uniq_src)

    where_sql = " AND ".join(where)

    if group_by == "thread":
        sql = f"""
            SELECT
                e.thread_id,
                MAX(e.thread_name) AS thread_name,
                MAX(e.source) AS source,
                MAX(e.is_group) AS is_group,
                COUNT(*) AS hits,
                SUM(e.is_self) AS from_self_hits,
                MIN(e.date_local) AS first_hit,
                MAX(e.date_local) AS last_hit
            FROM events_fts f
            JOIN events e ON e.id = f.rowid
            WHERE {where_sql}
            GROUP BY e.thread_id
            ORDER BY hits DESC
            LIMIT ? OFFSET ?
        """
        rows = conn.execute(sql, [*params, limit + 1, offset]).fetchall()
        truncated = len(rows) > limit
        rows = rows[:limit]
        grouped = []
        for r in rows:
            samples = conn.execute(
                f"""
                SELECT e.id, e.date_local, e.sender_name, e.text
                FROM events_fts f
                JOIN events e ON e.id = f.rowid
                WHERE {where_sql} AND e.thread_id = ?
                ORDER BY bm25(events_fts)
                LIMIT 2
                """,
                [*params, r["thread_id"]],
            ).fetchall()
            grouped.append(
                {
                    "thread": r["thread_name"],
                    "source": r["source"],
                    "is_group": bool(r["is_group"]),
                    "hits": r["hits"],
                    "from_self_hits": r["from_self_hits"] or 0,
                    "first_hit": r["first_hit"],
                    "last_hit": r["last_hit"],
                    "samples": [
                        {
                            "event_id": s["id"],
                            "date": s["date_local"],
                            "sender": s["sender_name"],
                            "text": _trim(s["text"], 140),
                        }
                        for s in samples
                    ],
                }
            )
        out_grp: dict[str, Any] = {
            "query": query,
            "fts_query": fts_q,
            "group_by": "thread",
            "hits_by_source": hits_by_source,
            "threads_matched": len(grouped),
            "truncated": truncated,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
            "results": grouped,
        }
        if truncated:
            out_grp["next_offset"] = offset + limit
        return out_grp

    cat_col = ", e.category" if has_cat else ""
    sql = f"""
        SELECT e.id, e.source, e.ts, e.date_local, e.time_local, e.thread_id, e.thread_name, e.is_group,
               e.sender_name, e.is_self, e.event_type, e.text, e.location_name{cat_col}
        FROM events_fts f
        JOIN events e ON e.id = f.rowid
        WHERE {where_sql}
        ORDER BY bm25(events_fts)
        LIMIT ? OFFSET ?
    """
    rows = conn.execute(sql, [*params, limit + 1, offset]).fetchall()
    truncated = len(rows) > limit
    rows = rows[:limit]
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)

    results = []
    for r in rows:
        item: dict[str, Any] = {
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
        if has_cat and r["category"]:
            item["category"] = r["category"]
        if r["location_name"]:
            item["location"] = r["location_name"]
        if with_context and r["source"] in CHAT_SOURCES:
            item["context"] = _adjacent_messages(conn, r["thread_id"], int(r["ts"]), int(r["id"]), window=2)
        results.append(item)

    out_res: dict[str, Any] = {
        "query": query,
        "fts_query": fts_q,
        "hits_by_source": hits_by_source,
        "count": len(results),
        "truncated": truncated,
        "elapsed_ms": elapsed_ms,
        "results": results,
    }
    if truncated:
        out_res["next_offset"] = offset + limit
    return out_res


def list_people(
    conn: sqlite3.Connection,
    sort_by: str = "total",
    date_from: str | None = None,
    date_to: str | None = None,
    min_messages: int = 30,
    min_active_days: int = 1,
    max_active_days: int | None = None,
    min_self_ratio: float | None = None,
    max_self_ratio: float | None = None,
    include_groups: bool = False,
    limit: int = 30,
) -> dict[str, Any]:
    """List contacts with behavioral stats (burst intensity, late-night ratio, longevity, locations)."""
    t0 = time.perf_counter()
    limit = max(1, min(int(limit), 100))
    min_messages = max(1, int(min_messages))
    min_active_days = max(1, int(min_active_days))

    order_map = {
        "total": "total DESC",
        "burst": "msgs_per_active_day DESC, total DESC",
        "late_night": "late_night_ratio DESC, total DESC",
        "recent": "last_date DESC, total DESC",
        "first_contact": "first_date ASC, total DESC",
        "longevity": "active_days DESC, total DESC",
    }
    order_sql = order_map.get(sort_by, "total DESC")

    non_person_ph = ",".join("?" for _ in NON_PERSON_SOURCES)
    use_fast_table = _has_table(conn, "threads") and not date_from and not date_to
    if use_fast_table:
        conds = [f"source NOT IN ({non_person_ph})", "total >= ?", "active_days >= ?"]
        params: list[Any] = [*NON_PERSON_SOURCES, min_messages, min_active_days]
        if not include_groups:
            conds.append("is_group = 0")
        if max_active_days is not None:
            conds.append("active_days <= ?")
            params.append(int(max_active_days))
        if min_self_ratio is not None:
            conds.append("self_ratio >= ?")
            params.append(float(min_self_ratio))
        if max_self_ratio is not None:
            conds.append("self_ratio <= ?")
            params.append(float(max_self_ratio))
        params.append(limit)
        rows = conn.execute(
            f"SELECT * FROM threads WHERE {' AND '.join(conds)} ORDER BY {order_sql} LIMIT ?",
            params,
        ).fetchall()
        people = [
            {
                "thread": r["thread_name"],
                "source": r["source"],
                "is_group": bool(r["is_group"]),
                "total": r["total"],
                "from_self": r["from_self"],
                "self_ratio": r["self_ratio"],
                "first_date": r["first_date"],
                "last_date": r["last_date"],
                "active_days": r["active_days"],
                "years_active": r["years_active"],
                "msgs_per_active_day": r["msgs_per_active_day"],
                "late_night_ratio": r["late_night_ratio"],
                "location_pins": r["location_pins"],
                "peak_month": r["peak_month"],
                "peak_month_msgs": r["peak_month_msgs"],
            }
            for r in rows
        ]
    else:
        where = ["thread_id IS NOT NULL", f"source NOT IN ({non_person_ph})"]
        params = list(NON_PERSON_SOURCES)
        if not include_groups:
            where.append("is_group = 0")
        if date_from:
            where.append("date_local >= ?")
            params.append(date_from.strip())
        if date_to:
            where.append("date_local <= ?")
            params.append(date_to.strip())

        having = ["total >= ?", "active_days >= ?"]
        h_params: list[Any] = [min_messages, min_active_days]
        if max_active_days is not None:
            having.append("active_days <= ?")
            h_params.append(int(max_active_days))
        if min_self_ratio is not None:
            having.append("self_ratio >= ?")
            h_params.append(float(min_self_ratio))
        if max_self_ratio is not None:
            having.append("self_ratio <= ?")
            h_params.append(float(max_self_ratio))

        sql = f"""
            SELECT
                thread_id,
                MAX(thread_name) AS thread_name,
                MAX(is_group) AS is_group,
                COUNT(*) AS total,
                SUM(is_self) AS from_self,
                ROUND(CAST(SUM(is_self) AS REAL) / COUNT(*), 3) AS self_ratio,
                MIN(date_local) AS first_date,
                MAX(date_local) AS last_date,
                COUNT(DISTINCT date_local) AS active_days,
                COUNT(DISTINCT substr(date_local, 1, 4)) AS years_active,
                ROUND(CAST(COUNT(*) AS REAL) / COUNT(DISTINCT date_local), 2) AS msgs_per_active_day,
                ROUND(CAST(SUM(CASE WHEN time_local >= '23:00:00' OR time_local < '03:00:00' THEN 1 ELSE 0 END) AS REAL) / COUNT(*), 3) AS late_night_ratio,
                SUM(CASE WHEN location_name IS NOT NULL THEN 1 ELSE 0 END) AS location_pins
            FROM events
            WHERE {' AND '.join(where)}
            GROUP BY thread_id
            HAVING {' AND '.join(having)}
            ORDER BY {order_sql}
            LIMIT ?
        """
        rows = conn.execute(sql, [*params, *h_params, limit]).fetchall()
        people = [
            {
                "thread": r["thread_name"],
                "is_group": bool(r["is_group"]),
                "total": r["total"],
                "from_self": r["from_self"] or 0,
                "self_ratio": r["self_ratio"] or 0.0,
                "first_date": r["first_date"],
                "last_date": r["last_date"],
                "active_days": r["active_days"],
                "years_active": r["years_active"],
                "msgs_per_active_day": r["msgs_per_active_day"],
                "late_night_ratio": r["late_night_ratio"] or 0.0,
                "location_pins": r["location_pins"] or 0,
            }
            for r in rows
        ]

    # Attach saved relation tags from profiles if available
    if _has_table(conn, "profiles") and people:
        profs = {
            (r["title"] or "").lower(): (r["relation"], bool(r["user_verified"]))
            for r in conn.execute("SELECT title, relation, user_verified FROM profiles WHERE kind = 'person'").fetchall()
        }
        for p in people:
            hit = profs.get((p["thread"] or "").lower())
            if hit:
                p["saved_relation"] = hit[0]
                p["user_verified"] = hit[1]

    return {
        "sort_by": sort_by,
        "date_from": date_from,
        "date_to": date_to,
        "min_messages": min_messages,
        "count": len(people),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
        "people": people,
    }


def thread_timeline(
    conn: sqlite3.Connection,
    person: str,
    mode: str = "arc",
    date_from: str | None = None,
    date_to: str | None = None,
    offset: int = 0,
    limit: int = 60,
) -> dict[str, Any]:
    """Sample a person's full relationship arc or read chronologically over a date slice."""
    t0 = time.perf_counter()
    limit = max(12, min(int(limit), 180))
    offset = max(0, int(offset))
    trow = _resolve_person_thread(conn, person)
    if not trow:
        return {"error": f"No thread matching '{person}'"}

    tid = trow["thread_id"]
    tname = trow["thread_name"]
    placeholders = ",".join("?" for _ in MEANINGFUL_TYPES)
    where = [f"thread_id = ?", f"event_type IN ({placeholders})", "length(COALESCE(text, '')) > 0"]
    params: list[Any] = [tid, *MEANINGFUL_TYPES]
    if date_from:
        where.append("date_local >= ?")
        params.append(date_from.strip())
    if date_to:
        where.append("date_local <= ?")
        params.append(date_to.strip())
    where_sql = " AND ".join(where)

    locations = conn.execute(
        f"SELECT id, ts, date_local, time_local, sender_name, location_name FROM events "
        f"WHERE thread_id = ? AND location_name IS NOT NULL "
        f"{'AND date_local >= ?' if date_from else ''} {'AND date_local <= ?' if date_to else ''} "
        f"ORDER BY ts ASC LIMIT 25",
        [tid] + ([date_from.strip()] if date_from else []) + ([date_to.strip()] if date_to else []),
    ).fetchall()

    loc_items = [
        {
            "event_id": r["id"],
            "date": r["date_local"],
            "time": r["time_local"],
            "sender": r["sender_name"],
            "location": r["location_name"],
            "context": _adjacent_messages(conn, tid, int(r["ts"]), int(r["id"]), window=1),
        }
        for r in locations
    ]

    if mode == "chronological":
        total_matching = conn.execute(f"SELECT COUNT(*) FROM events WHERE {where_sql}", params).fetchone()[0]
        rows = conn.execute(
            f"SELECT id, date_local, time_local, sender_name, event_type, text, location_name "
            f"FROM events WHERE {where_sql} ORDER BY ts ASC, id ASC LIMIT ? OFFSET ?",
            [*params, limit + 1, offset],
        ).fetchall()
        truncated = len(rows) > limit
        rows = rows[:limit]
        out_c: dict[str, Any] = {
            "thread": tname,
            "mode": "chronological",
            "date_from": date_from,
            "date_to": date_to,
            "total_matching": total_matching,
            "offset": offset,
            "count": len(rows),
            "truncated": truncated,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
            "locations": loc_items,
            "messages": [
                {
                    "event_id": r["id"],
                    "date": r["date_local"],
                    "time": r["time_local"],
                    "sender": r["sender_name"],
                    "type": r["event_type"],
                    "text": _trim(r["text"], 220),
                }
                for r in rows
            ],
        }
        if truncated:
            out_c["next_offset"] = offset + limit
        return out_c

    # mode == "arc": sample evenly across the entire lifespan in coherent multi-turn windows
    total_meaningful = conn.execute(f"SELECT COUNT(*) FROM events WHERE {where_sql}", params).fetchone()[0]
    if total_meaningful <= limit:
        rows = conn.execute(
            f"SELECT id, date_local, time_local, sender_name, event_type, text "
            f"FROM events WHERE {where_sql} ORDER BY ts ASC, id ASC",
            params,
        ).fetchall()
        segments = [
            {
                "phase": "full_thread",
                "messages": [
                    {
                        "event_id": r["id"],
                        "date": r["date_local"],
                        "time": r["time_local"],
                        "sender": r["sender_name"],
                        "type": r["event_type"],
                        "text": _trim(r["text"], 220),
                    }
                    for r in rows
                ],
            }
        ]
    else:
        labels = ["opening", "early", "mid_early", "mid_late", "late", "closing"]
        n_seg = len(labels)
        per_seg = max(4, limit // n_seg)
        segments = []
        seen_ids: set[int] = set()
        for i, lbl in enumerate(labels):
            if i == 0:
                offset = 0
            elif i == n_seg - 1:
                offset = max(0, total_meaningful - per_seg)
            else:
                offset = int((total_meaningful - per_seg) * (i / (n_seg - 1)))
            seg_rows = conn.execute(
                f"SELECT id, date_local, time_local, sender_name, event_type, text "
                f"FROM events WHERE {where_sql} ORDER BY ts ASC, id ASC LIMIT ? OFFSET ?",
                [*params, per_seg, offset],
            ).fetchall()
            msgs = []
            for r in seg_rows:
                if r["id"] in seen_ids:
                    continue
                seen_ids.add(r["id"])
                msgs.append(
                    {
                        "event_id": r["id"],
                        "date": r["date_local"],
                        "time": r["time_local"],
                        "sender": r["sender_name"],
                        "type": r["event_type"],
                        "text": _trim(r["text"], 220),
                    }
                )
            if msgs:
                segments.append(
                    {
                        "phase": lbl,
                        "span": f"{msgs[0]['date']} to {msgs[-1]['date']}",
                        "messages": msgs,
                    }
                )

    return {
        "thread": tname,
        "mode": "arc",
        "total_meaningful_messages": total_meaningful,
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
        "locations": loc_items,
        "segments": segments,
    }


def day_snapshot(
    conn: sqlite3.Connection,
    date_str: str,
    window_days: int = 0,
    include_groups: bool = False,
    sources: list[str] | None = None,
    offset: int = 0,
    limit: int = 160,
    time_from: str | None = None,
    time_to: str | None = None,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    window_days = max(0, min(int(window_days), 7))
    limit = max(10, min(int(limit), 300))
    offset = max(0, int(offset))

    center = datetime.strptime(date_str.strip(), "%Y-%m-%d").date()
    d_start = (center - timedelta(days=window_days)).isoformat()
    d_end = (center + timedelta(days=window_days)).isoformat()

    t_from = (time_from or "").strip()
    t_to = (time_to or "").strip()
    if len(t_from) == 5:
        t_from += ":00"
    if len(t_to) == 5:
        t_to += ":59"

    src_filter = [s.strip().lower() for s in (sources or []) if s and s.strip()]
    src_clause = ""
    src_params: list[Any] = []
    if src_filter:
        ph = ",".join("?" for _ in src_filter)
        src_clause = f" AND source IN ({ph})"
        src_params = list(src_filter)

    # Capped per-source anchor buckets so no single source floods the day
    has_cat = _has_col(conn, "events", "category")
    cat_col = ", category" if has_cat else ""
    raw_anchors = conn.execute(
        f"""
        SELECT id, source, date_local, time_local, thread_name, is_group, sender_name, event_type, text, location_name, lat, lon{cat_col}
        FROM events
        WHERE date_local BETWEEN ? AND ?{src_clause}
          AND (location_name IS NOT NULL OR source IN ('photo', 'calendar', 'gmail', 'gdrive', 'wechat_moments'))
        ORDER BY is_group ASC, ts ASC
        LIMIT 80
        """,
        [d_start, d_end, *src_params],
    ).fetchall()

    bucket_caps = {"calendar": 8, "photo": 8, "gmail": 6, "gdrive": 5, "location_pins": 10}
    anchors_by_source: dict[str, list[dict[str, Any]]] = {}
    anchors_flat: list[dict[str, Any]] = []
    for r in raw_anchors:
        bkey = r["source"] if r["source"] in ("calendar", "photo", "gmail", "gdrive") else "location_pins"
        cap = bucket_caps.get(bkey, 8)
        lst = anchors_by_source.setdefault(bkey, [])
        if len(lst) >= cap:
            continue
        item: dict[str, Any] = {
            "event_id": r["id"],
            "date": r["date_local"],
            "time": r["time_local"],
            "source": r["source"],
            "thread": r["thread_name"],
            "is_group": bool(r["is_group"]),
            "sender": r["sender_name"],
            "type": r["event_type"],
            "location": r["location_name"],
            "lat": r["lat"],
            "lon": r["lon"],
            "text": _trim(r["text"], 180),
        }
        if has_cat and r["category"]:
            item["category"] = r["category"]
        lst.append(item)
        anchors_flat.append(item)

    chat_ph = ",".join("?" for _ in CHAT_SOURCES)
    threads_1to1 = conn.execute(
        f"""
        SELECT thread_name, MAX(source) AS source, COUNT(*) AS total, SUM(is_self) AS self_msgs
        FROM events
        WHERE date_local BETWEEN ? AND ? AND is_group = 0 AND source IN ({chat_ph}){src_clause}
        GROUP BY thread_id
        ORDER BY self_msgs DESC, total DESC
        LIMIT 12
        """,
        [d_start, d_end, *CHAT_SOURCES, *src_params],
    ).fetchall()

    threads_groups = conn.execute(
        f"""
        SELECT thread_name, MAX(source) AS source, COUNT(*) AS total, SUM(is_self) AS self_msgs
        FROM events
        WHERE date_local BETWEEN ? AND ? AND is_group = 1 AND source IN ({chat_ph}){src_clause}
        GROUP BY thread_id
        ORDER BY self_msgs DESC, total DESC
        LIMIT 8
        """,
        [d_start, d_end, *CHAT_SOURCES, *src_params],
    ).fetchall()

    type_ph = ",".join(f"'{t}'" for t in MEANINGFUL_TYPES)
    if include_groups:
        filter_sql = f"event_type IN ({type_ph})"
    else:
        filter_sql = (
            f"(is_group = 0 OR is_self = 1 OR location_name IS NOT NULL OR source NOT IN ('wechat','telegram')) "
            f"AND event_type IN ({type_ph})"
        )

    day_list = [(center + timedelta(days=delta)).isoformat() for delta in range(-window_days, window_days + 1)]
    if len(day_list) == 1:
        day_budgets = {day_list[0]: limit}
    else:
        center_budget = max(20, limit // 2)
        side_budget = max(10, (limit - center_budget) // (len(day_list) - 1))
        day_budgets = {d: (center_budget if d == center.isoformat() else side_budget) for d in day_list}

    rows = []
    truncated = False
    for d in day_list:
        b = day_budgets[d]
        d_where = ["date_local = ?", filter_sql]
        d_params: list[Any] = [d]
        if src_filter:
            ph = ",".join("?" for _ in src_filter)
            d_where.append(f"source IN ({ph})")
            d_params.extend(src_filter)
        if t_from:
            d_where.append("time_local >= ?")
            d_params.append(t_from)
        if t_to:
            d_where.append("time_local <= ?")
            d_params.append(t_to)
        day_offset = offset if len(day_list) == 1 else 0
        d_params.extend([b + 1, day_offset])
        d_rows = conn.execute(
            f"""
            SELECT id, source, date_local, time_local, thread_name, is_group, sender_name, is_self, event_type, text, location_name
            FROM events
            WHERE {' AND '.join(d_where)}
            ORDER BY ts ASC, id ASC
            LIMIT ? OFFSET ?
            """,
            d_params,
        ).fetchall()
        if len(d_rows) > b:
            truncated = True
            d_rows = d_rows[:b]
        rows.extend(d_rows)

    total_in_window = conn.execute(
        f"SELECT COUNT(*), SUM(is_self) FROM events WHERE date_local BETWEEN ? AND ?{src_clause}",
        [d_start, d_end, *src_params],
    ).fetchone()
    counts_by_src = {
        r["source"]: r["c"]
        for r in conn.execute(
            "SELECT source, COUNT(*) AS c FROM events WHERE date_local BETWEEN ? AND ? GROUP BY source",
            (d_start, d_end),
        ).fetchall()
    }

    elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)

    res_day: dict[str, Any] = {
        "center_date": date_str,
        "range": f"{d_start} to {d_end}",
        "total_events_in_window": total_in_window[0] or 0,
        "self_events_in_window": total_in_window[1] or 0,
        "events_by_source": counts_by_src,
        "elapsed_ms": elapsed_ms,
        "anchors_by_source": anchors_by_source,
        "anchors_and_locations": anchors_flat,
        "active_1on1_chats": [
            {"thread": r["thread_name"], "source": r["source"], "total": r["total"], "from_self": r["self_msgs"] or 0}
            for r in threads_1to1
        ],
        "active_group_chats": [
            {"thread": r["thread_name"], "source": r["source"], "total": r["total"], "from_self": r["self_msgs"] or 0}
            for r in threads_groups
        ],
        "timeline": [
            {
                "event_id": r["id"],
                "source": r["source"],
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
    if truncated and len(day_list) == 1:
        res_day["next_offset"] = offset + limit
    return res_day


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


def person_summary(conn: sqlite3.Connection, name: str = "", limit: int = 10, person: str | None = None) -> dict[str, Any]:
    t0 = time.perf_counter()
    q = (person or name or "").strip()
    if not q:
        return {"error": "Empty person name"}

    res = resolve_person(conn, q, limit=10)
    cands = res.get("candidates") or []
    saved_profile = _lookup_saved_profile(conn, q, cands[0]["thread_id"] if cands else None)

    if not cands:
        return {
            "query": q,
            "ambiguous": True,
            "matched_threads": [],
            "saved_profile": saved_profile,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
        }

    tid = cands[0]["thread_id"]
    if _has_table(conn, "threads"):
        primary = conn.execute("SELECT * FROM threads WHERE thread_id = ?", (tid,)).fetchone()
    else:
        primary = None
    if primary is None:
        primary = conn.execute(
            """
            SELECT thread_id, MAX(thread_name) AS thread_name, MAX(source) AS source, MAX(is_group) AS is_group,
                   COUNT(*) AS total, SUM(is_self) AS from_self,
                   MIN(date_local) AS first_date, MAX(date_local) AS last_date
            FROM events
            WHERE thread_id = ?
            GROUP BY thread_id
            """,
            (tid,),
        ).fetchone()
    tname = primary["thread_name"]

    monthly = conn.execute(
        """
        SELECT substr(date_local, 1, 7) AS ym, COUNT(*) AS total, SUM(is_self) AS from_self
        FROM events
        WHERE thread_id = ?
        GROUP BY ym
        ORDER BY ym ASC
        """,
        (tid,),
    ).fetchall()

    recent_locs = conn.execute(
        """
        SELECT id, ts, date_local, time_local, sender_name, location_name
        FROM events
        WHERE thread_id = ? AND location_name IS NOT NULL
        ORDER BY ts DESC
        LIMIT 12
        """,
        (tid,),
    ).fetchall()

    opening_msgs = conn.execute(
        """
        SELECT id, date_local, time_local, sender_name, event_type, text
        FROM events
        WHERE thread_id = ? AND event_type IN ('text','quote','location','link') AND length(COALESCE(text,'')) > 0
        ORDER BY ts ASC, id ASC
        LIMIT 8
        """,
        (tid,),
    ).fetchall()

    recent_msgs = conn.execute(
        """
        SELECT id, date_local, time_local, sender_name, event_type, text
        FROM events
        WHERE thread_id = ? AND event_type IN ('text','quote','location','link') AND length(COALESCE(text,'')) > 0
        ORDER BY ts DESC, id DESC
        LIMIT ?
        """,
        (tid, max(1, min(int(limit), 25))),
    ).fetchall()
    recent_msgs.reverse()

    # Sample 6 messages from the thread's peak month (reveals intense middle chapters!)
    peak_ym = ""
    if monthly:
        peak_ym = max(monthly, key=lambda r: r["total"])["ym"]
    peak_msgs = []
    if peak_ym:
        p_total = conn.execute(
            "SELECT COUNT(*) FROM events WHERE thread_id = ? AND substr(date_local,1,7) = ? "
            "AND event_type IN ('text','quote','location','link') AND length(COALESCE(text,'')) > 0",
            (tid, peak_ym),
        ).fetchone()[0]
        p_off = max(0, (p_total // 2) - 3)
        peak_msgs = conn.execute(
            """
            SELECT id, date_local, time_local, sender_name, event_type, text
            FROM events
            WHERE thread_id = ? AND substr(date_local,1,7) = ?
              AND event_type IN ('text','quote','location','link') AND length(COALESCE(text,'')) > 0
            ORDER BY ts ASC, id ASC
            LIMIT 6 OFFSET ?
            """,
            (tid, peak_ym, p_off),
        ).fetchall()

    # Cross-chat mentions: what was said ABOUT this person in OTHER chats
    mentions_res = search_life(
        conn,
        query=q,
        exclude_person=tname,
        text_only=True,
        group_by="thread",
        limit=6,
    )
    mentions = mentions_res.get("results", [])

    primary_stats: dict[str, Any] = {
        "thread": tname,
        "total": primary["total"],
        "from_self": primary["from_self"] or 0,
        "first_date": primary["first_date"],
        "last_date": primary["last_date"],
    }
    if "active_days" in primary.keys():
        primary_stats.update(
            {
                "self_ratio": primary["self_ratio"],
                "active_days": primary["active_days"],
                "years_active": primary["years_active"],
                "msgs_per_active_day": primary["msgs_per_active_day"],
                "late_night_ratio": primary["late_night_ratio"],
                "location_pins": primary["location_pins"],
                "peak_month": primary["peak_month"],
            }
        )

    return {
        "query": q,
        "ambiguous": bool(res.get("ambiguous")),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
        "saved_profile": saved_profile,
        "matched_threads": cands,
        "primary_thread": tname,
        "primary_stats": primary_stats,
        "monthly_cadence": [
            {"month": r["ym"], "total": r["total"], "from_self": r["from_self"] or 0}
            for r in monthly
        ],
        "recent_locations": [
            {
                "event_id": r["id"],
                "date": r["date_local"],
                "time": r["time_local"],
                "sender": r["sender_name"],
                "location": r["location_name"],
                "context": _adjacent_messages(conn, tid, int(r["ts"]), int(r["id"]), window=1),
            }
            for r in recent_locs
        ],
        "opening_messages": [
            {
                "event_id": r["id"],
                "date": r["date_local"],
                "time": r["time_local"],
                "sender": r["sender_name"],
                "text": _trim(r["text"], 200),
            }
            for r in opening_msgs
        ],
        "peak_month_sample": {
            "month": peak_ym,
            "messages": [
                {
                    "event_id": r["id"],
                    "date": r["date_local"],
                    "time": r["time_local"],
                    "sender": r["sender_name"],
                    "text": _trim(r["text"], 200),
                }
                for r in peak_msgs
            ],
        },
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
        "mentions_in_other_chats": mentions,
    }


def _lookup_saved_profile(conn: sqlite3.Connection, name: str, thread_id: str | None) -> dict[str, Any] | None:
    if not _has_table(conn, "profiles"):
        return None
    like = f"%{name}%"
    row = None
    if thread_id:
        row = conn.execute("SELECT * FROM profiles WHERE thread_id = ? LIMIT 1", (thread_id,)).fetchone()
    if row is None:
        alias_hits = _profile_aliases_for_query(conn, name)
        if alias_hits:
            row = alias_hits[0]["row"]
    if row is None:
        row = conn.execute(
            "SELECT * FROM profiles WHERE lower(title) = lower(?) OR lower(key) = lower(?) OR title LIKE ? "
            "ORDER BY user_verified DESC, updated_at DESC LIMIT 1",
            (name, f"person:{_slug(name)}", like),
        ).fetchone()
    if row is None:
        return None
    return _format_profile_row(conn, row)


def _slug(s: str) -> str:
    return re.sub(r"[^a-z0-9\u4e00-\u9fff]+", "-", (s or "").strip().lower()).strip("-")


def _format_profile_row(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    try:
        facts = json.loads(row["facts_json"] or "{}")
    except Exception:
        facts = {}
    aliases: list[str] = []
    if "aliases_json" in row.keys():
        try:
            aliases = [str(a).strip() for a in json.loads(row["aliases_json"] or "[]") if str(a).strip()]
        except Exception:
            aliases = []
    out = {
        "key": row["key"],
        "kind": row["kind"],
        "title": row["title"],
        "relation": row["relation"],
        "aliases": aliases,
        "thread_id": row["thread_id"],
        "summary": row["summary"],
        "facts": facts,
        "user_verified": bool(row["user_verified"]),
        "as_of_date": row["as_of_date"],
        "updated_at": row["updated_at"],
    }
    if row["thread_id"] and row["as_of_date"]:
        newer = conn.execute(
            "SELECT COUNT(*) FROM events WHERE thread_id = ? AND date_local > ?",
            (row["thread_id"], row["as_of_date"]),
        ).fetchone()[0]
        out["new_events_since_profile"] = newer
    return out


def save_profile(
    conn: sqlite3.Connection,
    key: str,
    kind: str,
    title: str,
    summary: str,
    relation: str = "",
    facts: dict[str, Any] | None = None,
    aliases: list[str] | None = None,
    replace_aliases: bool = False,
    thread: str | None = None,
    user_verified: bool = False,
    merge_facts: bool = True,
    replace_facts: bool = False,
    as_of_date: str | None = None,
) -> dict[str, Any]:
    """Create or update a curated profile/dossier in the knowledge layer (never mutates events).

    Passing null (None) for a key inside `facts` deletes that key. Set replace_facts=True to replace
    the entire facts dict cleanly. `aliases` binds alternative names/nicknames so resolve_person
    finds the right thread even when the contact's display name differs (e.g. 'Robert' -> 'RGV').
    """
    _ensure_v1_migrations(conn)
    norm_kind = (kind or "person").strip().lower()
    if norm_kind not in ("person", "milestone", "place", "topic"):
        raise ValueError("kind must be one of: person, milestone, place, topic")
    norm_key = (key or "").strip().lower()
    if not norm_key:
        norm_key = f"{norm_kind}:{_slug(title)}"
    elif ":" not in norm_key:
        norm_key = f"{norm_kind}:{_slug(norm_key)}"

    now_iso = datetime.now(timezone.utc).isoformat()
    if not as_of_date:
        max_d = conn.execute("SELECT MAX(date_local) FROM events").fetchone()[0]
        as_of_date = max_d or datetime.now(timezone.utc).strftime("%Y-%m-%d")

    thread_id = None
    if norm_kind == "person":
        target_name = (thread or title or "").strip()
        tr = _resolve_person_thread(conn, target_name)
        if tr:
            thread_id = tr["thread_id"]

    existing = conn.execute("SELECT * FROM profiles WHERE key = ?", (norm_key,)).fetchone()
    incoming_facts = dict(facts or {})
    incoming_aliases = [str(a).strip() for a in (aliases or []) if str(a).strip()]
    final_verified = 1 if user_verified else 0

    if existing:
        conn.execute(
            """
            INSERT INTO profile_revisions
            (key, title, relation, summary, facts_json, user_verified, as_of_date, archived_at)
            VALUES (?,?,?,?,?,?,?,?)
            """,
            (
                existing["key"],
                existing["title"],
                existing["relation"],
                existing["summary"],
                existing["facts_json"],
                existing["user_verified"],
                existing["as_of_date"],
                now_iso,
            ),
        )
        if merge_facts and not replace_facts:
            try:
                merged_facts = json.loads(existing["facts_json"] or "{}")
            except Exception:
                merged_facts = {}
            for fk, fv in incoming_facts.items():
                if fv is None:
                    merged_facts.pop(fk, None)
                else:
                    merged_facts[fk] = fv
        else:
            merged_facts = {fk: fv for fk, fv in incoming_facts.items() if fv is not None}

        if replace_aliases:
            merged_aliases = list(dict.fromkeys(incoming_aliases))
        else:
            try:
                prev_aliases = json.loads(existing["aliases_json"] or "[]") if "aliases_json" in existing.keys() else []
            except Exception:
                prev_aliases = []
            merged_aliases = list(dict.fromkeys([str(a).strip() for a in prev_aliases if str(a).strip()] + incoming_aliases))

        if existing["user_verified"] and not user_verified:
            final_verified = 1
        if not relation and existing["relation"]:
            relation = existing["relation"]
        if not thread_id and existing["thread_id"]:
            thread_id = existing["thread_id"]
    else:
        merged_facts = {fk: fv for fk, fv in incoming_facts.items() if fv is not None}
        merged_aliases = list(dict.fromkeys(incoming_aliases))

    conn.execute(
        """
        INSERT OR REPLACE INTO profiles
        (key, kind, title, relation, thread_id, summary, facts_json, aliases_json, user_verified, as_of_date, updated_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?)
        """,
        (
            norm_key,
            norm_kind,
            title.strip(),
            (relation or "").strip(),
            thread_id,
            summary.strip(),
            json.dumps(merged_facts, ensure_ascii=False),
            json.dumps(merged_aliases, ensure_ascii=False),
            final_verified,
            as_of_date,
            now_iso,
        ),
    )
    conn.commit()
    saved = conn.execute("SELECT * FROM profiles WHERE key = ?", (norm_key,)).fetchone()
    return {
        "action": "updated" if existing else "created",
        "profile": _format_profile_row(conn, saved),
    }


def get_profiles(
    conn: sqlite3.Connection,
    query: str | None = None,
    kind: str | None = None,
    limit: int = 25,
) -> dict[str, Any]:
    if not _has_table(conn, "profiles"):
        return {"count": 0, "profiles": []}
    limit = max(1, min(int(limit), 100))
    where = ["1=1"]
    params: list[Any] = []
    if kind:
        where.append("kind = ?")
        params.append(kind.strip().lower())
    if query and query.strip():
        like = f"%{query.strip()}%"
        where.append("(key LIKE ? OR title LIKE ? OR relation LIKE ? OR summary LIKE ? OR facts_json LIKE ?)")
        params.extend([like, like, like, like, like])
    rows = conn.execute(
        f"SELECT * FROM profiles WHERE {' AND '.join(where)} ORDER BY user_verified DESC, updated_at DESC LIMIT ?",
        [*params, limit],
    ).fetchall()
    return {
        "count": len(rows),
        "profiles": [_format_profile_row(conn, r) for r in rows],
    }


def export_profiles_markdown(conn: sqlite3.Connection, out_dir: Path) -> dict[str, Any]:
    """Export curated profiles to human-readable local Markdown files."""
    res = get_profiles(conn, limit=500)
    out_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for p in res["profiles"]:
        fname = f"{p['key'].replace(':', '_')}.md"
        fp = out_dir / fname
        badge = "USER-VERIFIED" if p["user_verified"] else "AI-INFERRED"
        lines = [
            f"# {p['title']} (`{p['key']}`)",
            "",
            f"- **Kind:** {p['kind']}",
            f"- **Relation:** {p['relation'] or 'unspecified'}",
            f"- **Status:** {badge} (as of `{p['as_of_date']}`)",
            f"- **Updated:** `{p['updated_at']}`",
            "",
            "## Summary",
            "",
            p["summary"],
            "",
        ]
        if p["facts"]:
            lines.append("## Facts")
            lines.append("")
            for k, v in p["facts"].items():
                lines.append(f"- **{k}:** {json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v}")
            lines.append("")
        fp.write_text("\n".join(lines), encoding="utf-8")
        written.append(str(fp))
    return {"exported": len(written), "dir": str(out_dir), "files": written}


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
            "SELECT DISTINCT location_name FROM events WHERE date_local = ? AND location_name IS NOT NULL ORDER BY is_group ASC LIMIT 6",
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
    prof_cnt = conn.execute("SELECT COUNT(*) FROM profiles").fetchone()[0] if _has_table(conn, "profiles") else 0

    non_person_ph = ",".join("?" for _ in NON_PERSON_SOURCES)
    if _has_table(conn, "threads"):
        top_people = conn.execute(
            f"""
            SELECT thread_name, source, total, from_self, first_date AS first_d, last_date AS last_d
            FROM threads
            WHERE is_group = 0 AND source NOT IN ({non_person_ph})
            ORDER BY from_self DESC, total DESC
            LIMIT 12
            """,
            NON_PERSON_SOURCES,
        ).fetchall()
    else:
        top_people = conn.execute(
            f"""
            SELECT thread_name, MAX(source) AS source, COUNT(*) AS total, SUM(is_self) AS from_self, MIN(date_local) AS first_d, MAX(date_local) AS last_d
            FROM events
            WHERE is_group = 0 AND source NOT IN ({non_person_ph})
            GROUP BY thread_id
            ORDER BY from_self DESC, total DESC
            LIMIT 12
            """,
            NON_PERSON_SOURCES,
        ).fetchall()

    # Compute sync freshness & 60-day phone photo reminder signal
    now_utc = datetime.now(timezone.utc)
    sync_times = {
        "wechat": get_meta(conn, "last_sync_at", ""),
        "photo": get_meta(conn, "last_photo_sync_at", ""),
        "telegram": get_meta(conn, "last_telegram_sync_at", ""),
        "google": get_meta(conn, "last_google_sync_at", ""),
    }
    photo_age_days: int | None = None
    if sync_times["photo"]:
        try:
            dt_p = datetime.fromisoformat(sync_times["photo"])
            if dt_p.tzinfo is None:
                dt_p = dt_p.replace(tzinfo=timezone.utc)
            photo_age_days = max(0, int((now_utc - dt_p.astimezone(timezone.utc)).total_seconds() // 86400))
        except Exception:
            photo_age_days = None

    return {
        "total_events": total or 0,
        "self_events": self_cnt or 0,
        "location_events": loc_cnt or 0,
        "saved_profiles": prof_cnt,
        "date_span": {"from": min_d, "to": max_d},
        "last_sync": sync_times["wechat"],
        "sync_freshness": {
            **sync_times,
            "photo_sync_age_days": photo_age_days,
            "photo_sync_due": bool(photo_age_days is not None and photo_age_days >= 60),
        },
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
                "source": r["source"],
                "total": r["total"],
                "from_self": r["from_self"] or 0,
                "first_date": r["first_d"],
                "last_date": r["last_d"],
            }
            for r in top_people
        ],
    }


def encounters(
    conn: sqlite3.Connection,
    person: str,
    date_from: str | None = None,
    date_to: str | None = None,
    limit: int = 25,
) -> dict[str, Any]:
    """Reconstruct likely in-person meetups with a person in ONE call (newest first).

    Combines: (1) location pins paired with adjacent chat context (distinguishing live meetups
    from future invites), (2) arrival/RSVP/接龙 confirmation cues in the thread, (3) matching
    Google Calendar events mentioning the person/aliases, and (4) co-dated phone photo GPS clusters.
    """
    t0 = time.perf_counter()
    q = (person or "").strip()
    if not q:
        return {"error": "Empty person"}
    limit = max(5, min(int(limit), 60))

    res = resolve_person(conn, q, limit=5)
    cands = res.get("candidates") or []
    tid = cands[0]["thread_id"] if cands else None
    tname = cands[0]["thread"] if cands else q
    aliases = list(cands[0].get("aliases") or []) if cands else []
    search_terms = list(dict.fromkeys([t for t in [q, tname, *aliases] if t and len(t) >= 2]))

    signals_by_date: dict[str, dict[str, Any]] = {}

    def _bucket(d: str) -> dict[str, Any]:
        return signals_by_date.setdefault(
            d,
            {"date": d, "score": 0, "pins": [], "meetup_cues": [], "calendar": [], "photos": []},
        )

    date_cond = ""
    date_params: list[Any] = []
    if date_from:
        date_cond += " AND date_local >= ?"
        date_params.append(date_from.strip())
    if date_to:
        date_cond += " AND date_local <= ?"
        date_params.append(date_to.strip())

    # 1. Location pins in the person's primary thread, paired with ±2 adjacent messages
    if tid:
        pins = conn.execute(
            f"""
            SELECT id, ts, date_local, time_local, sender_name, location_name, text
            FROM events
            WHERE thread_id = ? AND location_name IS NOT NULL{date_cond}
            ORDER BY ts DESC
            LIMIT 40
            """,
            [tid, *date_params],
        ).fetchall()
        for r in pins:
            b = _bucket(r["date_local"])
            b["score"] += 3
            b["pins"].append(
                {
                    "event_id": r["id"],
                    "time": r["time_local"],
                    "sender": r["sender_name"],
                    "location": r["location_name"],
                    "context": _adjacent_messages(conn, tid, int(r["ts"]), int(r["id"]), window=2),
                }
            )

        # 2. Arrival / meetup / RSVP / 接龙 cues inside the thread
        # Keep ORs outside the free-text tokenizer, which drops operators
        # at quoted-fragment boundaries. Each cue is a single literal phrase.
        cues = ("arrived", "on my way", "omw", "see you", "outside", "at the door",
                "table", "llegando", "llegue", "ya estoy", "到了", "接龙")
        cue_q = " OR ".join(build_fts_query(f'"{cue}"', text_only=True) for cue in cues)
        if cue_q:
            cues = conn.execute(
                f"""
                SELECT e.id, e.ts, e.date_local, e.time_local, e.sender_name, e.text
                FROM events_fts f
                JOIN events e ON e.id = f.rowid
                WHERE events_fts MATCH ? AND e.thread_id = ?{date_cond.replace('date_local', 'e.date_local')}
                ORDER BY e.ts DESC
                LIMIT 50
                """,
                [cue_q, tid, *date_params],
            ).fetchall()
            for r in cues:
                b = _bucket(r["date_local"])
                if len(b["meetup_cues"]) < 4:
                    b["score"] += 1
                    b["meetup_cues"].append(
                        {
                            "event_id": r["id"],
                            "time": r["time_local"],
                            "sender": r["sender_name"],
                            "text": _trim(r["text"], 180),
                        }
                    )

    # 3. Matching Google Calendar events mentioning the person or any saved alias
    cal_likes = []
    cal_params: list[Any] = []
    for term in search_terms[:4]:
        cal_likes.append("(text LIKE ? OR thread_name LIKE ?)")
        cal_params.extend([f"%{term}%", f"%{term}%"])
    if cal_likes:
        cals = conn.execute(
            f"""
            SELECT id, date_local, time_local, location_name, text
            FROM events
            WHERE source = 'calendar' AND ({' OR '.join(cal_likes)}){date_cond}
            ORDER BY ts DESC
            LIMIT 30
            """,
            [*cal_params, *date_params],
        ).fetchall()
        for r in cals:
            b = _bucket(r["date_local"])
            b["score"] += 4
            b["calendar"].append(
                {
                    "event_id": r["id"],
                    "time": r["time_local"],
                    "location": r["location_name"],
                    "text": _trim(r["text"], 200),
                }
            )

    # 4. Attach co-dated photo GPS clusters for every candidate date
    ranked_dates = sorted(signals_by_date.keys(), reverse=True)[:limit]
    if ranked_dates:
        d_ph = ",".join("?" for _ in ranked_dates)
        ph_rows = conn.execute(
            f"SELECT id, date_local, time_local, location_name, text FROM events "
            f"WHERE source = 'photo' AND date_local IN ({d_ph}) ORDER BY ts ASC",
            ranked_dates,
        ).fetchall()
        for r in ph_rows:
            if r["date_local"] in signals_by_date:
                signals_by_date[r["date_local"]]["photos"].append(
                    {
                        "event_id": r["id"],
                        "time": r["time_local"],
                        "location": r["location_name"],
                        "text": _trim(r["text"], 140),
                    }
                )

    encounters_list = [signals_by_date[d] for d in ranked_dates]
    return {
        "query": q,
        "resolved_thread": tname,
        "ambiguous": bool(res.get("ambiguous")),
        "candidates": cands[:5],
        "count": len(encounters_list),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
        "encounters": encounters_list,
    }


def fetch_detail(
    conn: sqlite3.Connection,
    event_id: int,
    vault_dir: Path | None = None,
    context_window: int = 6,
) -> dict[str, Any]:
    """Unified lazy detail reader for ANY event_id across all memlog sources.

    Returns untruncated text + metadata, expands surrounding messages for chat sources
    (wechat/telegram), and lazily fetches full email bodies or Drive document text on demand
    when source is gmail/gdrive and local Google credentials exist in vault_dir.
    """
    t0 = time.perf_counter()
    has_cat = _has_col(conn, "events", "category")
    cat_col = ", category" if has_cat else ""
    row = conn.execute(
        f"SELECT id, source, source_id, ts, date_local, time_local, thread_id, thread_name, is_group, "
        f"sender_id, sender_name, is_self, event_type, text, location_name, lat, lon, meta_json{cat_col} "
        f"FROM events WHERE id = ?",
        (int(event_id),),
    ).fetchone()
    if not row:
        return {"error": f"Event {event_id} not found"}

    try:
        meta = json.loads(row["meta_json"] or "{}") if row["meta_json"] else {}
    except Exception:
        meta = {}

    out: dict[str, Any] = {
        "event_id": row["id"],
        "source": row["source"],
        "source_id": row["source_id"],
        "date": row["date_local"],
        "time": row["time_local"],
        "thread": row["thread_name"],
        "is_group": bool(row["is_group"]),
        "sender": row["sender_name"],
        "is_self": bool(row["is_self"]),
        "type": row["event_type"],
        "category": row["category"] if has_cat else "",
        "text": row["text"] or "",
        "location": row["location_name"],
        "lat": row["lat"],
        "lon": row["lon"],
        "meta": meta,
    }

    if row["source"] in CHAT_SOURCES:
        ctx = get_thread_context(conn, int(event_id), before=context_window, after=context_window)
        out["thread_context"] = ctx.get("messages", [])
    elif row["source"] in ("gmail", "gdrive") and vault_dir is not None:
        try:
            from memlog.adapters.google_workspace import fetch_google_item_detail

            live = fetch_google_item_detail(vault_dir, row["source"], row["source_id"], meta)
            if live:
                out.update(live)
        except Exception as e:
            out["live_fetch_note"] = f"Live Google detail unavailable: {e}"

    out["elapsed_ms"] = round((time.perf_counter() - t0) * 1000, 1)
    return out


def _detect_home_base(conn: sqlite3.Connection, source: str | None = "photo") -> dict[str, Any] | None:
    """Auto-detect the user's primary home centroid (~65 km radius) from GPS-tagged events."""
    where = ["lat IS NOT NULL", "lon IS NOT NULL", "location_name IS NOT NULL"]
    params: list[Any] = []
    if source and source.strip().lower() != "all":
        where.append("source = ?")
        params.append(source.strip().lower())

    rows = conn.execute(
        f"SELECT date_local, location_name, lat, lon FROM events WHERE {' AND '.join(where)}",
        params,
    ).fetchall()
    if not rows:
        return None

    total_days = len({r["date_local"] for r in rows})
    cell_days: dict[tuple[float, float], set[str]] = {}
    cell_pts: dict[tuple[float, float], list[tuple[float, float]]] = {}
    for r in rows:
        cell = (round(float(r["lat"]) * 2) / 2, round(float(r["lon"]) * 2) / 2)
        cell_days.setdefault(cell, set()).add(r["date_local"])
        cell_pts.setdefault(cell, []).append((float(r["lat"]), float(r["lon"])))

    top_cell, top_day_set = max(cell_days.items(), key=lambda kv: len(kv[1]))
    if len(top_day_set) < 20 or (total_days > 0 and len(top_day_set) / total_days < 0.25):
        return None

    pts = cell_pts[top_cell]
    lats = sorted(p[0] for p in pts)
    lons = sorted(p[1] for p in pts)
    h_lat = lats[len(lats) // 2]
    h_lon = lons[len(lons) // 2]

    radius_km = 65.0
    home_days: set[str] = set()
    loc_counts: dict[str, int] = {}
    for r in rows:
        if haversine_km(float(r["lat"]), float(r["lon"]), h_lat, h_lon) <= radius_km:
            home_days.add(r["date_local"])
            loc_counts[r["location_name"]] = loc_counts.get(r["location_name"], 0) + 1

    top_loc = max(loc_counts.items(), key=lambda kv: kv[1])[0] if loc_counts else ""
    parts = [p.strip() for p in top_loc.split(",") if p.strip()]
    home_country = parts[-1] if parts else ""
    return {
        "label": top_loc,
        "country": home_country,
        "lat": round(h_lat, 4),
        "lon": round(h_lon, 4),
        "radius_km": radius_km,
        "days": len(home_days),
    }


def list_places(
    conn: sqlite3.Connection,
    query: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    group_by: str = "trip",
    source: str | None = "photo",
    include_home: bool = False,
    limit: int = 100,
) -> dict[str, Any]:
    """Summarize geographic footprint and trips from GPS-tagged events (photos & locations).

    In `trip` mode, auto-detects the user's home base (~65 km centroid) and excludes home-base
    days by default (`include_home=False`) so returning home always cleanly separates domestic
    trips. Domestic trips also split when consecutive stops jump >450 km.
    """
    t0 = time.perf_counter()
    limit = max(1, min(int(limit), 300))
    mode = (group_by or "trip").strip().lower()
    if mode not in ("trip", "country", "place"):
        mode = "trip"

    where = ["location_name IS NOT NULL", "length(trim(location_name)) > 0"]
    params: list[Any] = []
    if source and source.strip().lower() != "all":
        where.append("source = ?")
        params.append(source.strip().lower())
    if date_from:
        where.append("date_local >= ?")
        params.append(date_from.strip())
    if date_to:
        where.append("date_local <= ?")
        params.append(date_to.strip())
    if query and query.strip():
        where.append("location_name LIKE ?")
        params.append(f"%{query.strip()}%")

    rows = conn.execute(
        f"""
        SELECT date_local, location_name, lat, lon
        FROM events
        WHERE {' AND '.join(where)}
        ORDER BY date_local ASC, ts ASC
        """,
        params,
    ).fetchall()

    def _country_of(loc: str) -> str:
        parts = [p.strip() for p in loc.split(",") if p.strip()]
        return parts[-1] if parts else loc

    home_info = _detect_home_base(conn, source=source) if mode == "trip" else None
    home_days_skipped = 0

    if mode == "country":
        by_c: dict[str, dict[str, Any]] = {}
        for r in rows:
            d, loc = r["date_local"], r["location_name"]
            c = _country_of(loc)
            ent = by_c.setdefault(c, {"country": c, "days": set(), "events": 0, "first_date": d, "last_date": d, "places": {}})
            ent["days"].add(d)
            ent["events"] += 1
            if d < ent["first_date"]:
                ent["first_date"] = d
            if d > ent["last_date"]:
                ent["last_date"] = d
            ent["places"][loc] = ent["places"].get(loc, 0) + 1
        out_rows = sorted(by_c.values(), key=lambda x: (-len(x["days"]), -x["events"], x["country"]))[:limit]
        results = [
            {
                "country": x["country"],
                "days": len(x["days"]),
                "events": x["events"],
                "first_date": x["first_date"],
                "last_date": x["last_date"],
                "top_places": [k for k, _ in sorted(x["places"].items(), key=lambda kv: -kv[1])[:8]],
            }
            for x in out_rows
        ]
    elif mode == "place":
        by_p: dict[str, dict[str, Any]] = {}
        for r in rows:
            d, loc = r["date_local"], r["location_name"]
            ent = by_p.setdefault(
                loc,
                {"location": loc, "country": _country_of(loc), "days": set(), "events": 0, "first_date": d, "last_date": d},
            )
            ent["days"].add(d)
            ent["events"] += 1
            if d < ent["first_date"]:
                ent["first_date"] = d
            if d > ent["last_date"]:
                ent["last_date"] = d
        out_rows = sorted(by_p.values(), key=lambda x: (-len(x["days"]), -x["events"], x["location"]))[:limit]
        results = [
            {
                "location": x["location"],
                "country": x["country"],
                "days": len(x["days"]),
                "events": x["events"],
                "first_date": x["first_date"],
                "last_date": x["last_date"],
            }
            for x in out_rows
        ]
    else:
        # Chronological trip segments with GPS-distance splitting & home-base exclusion
        skip_home = bool(home_info and not include_home and not (query and query.strip()))
        h_lat = home_info["lat"] if home_info else 0.0
        h_lon = home_info["lon"] if home_info else 0.0
        h_rad = home_info["radius_km"] if home_info else 65.0
        h_country = home_info["country"] if home_info else ""

        trips: list[dict[str, Any]] = []
        returned_home = False
        skipped_dates: set[str] = set()

        for r in rows:
            d, loc = r["date_local"], r["location_name"]
            lat, lon = r["lat"], r["lon"]
            is_home = bool(
                home_info
                and lat is not None
                and lon is not None
                and haversine_km(float(lat), float(lon), h_lat, h_lon) <= h_rad
            )
            if is_home and skip_home:
                returned_home = True
                skipped_dates.add(d)
                continue

            c = _country_of(loc)
            cur_dt = date.fromisoformat(d)

            can_merge = False
            if trips and not returned_home:
                prev = trips[-1]
                gap_days = (cur_dt - prev["_last_dt"]).days
                if prev["country"] == c and gap_days <= 6:
                    if c == h_country and lat is not None and lon is not None and prev["_last_gps"] is not None:
                        dist_km = haversine_km(float(lat), float(lon), prev["_last_gps"][0], prev["_last_gps"][1])
                        can_merge = dist_km <= 450.0
                    else:
                        can_merge = True

            if can_merge:
                t = trips[-1]
                t["to_date"] = d
                t["_last_dt"] = cur_dt
                t["_days"].add(d)
                t["events"] += 1
                if lat is not None and lon is not None:
                    t["_last_gps"] = (float(lat), float(lon))
                if loc not in t["_places"]:
                    t["_places"].append(loc)
            else:
                trips.append(
                    {
                        "from_date": d,
                        "to_date": d,
                        "country": c,
                        "is_domestic": bool(h_country and c == h_country),
                        "events": 1,
                        "_days": {d},
                        "_places": [loc],
                        "_last_dt": cur_dt,
                        "_last_gps": (float(lat), float(lon)) if (lat is not None and lon is not None) else None,
                    }
                )
            returned_home = False

        home_days_skipped = len(skipped_dates)
        results = [
            {
                "from_date": t["from_date"],
                "to_date": t["to_date"],
                "country": t["country"],
                "is_domestic": t["is_domestic"],
                "days": len(t["_days"]),
                "events": t["events"],
                "places": t["_places"][:15],
            }
            for t in trips[:limit]
        ]

    payload: dict[str, Any] = {
        "group_by": mode,
        "source": source or "all",
        "total_matching_events": len(rows),
        "count": len(results),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
        "results": results,
    }
    if mode == "trip" and home_info:
        payload["home_detected"] = home_info
        payload["home_days_excluded"] = home_days_skipped
        if len(trips) > limit:
            payload["truncated"] = True
            payload["total_trips"] = len(trips)
    return payload
