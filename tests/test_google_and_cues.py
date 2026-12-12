"""Offline regression cases. Never open the personal vault or use a network."""
from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest
from datetime import timezone
from unittest.mock import patch

from memlog import schema
from memlog.adapters import google_workspace as google


class RegressionTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(schema.SCHEMA_SQL)

    def test_readonly_path_with_uri_characters(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "notes #1 100%" / "demo.sqlite"
            with closing(schema.open_db(path)) as db:
                db.execute("PRAGMA user_version=123")
            with closing(schema.open_db(path, readonly=True)) as db:
                self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 123)
                with self.assertRaises(sqlite3.OperationalError):
                    db.execute("CREATE TABLE unexpected (id INTEGER)")

    def test_each_meetup_cue_is_sufficient(self):
        words = ["arrived", "on my way", "omw", "see you", "outside", "at the door",
                 "table", "llegando", "llegue", "ya estoy", "到了", "接龙", "see the news"]
        for i, word in enumerate(words, 1):
            self.db.execute(
                "INSERT INTO events(source,source_id,ts,date_local,time_local,thread_id,thread_name,event_type,text)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                ("wechat", str(i), i, f"2026-01-{i:02}", "09:00", "demo", "Testpal", "text", word),
            )
        schema.sync_fts_incremental(self.db, rebuild=True)
        schema.rebuild_threads_table(self.db)
        result = schema.encounters(self.db, "Testpal", limit=20)
        self.assertEqual({x["date"] for x in result["encounters"]},
                         {f"2026-01-{i:02}" for i in range(1, 13)})

    def sync(self, names):
        items = [{"id": k, "start": {"date": "2026-12-10"}, "summary": v,
                  "status": "confirmed" if v else "cancelled"} for k, v in names.items()]
        files = [{"id": k, "name": v, "modifiedTime": "2026-12-10T12:00:00Z"}
                 for k, v in names.items() if v]
        with patch.object(google, "_http_json", return_value={"items": items, "files": files}):
            for op in (google._sync_calendar, google._sync_drive):
                op(self.db, "", timezone.utc, "Example", "")
        return {row[1]: row[0] for row in self.db.execute("SELECT id,source_id FROM events")}

    def test_repeated_sync_changes_deletes_and_search(self):
        original = {"one": "keeper", "two": "beforechange", "three": "departed"}
        ids = self.sync(original)
        self.assertEqual(len(ids), 6)
        schema.sync_fts_incremental(self.db, rebuild=True)
        self.assertEqual(self.sync(original), ids)
        now = self.sync({"one": "keeper", "two": "afterchange", "three": None})
        self.assertEqual(len(now), 4)
        for key, rid in ids.items():
            detail = schema.fetch_detail(self.db, rid)
            if "three" in key:
                self.assertIn("error", detail)
            else:
                self.assertEqual(now[key], rid)
                self.assertIn("keeper" if "one" in key else "afterchange", detail["text"])
        for term, count in [("beforechange", 0), ("departed", 0), ("afterchange", 2)]:
            self.assertEqual(self.db.execute("SELECT count(*) FROM events_fts WHERE events_fts MATCH ?",
                                             (term,)).fetchone()[0], count)
        self.assertEqual(self.sync({}), {})

    def test_failed_refresh_rolls_back_pruning(self):
        ids = self.sync({"one": "keeper"})
        with self.assertRaises(sqlite3.Error):
            google._replace_snapshot(self.db, "gdrive", [("gdrive", "bad")])
        self.assertIn("keeper", schema.fetch_detail(self.db, ids["one"])["text"])
