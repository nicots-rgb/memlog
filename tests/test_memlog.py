"""Synthetic unit tests for memlog v0.2 (zero personal data)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from memlog.adapters.wechat4 import parse_wechat_message
from memlog.mcp_server import handle_jsonrpc_request
from memlog.schema import (
    build_fts_query,
    day_snapshot,
    export_profiles_markdown,
    get_profiles,
    get_thread_context,
    life_stats,
    list_people,
    on_this_day,
    open_db,
    person_summary,
    rebuild_threads_table,
    save_profile,
    search_life,
    sync_fts_incremental,
    thread_timeline,
)


def _seed_synthetic_db(db_path: Path) -> None:
    conn = open_db(db_path, readonly=False)
    rows = [
        # 2024-12-31 NYE dinner with Jordan
        ("wechat", "s0:1", 1735642800, "2024-12-31", "19:00:00", "wx_jordan", "Jordan Park", 0, "wx_me", "Alex", 1, "text", "On my way to the ramen spot now", None, None, None, None),
        ("wechat", "s0:2", 1735642860, "2024-12-31", "19:01:00", "wx_jordan", "Jordan Park", 0, "wx_jordan", "Jordan Park", 0, "location", "[Location] Harbor Ramen — 88 West St", "Harbor Ramen — 88 West St", 31.23, 121.47, None),
        ("wechat", "s0:3", 1735642920, "2024-12-31", "19:02:00", "wx_jordan", "Jordan Park", 0, "wx_jordan", "Jordan Park", 0, "text", "Table by the window!", None, None, None, None),
        ("wechat", "s0:3b", 1735657200, "2024-12-31", "23:30:00", "wx_jordan", "Jordan Park", 0, "wx_me", "Alex", 1, "text", "Miss u already, great night!", None, None, None, None),
        # Noisy group chat on same day
        ("wechat", "s0:4", 1735643000, "2024-12-31", "19:03:20", "grp_1@chatroom", "Random Meme Group", 1, "wx_spam", "Spammer", 0, "text", "lol check this meme", None, None, None, None),
        ("wechat", "s0:5", 1735643100, "2024-12-31", "19:05:00", "grp_1@chatroom", "Random Meme Group", 1, "wx_me", "Alex", 1, "text", "Happy new year everyone!", None, None, None, None),
        # Chinese + Spanish birthday clues + cross-chat mention of Jordan!
        ("wechat", "s0:6", 1715310000, "2024-05-10", "11:00:00", "wx_lin", "Lin Wei", 0, "wx_me", "Alex", 1, "text", "祝你生日快乐！晚上一起吃饭吧", None, None, None, None),
        ("wechat", "s0:7", 1746846000, "2025-05-10", "11:00:00", "wx_lin", "Lin Wei", 0, "wx_me", "Alex", 1, "text", "Feliz cumple otra vez! Also Jordan says hi", None, None, None, None),
        # Earlier year same calendar day (12-31)
        ("photo", "photo:2023/nye.jpg", 1704020400, "2023-12-31", "19:00:00", "photos", "Photos", 0, "self", "Alex", 1, "photo", "[Photo] nye.jpg @ GPS(35.6762, 139.6503)", "GPS(35.6762, 139.6503)", 35.6762, 139.6503, None),
    ]
    # Add 30 arc messages for synthetic thread "Samira" across 3 months
    base_ts = 1700000000
    for i in range(30):
        month = "11" if i < 10 else ("12" if i < 20 else "01")
        yr = "2023" if i < 20 else "2024"
        day = f"{(i % 10) + 1:02d}"
        hr = "23:15:00" if i % 2 == 0 else "14:00:00"
        rows.append(
            (
                "wechat",
                f"s0:sam:{i}",
                base_ts + i * 86400,
                f"{yr}-{month}-{day}",
                hr,
                "wx_samira",
                "Samira",
                0,
                "wx_me" if i % 2 == 0 else "wx_samira",
                "Alex" if i % 2 == 0 else "Samira",
                1 if i % 2 == 0 else 0,
                "text",
                f"Arc message #{i}: planning dinner and miss u",
                None,
                None,
                None,
                None,
            )
        )

    conn.executemany(
        """
        INSERT INTO events
        (source, source_id, ts, date_local, time_local, thread_id, thread_name, is_group,
         sender_id, sender_name, is_self, event_type, text, location_name, lat, lon, meta_json)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        rows,
    )
    conn.commit()
    sync_fts_incremental(conn, rebuild=True)
    rebuild_threads_table(conn)
    conn.close()


class MemlogTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "life.sqlite"
        _seed_synthetic_db(self.db_path)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_cjk_english_text_only_and_grouped_search(self) -> None:
        conn = open_db(self.db_path, readonly=True)
        try:
            r_cn = search_life(conn, "生日")
            self.assertEqual(r_cn["count"], 1)
            self.assertEqual(r_cn["results"][0]["date"], "2024-05-10")

            r_es = search_life(conn, "cumple", person="Lin")
            self.assertEqual(r_es["count"], 1)

            # Searching "Jordan" with text_only + exclude_person finds Lin's mention, not Jordan's own thread!
            r_mentions = search_life(conn, "Jordan", exclude_person="Jordan", text_only=True)
            self.assertEqual(r_mentions["count"], 1)
            self.assertEqual(r_mentions["results"][0]["thread"], "Lin Wei")

            # group_by="thread" ranks threads cleanly across all contacts
            r_grp = search_life(conn, '"miss u"', text_only=True, group_by="thread", include_groups=False)
            self.assertEqual(r_grp["threads_matched"], 2)
            self.assertEqual(r_grp["results"][0]["thread"], "Samira")
            self.assertEqual(r_grp["results"][0]["hits"], 30)
            self.assertEqual(r_grp["results"][1]["thread"], "Jordan Park")
        finally:
            conn.close()

    def test_list_people_and_behavioral_signals(self) -> None:
        conn = open_db(self.db_path, readonly=True)
        try:
            ppl = list_people(conn, sort_by="total", min_messages=2, include_groups=False)
            names = [p["thread"] for p in ppl["people"]]
            self.assertIn("Samira", names)
            self.assertIn("Jordan Park", names)
            self.assertNotIn("Random Meme Group", names)
            sam = next(p for p in ppl["people"] if p["thread"] == "Samira")
            self.assertEqual(sam["total"], 30)
            self.assertAlmostEqual(sam["late_night_ratio"], 0.5, places=2)

            # Date-windowed list_people + min_active_days / self_ratio filters
            ppl_2025 = list_people(conn, date_from="2025-01-01", min_messages=1)
            self.assertEqual([p["thread"] for p in ppl_2025["people"]], ["Lin Wei"])

            ppl_multi = list_people(conn, min_messages=2, min_active_days=5, min_self_ratio=0.3, max_self_ratio=0.7)
            self.assertEqual([p["thread"] for p in ppl_multi["people"]], ["Samira"])
        finally:
            conn.close()

    def test_thread_timeline_arc_and_chronological(self) -> None:
        conn = open_db(self.db_path, readonly=True)
        try:
            arc = thread_timeline(conn, "Samira", mode="arc", limit=18)
            self.assertEqual(arc["thread"], "Samira")
            self.assertEqual(arc["total_meaningful_messages"], 30)
            phases = [s["phase"] for s in arc["segments"]]
            self.assertEqual(phases[0], "opening")
            self.assertEqual(phases[-1], "closing")
            self.assertIn("Arc message #0", arc["segments"][0]["messages"][0]["text"])
            self.assertIn("Arc message #29", arc["segments"][-1]["messages"][-1]["text"])

            chrono = thread_timeline(conn, "Samira", mode="chronological", date_from="2024-01-01", limit=50)
            self.assertEqual(chrono["count"], 10)
            self.assertFalse(chrono["truncated"])
        finally:
            conn.close()

    def test_day_snapshot_filters_group_noise_and_time_slice(self) -> None:
        conn = open_db(self.db_path, readonly=True)
        try:
            snap = day_snapshot(conn, "2024-12-31", window_days=0, include_groups=False)
            texts = [m["text"] for m in snap["timeline"]]
            self.assertIn("On my way to the ramen spot now", texts)
            self.assertIn("Happy new year everyone!", texts)
            self.assertNotIn("lol check this meme", texts)
            self.assertEqual(len(snap["active_group_chats"]), 1)
            self.assertEqual(snap["anchors_and_locations"][0]["location"], "Harbor Ramen — 88 West St")

            late = day_snapshot(conn, "2024-12-31", window_days=0, time_from="19:02", time_to="19:05")
            late_texts = [m["text"] for m in late["timeline"]]
            self.assertNotIn("On my way to the ramen spot now", late_texts)
            self.assertIn("Table by the window!", late_texts)
        finally:
            conn.close()

    def test_profiles_layer_revisions_and_person_summary(self) -> None:
        conn = open_db(self.db_path, readonly=False)
        try:
            r1 = save_profile(
                conn,
                key="person:jordan",
                kind="person",
                title="Jordan Park",
                relation="friend",
                summary="Met for NYE ramen at Harbor Ramen.",
                facts={"favorite_food": "ramen"},
                user_verified=False,
                as_of_date="2024-12-30",
            )
            self.assertEqual(r1["action"], "created")
            self.assertFalse(r1["profile"]["user_verified"])
            # 4 events on 2024-12-31 are newer than as_of_date 2024-12-30
            self.assertEqual(r1["profile"]["new_events_since_profile"], 4)

            # Update with user-verified correction; facts merge and previous revision archives
            r2 = save_profile(
                conn,
                key="person:jordan",
                kind="person",
                title="Jordan Park",
                relation="best-friend",
                summary="Best friend from college; NYE ramen at Harbor Ramen.",
                facts={"met_at": "college"},
                user_verified=True,
                as_of_date="2025-01-01",
            )
            self.assertEqual(r2["action"], "updated")
            self.assertTrue(r2["profile"]["user_verified"])
            self.assertEqual(r2["profile"]["facts"]["favorite_food"], "ramen")
            self.assertEqual(r2["profile"]["facts"]["met_at"], "college")
            self.assertEqual(r2["profile"]["new_events_since_profile"], 0)
            revs = conn.execute("SELECT COUNT(*) FROM profile_revisions WHERE key = 'person:jordan'").fetchone()[0]
            self.assertEqual(revs, 1)

            # Null value deletes a stale fact key cleanly
            r3 = save_profile(
                conn,
                key="person:jordan",
                kind="person",
                title="Jordan Park",
                relation="best-friend",
                summary="Best friend from college.",
                facts={"favorite_food": None},
                user_verified=True,
                as_of_date="2025-01-01",
            )
            self.assertNotIn("favorite_food", r3["profile"]["facts"])
            self.assertEqual(r3["profile"]["facts"]["met_at"], "college")

            # person_summary automatically attaches saved_profile + cross-chat mentions + peak_month_sample
            ps = person_summary(conn, "Jordan")
            self.assertEqual(ps["saved_profile"]["relation"], "best-friend")
            self.assertEqual(ps["mentions_in_other_chats"][0]["thread"], "Lin Wei")
            self.assertEqual(len(ps["monthly_cadence"]), 1)
            self.assertEqual(ps["peak_month_sample"]["month"], "2024-12")
            self.assertGreater(len(ps["peak_month_sample"]["messages"]), 0)

            # Export to Markdown
            out_dir = Path(self.tmp.name) / "notes"
            exp = export_profiles_markdown(conn, out_dir)
            self.assertEqual(exp["exported"], 1)
            md_text = Path(exp["files"][0]).read_text(encoding="utf-8")
            self.assertIn("USER-VERIFIED", md_text)
            self.assertIn("college", md_text)
        finally:
            conn.close()

    def test_thread_context_on_this_day_and_stats(self) -> None:
        conn = open_db(self.db_path, readonly=True)
        try:
            hit = search_life(conn, "Harbor")["results"][0]
            ctx = get_thread_context(conn, hit["event_id"], before=5, after=5)
            self.assertEqual(ctx["count"], 4)
            self.assertTrue(ctx["messages"][1]["anchor"])

            otd = on_this_day(conn, "12-31")
            self.assertEqual(otd["years_found"], 2)
            self.assertEqual([y["date"] for y in otd["years"]], ["2023-12-31", "2024-12-31"])

            st = life_stats(conn)
            self.assertEqual(st["total_events"], 39)
            self.assertEqual(st["location_events"], 2)
        finally:
            conn.close()

    def test_wechat_xml_parser(self) -> None:
        loc_xml = (
            '<?xml version="1.0"?><msg>'
            '<location x="31.211" y="121.500" label="123 Main Rd" poiname="Test Cafe" poiCategoryTips="Food:Coffee" />'
            "</msg>"
        )
        et, txt, loc, lat, lon, meta, pref = parse_wechat_message(48, loc_xml, False)
        self.assertEqual(et, "location")
        self.assertEqual(loc, "Test Cafe — 123 Main Rd")
        self.assertAlmostEqual(lat, 31.211)
        self.assertAlmostEqual(lon, 121.500)
        self.assertIsNone(pref)

        quote_xml = "<msg><appmsg><title>Sounds good!</title><type>57</type></appmsg></msg>"
        et2, txt2, *_ = parse_wechat_message((57 << 32) | 49, quote_xml, False)
        self.assertEqual(et2, "quote")
        self.assertEqual(txt2, "Sounds good!")

        et3, txt3, *_, pref3 = parse_wechat_message(1, "wxid_member1:\nHello group", True)
        self.assertEqual(et3, "text")
        self.assertEqual(txt3, "Hello group")
        self.assertEqual(pref3, "wxid_member1")

    def test_mcp_jsonrpc_v02_all_10_tools(self) -> None:
        r_init = handle_jsonrpc_request(self.db_path, {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
        self.assertEqual(r_init["result"]["serverInfo"]["version"], "0.2.1")

        r_list = handle_jsonrpc_request(self.db_path, {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
        names = [t["name"] for t in r_list["result"]["tools"]]
        self.assertEqual(
            names,
            [
                "day_snapshot",
                "search_life",
                "get_thread_context",
                "person_summary",
                "thread_timeline",
                "list_people",
                "on_this_day",
                "life_stats",
                "get_profiles",
                "save_profile",
            ],
        )

        # Call save_profile then get_profiles over JSON-RPC
        r_save = handle_jsonrpc_request(
            self.db_path,
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "save_profile",
                    "arguments": {
                        "key": "person:samira",
                        "kind": "person",
                        "title": "Samira",
                        "relation": "dated",
                        "summary": "Dated late 2023 to early 2024.",
                        "user_verified": False,
                    },
                },
            },
        )
        self.assertFalse(r_save["result"]["isError"])

        r_get = handle_jsonrpc_request(
            self.db_path,
            {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "get_profiles", "arguments": {"query": "Samira"}}},
        )
        payload = json.loads(r_get["result"]["content"][0]["text"])
        self.assertEqual(payload["count"], 1)
        self.assertEqual(payload["profiles"][0]["relation"], "dated")

    def test_fts_query_punctuation_and_text_only(self) -> None:
        q = build_fts_query("what's up @foo -bar? 生日快乐", text_only=True)
        self.assertTrue(q.startswith("{text location_name} : ("))
        self.assertIn('"生 日 快 乐"', q)
        self.assertNotIn("?", q)

    def test_install_hermes_yaml_escaping(self) -> None:
        from memlog.cli import _install_hermes

        cfg = Path(self.tmp.name) / "config.yaml"
        cfg.write_text('mcp_servers:\n  existing:\n    command: "python"\n', encoding="utf-8")
        res = _install_hermes(Path(self.tmp.name), cfg)
        self.assertEqual(res["action"], "inserted")
        text = cfg.read_text(encoding="utf-8")
        self.assertNotIn('"C:\\U', text)
        res2 = _install_hermes(Path(self.tmp.name), cfg)
        self.assertEqual(res2["action"], "updated")
        self.assertEqual(cfg.read_text(encoding="utf-8").count("  memlog:"), 1)


if __name__ == "__main__":
    unittest.main()
