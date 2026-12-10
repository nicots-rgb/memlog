"""Synthetic unit tests for memlog (zero personal data)."""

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
    get_thread_context,
    life_stats,
    on_this_day,
    open_db,
    person_summary,
    search_life,
    sync_fts_incremental,
)


def _seed_synthetic_db(db_path: Path) -> None:
    conn = open_db(db_path, readonly=False)
    rows = [
        # 2024-12-31 NYE dinner with Jordan
        ("wechat", "s0:1", 1735642800, "2024-12-31", "19:00:00", "wx_jordan", "Jordan Park", 0, "wx_me", "Alex", 1, "text", "On my way to the ramen spot now", None, None, None, None),
        ("wechat", "s0:2", 1735642860, "2024-12-31", "19:01:00", "wx_jordan", "Jordan Park", 0, "wx_jordan", "Jordan Park", 0, "location", "[Location] Harbor Ramen — 88 West St", "Harbor Ramen — 88 West St", 31.23, 121.47, None),
        ("wechat", "s0:3", 1735642920, "2024-12-31", "19:02:00", "wx_jordan", "Jordan Park", 0, "wx_jordan", "Jordan Park", 0, "text", "Table by the window!", None, None, None, None),
        # Noisy group chat on same day
        ("wechat", "s0:4", 1735643000, "2024-12-31", "19:03:20", "grp_1@chatroom", "Random Meme Group", 1, "wx_spam", "Spammer", 0, "text", "lol check this meme", None, None, None, None),
        ("wechat", "s0:5", 1735643100, "2024-12-31", "19:05:00", "grp_1@chatroom", "Random Meme Group", 1, "wx_me", "Alex", 1, "text", "Happy new year everyone!", None, None, None, None),
        # Chinese + Spanish birthday clues
        ("wechat", "s0:6", 1715310000, "2024-05-10", "11:00:00", "wx_lin", "Lin Wei", 0, "wx_me", "Alex", 1, "text", "祝你生日快乐！晚上一起吃饭吧", None, None, None, None),
        ("wechat", "s0:7", 1746846000, "2025-05-10", "11:00:00", "wx_lin", "Lin Wei", 0, "wx_me", "Alex", 1, "text", "Feliz cumple otra vez!", None, None, None, None),
        # Earlier year same calendar day (12-31)
        ("photo", "photo:2023/nye.jpg", 1704020400, "2023-12-31", "19:00:00", "photos", "Photos", 0, "self", "Alex", 1, "photo", "[Photo] nye.jpg @ GPS(35.6762, 139.6503)", "GPS(35.6762, 139.6503)", 35.6762, 139.6503, None),
    ]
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
    conn.close()


class MemlogTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "life.sqlite"
        _seed_synthetic_db(self.db_path)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_cjk_and_english_search(self) -> None:
        conn = open_db(self.db_path, readonly=True)
        try:
            r_cn = search_life(conn, "生日")
            self.assertEqual(r_cn["count"], 1)
            self.assertEqual(r_cn["results"][0]["date"], "2024-05-10")

            r_es = search_life(conn, "cumple", person="Lin")
            self.assertEqual(r_es["count"], 1)
            self.assertEqual(r_es["results"][0]["date"], "2025-05-10")

            r_en = search_life(conn, '"Harbor Ramen"')
            self.assertEqual(r_en["count"], 1)
            self.assertIn("Harbor Ramen", r_en["results"][0]["location"])
        finally:
            conn.close()

    def test_day_snapshot_filters_group_noise(self) -> None:
        conn = open_db(self.db_path, readonly=True)
        try:
            snap = day_snapshot(conn, "2024-12-31", window_days=0, include_groups=False)
            texts = [m["text"] for m in snap["timeline"]]
            self.assertIn("On my way to the ramen spot now", texts)
            self.assertIn("Happy new year everyone!", texts)  # self group message kept
            self.assertNotIn("lol check this meme", texts)  # other group chatter excluded
            self.assertEqual(len(snap["active_group_chats"]), 1)
            self.assertEqual(snap["anchors_and_locations"][0]["location"], "Harbor Ramen — 88 West St")

            # Time slice filter works for drilling into afternoon/evening
            late = day_snapshot(conn, "2024-12-31", window_days=0, time_from="19:02", time_to="19:05")
            late_texts = [m["text"] for m in late["timeline"]]
            self.assertNotIn("On my way to the ramen spot now", late_texts)
            self.assertIn("Table by the window!", late_texts)
        finally:
            conn.close()

    def test_thread_context_and_person_summary(self) -> None:
        conn = open_db(self.db_path, readonly=True)
        try:
            hit = search_life(conn, "Harbor")["results"][0]
            ctx = get_thread_context(conn, hit["event_id"], before=5, after=5)
            self.assertEqual(ctx["count"], 3)
            self.assertTrue(ctx["messages"][1]["anchor"])

            ps = person_summary(conn, "Jordan")
            self.assertEqual(ps["primary_thread"], "Jordan Park")
            self.assertEqual(ps["matched_threads"][0]["total"], 3)
        finally:
            conn.close()

    def test_on_this_day_and_stats(self) -> None:
        conn = open_db(self.db_path, readonly=True)
        try:
            otd = on_this_day(conn, "12-31")
            self.assertEqual(otd["years_found"], 2)
            self.assertEqual([y["date"] for y in otd["years"]], ["2023-12-31", "2024-12-31"])

            st = life_stats(conn)
            self.assertEqual(st["total_events"], 8)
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

    def test_mcp_jsonrpc_protocol(self) -> None:
        r_init = handle_jsonrpc_request(self.db_path, {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
        self.assertEqual(r_init["result"]["serverInfo"]["name"], "memlog")

        r_list = handle_jsonrpc_request(self.db_path, {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
        names = [t["name"] for t in r_list["result"]["tools"]]
        self.assertEqual(names, ["day_snapshot", "search_life", "get_thread_context", "person_summary", "on_this_day", "life_stats"])

        r_call = handle_jsonrpc_request(
            self.db_path,
            {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "search_life", "arguments": {"query": "ramen"}}},
        )
        self.assertFalse(r_call["result"]["isError"])
        payload = json.loads(r_call["result"]["content"][0]["text"])
        self.assertEqual(payload["count"], 2)

    def test_fts_query_punctuation_safety(self) -> None:
        q = build_fts_query("what's up @foo -bar? 生日快乐")
        self.assertIn('"生 日 快 乐"', q)
        self.assertNotIn("?", q)

    def test_install_hermes_yaml_escaping(self) -> None:
        from memlog.cli import _install_hermes

        cfg = Path(self.tmp.name) / "config.yaml"
        cfg.write_text("mcp_servers:\n  existing:\n    command: \"python\"\n", encoding="utf-8")
        res = _install_hermes(Path(self.tmp.name), cfg)
        self.assertEqual(res["action"], "inserted")
        text = cfg.read_text(encoding="utf-8")
        # Ensure double-quoted Windows backslashes stay escaped (no unescaped \U)
        self.assertNotIn('"C:\\U', text)
        self.assertIn("\\\\", text) if "\\" in str(Path(self.tmp.name)) else None
        # Re-running updates idempotently
        res2 = _install_hermes(Path(self.tmp.name), cfg)
        self.assertEqual(res2["action"], "updated")
        self.assertEqual(cfg.read_text(encoding="utf-8").count("  memlog:"), 1)


if __name__ == "__main__":
    unittest.main()
