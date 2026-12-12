"""Synthetic unit tests for memlog v0.2 (zero personal data)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from memlog import __version__
from memlog.adapters.google_workspace import classify_email
from memlog.adapters.mtp_photos import cluster_photo_records, infer_dt_from_filename
from memlog.adapters.wechat4 import parse_wechat_message
from memlog.exif_fast import parse_jpeg_exif_header
from memlog.geo import OfflineGeocoder
from memlog.mcp_server import handle_jsonrpc_request
from memlog.schema import (
    build_fts_query,
    day_snapshot,
    encounters,
    export_profiles_markdown,
    fetch_detail,
    get_profiles,
    get_thread_context,
    life_stats,
    list_people,
    list_places,
    on_this_day,
    open_db,
    person_summary,
    rebuild_threads_table,
    resolve_person,
    save_profile,
    search_life,
    set_meta,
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
        ("photo", "photo:2023/nye.jpg", 1704020400, "2023-12-31", "19:00:00", "photos", "Photos", 0, "self", "Alex", 1, "photo", "[Photos] 3 photos/videos in Roppongi, Tokyo, Japan (19:00; DCIM/Camera)", "Roppongi, Tokyo, Japan", 35.6619, 139.7281, None),
        ("photo", "photo:2024/nyd.jpg", 1704106800, "2024-01-01", "11:00:00", "photos", "Photos", 0, "self", "Alex", 1, "photo", "[Photos] 2 photos/videos in Kyoto, Japan (11:00; DCIM/Camera)", "Kyoto, Japan", 35.0116, 135.7681, None),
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
            self.assertEqual(st["total_events"], 40)
            self.assertEqual(st["location_events"], 3)
            self.assertNotIn("Photos", [t["thread"] for t in st["top_1on1_threads"]])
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

    def test_mcp_jsonrpc_v10_all_14_tools(self) -> None:
        r_init = handle_jsonrpc_request(self.db_path, {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
        self.assertEqual(r_init["result"]["serverInfo"]["version"], __version__)

        r_list = handle_jsonrpc_request(self.db_path, {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
        names = [t["name"] for t in r_list["result"]["tools"]]
        self.assertEqual(
            names,
            [
                "day_snapshot",
                "search_life",
                "fetch_detail",
                "get_thread_context",
                "resolve_person",
                "person_summary",
                "encounters",
                "thread_timeline",
                "list_people",
                "list_places",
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

    def test_list_places_and_offline_photo_pipeline(self) -> None:
        from datetime import timedelta, timezone
        import struct

        # 1. list_places across trip / country / place modes
        conn = open_db(self.db_path, readonly=True)
        try:
            trips = list_places(conn, group_by="trip")
            self.assertEqual(trips["count"], 1)
            self.assertEqual(trips["results"][0]["country"], "Japan")
            self.assertEqual(trips["results"][0]["from_date"], "2023-12-31")
            self.assertEqual(trips["results"][0]["to_date"], "2024-01-01")

            countries = list_places(conn, group_by="country")
            self.assertEqual(countries["results"][0]["country"], "Japan")
            self.assertEqual(countries["results"][0]["days"], 2)

            places = list_places(conn, query="Kyoto", group_by="place")
            self.assertEqual(places["count"], 1)
            self.assertEqual(places["results"][0]["location"], "Kyoto, Japan")

            # list_people excludes synthetic photo threads
            ppl = list_people(conn, min_messages=1)
            self.assertNotIn("Photos", [p["thread"] for p in ppl["people"]])
        finally:
            conn.close()

        # 1b. Home-base auto-detection + domestic GPS-distance splitting
        db2 = Path(self.tmp.name) / "trips.sqlite"
        c2 = open_db(db2, readonly=False)
        try:
            trip_rows = []
            # 25 home days in synthetic HomeCity (40.71, -74.00)
            for i in range(25):
                day = f"2024-01-{i+1:02d}"
                trip_rows.append(("photo", f"h:{i}", 1704067200 + i * 86400, day, "12:00:00", "photos", "Photos", 0, "self", "Alex", 1, "photo", "Home", "HomeCity, Exampleland", 40.71 + i * 0.001, -74.00, None))
            # Short domestic trip A (150 km away: 42.0, -74.0) on Jan 26-27
            trip_rows.append(("photo", "t:a1", 1706227200, "2024-01-26", "12:00:00", "photos", "Photos", 0, "self", "Alex", 1, "photo", "TripA", "LakeTown, Exampleland", 42.0, -74.0, None))
            trip_rows.append(("photo", "t:a2", 1706313600, "2024-01-27", "12:00:00", "photos", "Photos", 0, "self", "Alex", 1, "photo", "TripA", "LakeTown, Exampleland", 42.05, -74.0, None))
            # Return home Jan 28 -> MUST split Trip A from Trip B even though <6 days and same country!
            trip_rows.append(("photo", "h:ret", 1706400000, "2024-01-28", "12:00:00", "photos", "Photos", 0, "self", "Alex", 1, "photo", "Home", "HomeCity, Exampleland", 40.71, -74.00, None))
            # Domestic trip B (same city LakeTown, Jan 29)
            trip_rows.append(("photo", "t:b1", 1706486400, "2024-01-29", "12:00:00", "photos", "Photos", 0, "self", "Alex", 1, "photo", "TripB", "LakeTown, Exampleland", 42.0, -74.0, None))
            # Far domestic flight (>1000 km away, Jan 30) -> MUST split from Trip B!
            trip_rows.append(("photo", "t:c1", 1706572800, "2024-01-30", "12:00:00", "photos", "Photos", 0, "self", "Alex", 1, "photo", "TripC", "CoastCity, Exampleland", 30.0, -81.0, None))
            c2.executemany(
                "INSERT INTO events (source, source_id, ts, date_local, time_local, thread_id, thread_name, is_group, sender_id, sender_name, is_self, event_type, text, location_name, lat, lon, meta_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                trip_rows,
            )
            c2.commit()
            res_trips = list_places(c2, group_by="trip")
            self.assertEqual(res_trips["home_detected"]["label"], "HomeCity, Exampleland")
            self.assertEqual(res_trips["home_days_excluded"], 26)
            self.assertEqual(res_trips["count"], 3)
            self.assertEqual([t["from_date"] for t in res_trips["results"]], ["2024-01-26", "2024-01-29", "2024-01-30"])
            self.assertEqual(res_trips["results"][0]["days"], 2)
            self.assertEqual(res_trips["results"][2]["places"], ["CoastCity, Exampleland"])
        finally:
            c2.close()

        # 2. OfflineGeocoder neighborhood + metro major_city formatting
        geo_dir = Path(self.tmp.name) / "geo"
        geo_dir.mkdir()
        (geo_dir / "countryInfo.txt").write_text("JP\tJPN\t392\tJA\tJapan\n", encoding="utf-8")
        (geo_dir / "cities5000.txt").write_text(
            "1\tRoppongi\tRoppongi\t\t35.662\t139.731\tP\tPPL\tJP\t\t\t\t\t\t12000\t\t\tAsia/Tokyo\t2024-01-01\n"
            "2\tTokyo\tTokyo\t\t35.689\t139.692\tP\tPPLC\tJP\t\t\t\t\t\t9733276\t\t\tAsia/Tokyo\t2024-01-01\n"
            "3\tKyoto\tKyoto\t\t35.011\t135.768\tP\tPPLA\tJP\t\t\t\t\t\t1465000\t\t\tAsia/Tokyo\t2024-01-01\n",
            encoding="utf-8",
        )
        geo = OfflineGeocoder(geo_dir)
        self.assertEqual(geo.lookup(35.6619, 139.7281)["label"], "Roppongi, Tokyo, Japan")
        self.assertEqual(geo.lookup(35.012, 135.769)["label"], "Kyoto, Japan")

        # 3. infer_dt_from_filename + cluster_photo_records nearest-in-time folding
        tz8 = timezone(timedelta(hours=8))
        dt = infer_dt_from_filename("20230411_173626.jpg", tz8)
        self.assertIsNotNone(dt)
        self.assertEqual(dt.strftime("%Y-%m-%d %H:%M:%S"), "2023-04-11 17:36:26")

        recs = [
            {"name": "a.jpg", "folder": "DCIM/Camera", "ts": 1000, "date_local": "2023-04-11", "time_local": "09:00:00", "lat": 35.012, "lon": 135.769, "camera": "CamA"},
            {"name": "b.jpg", "folder": "DCIM/Camera", "ts": 1200, "date_local": "2023-04-11", "time_local": "09:03:20", "lat": None, "lon": None, "camera": ""},
            {"name": "c.jpg", "folder": "DCIM/Camera", "ts": 30000, "date_local": "2023-04-11", "time_local": "17:00:00", "lat": 35.662, "lon": 139.731, "camera": "CamA"},
            {"name": "d.jpg", "folder": "DCIM/Camera", "ts": 30500, "date_local": "2023-04-11", "time_local": "17:08:20", "lat": None, "lon": None, "camera": ""},
        ]
        clustered = cluster_photo_records(recs, geo, self_name="Alex")
        self.assertEqual(len(clustered), 2)
        self.assertEqual(clustered[0][13], "Kyoto, Japan")
        self.assertIn("2 photos/videos", clustered[0][12])
        self.assertEqual(clustered[1][13], "Roppongi, Tokyo, Japan")
        self.assertIn("2 photos/videos", clustered[1][12])

        # 4. parse_jpeg_exif_header on synthetic little-endian TIFF EXIF+GPS payload
        # Build minimal TIFF: header(8) + IFD0(2 + 2*12 + 4 = 30 -> off 38) + GPS IFD(2 + 4*12 + 4 = 54 -> off 92) + rationals(48) + dt(20)
        gps_off = 38
        lat_off = 92
        lon_off = 116
        dt_off = 140
        dt_bytes = b"2023:04:11 17:36:26\x00"
        tiff = bytearray()
        tiff += b"II" + struct.pack("<HI", 42, 8)
        # IFD0: 2 entries (DateTime=0x0132, GPSInfo=0x8825)
        tiff += struct.pack("<H", 2)
        tiff += struct.pack("<HHII", 0x0132, 2, len(dt_bytes), dt_off)
        tiff += struct.pack("<HHII", 0x8825, 4, 1, gps_off)
        tiff += struct.pack("<I", 0)
        # GPS IFD: 4 entries (LatRef='N', Lat=35 deg, LonRef='E', Lon=135.5 deg)
        tiff += struct.pack("<H", 4)
        tiff += struct.pack("<HHI", 0x0001, 2, 2) + b"N\x00\x00\x00"
        tiff += struct.pack("<HHII", 0x0002, 5, 3, lat_off)
        tiff += struct.pack("<HHI", 0x0003, 2, 2) + b"E\x00\x00\x00"
        tiff += struct.pack("<HHII", 0x0004, 5, 3, lon_off)
        tiff += struct.pack("<I", 0)
        # Rationals + DateTime
        tiff += struct.pack("<IIIIII", 35, 1, 0, 1, 0, 1)
        tiff += struct.pack("<IIIIII", 135, 1, 30, 1, 0, 1)
        tiff += dt_bytes
        app1_body = b"Exif\x00\x00" + bytes(tiff)
        jpeg = b"\xFF\xD8\xFF\xE1" + struct.pack(">H", len(app1_body) + 2) + app1_body + b"\xFF\xD9"
        parsed = parse_jpeg_exif_header(jpeg)
        self.assertEqual(parsed["datetime"], "2023:04:11 17:36:26")
        self.assertAlmostEqual(parsed["lat"], 35.0, places=4)
        self.assertAlmostEqual(parsed["lon"], 135.5, places=4)

    def test_v10_aliases_encounters_selective_sources_and_email_classifier(self) -> None:
        conn = open_db(self.db_path, readonly=False)
        try:
            # Add synthetic decoy + real alias-mapped thread + Calendar + Gmail + Drive + Telegram
            extra = [
                ("wechat", "s0:decoy", 1730000000, "2024-10-27", "10:00:00", "wx_decoy", "Robs Friend", 0, "wx_decoy", "Robs Friend", 0, "text", "hey", None, None, None, None, "personal"),
                ("wechat", "s0:rgv1", 1730100000, "2024-10-28", "18:00:00", "wx_rgv", "RGV X", 0, "wx_me", "Alex", 1, "text", "On my way to the jazz bar now!", None, None, None, None, "personal"),
                ("wechat", "s0:rgv2", 1730100060, "2024-10-28", "18:01:00", "wx_rgv", "RGV X", 0, "wx_rgv", "RGV X", 0, "location", "[Location] Blue Note Jazz", "Blue Note Jazz", 31.22, 121.45, None, "personal"),
                ("wechat", "s0:rgv3", 1730100120, "2024-10-28", "18:02:00", "wx_rgv", "RGV X", 0, "wx_rgv", "RGV X", 0, "text", "Inside at the bar, see you!", None, None, None, None, "personal"),
                ("calendar", "gcal:1", 1730100000, "2024-10-28", "18:00:00", "calendar", "Google Calendar", 0, "self", "Alex", 1, "calendar", "[Calendar] Jazz night with Robert @ Blue Note", "Blue Note", None, None, None, "calendar"),
                ("gmail", "gm:1", 1730100000, "2024-10-28", "09:00:00", "gmail:t1", "Airline Co", 0, "booking@airline.example", "Airline Co", 0, "email", "[Email · travel] Flight confirmation to Tokyo — Booking ABC123", None, None, None, '{"gmail_id":"gm:1"}', "travel"),
                ("gdrive", "gd:1", 1730100000, "2024-10-28", "11:00:00", "gdrive", "Google Drive", 0, "self", "Alex", 1, "drive", "[Drive · Doc] Tokyo Trip Notes (modified 2024-10-28)", None, None, None, '{"file_id":"gd:1"}', "drive"),
                ("telegram", "tg:99:1", 1730103600, "2024-10-28", "19:00:00", "tg:99", "Sam TG", 0, "99", "Sam TG", 0, "text", "Catching jazz later?", None, None, None, None, "personal"),
            ]
            conn.executemany(
                "INSERT INTO events (source, source_id, ts, date_local, time_local, thread_id, thread_name, is_group, sender_id, sender_name, is_self, event_type, text, location_name, lat, lon, meta_json, category) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                extra,
            )
            conn.commit()
            sync_fts_incremental(conn, rebuild=True)
            rebuild_threads_table(conn)

            # Bind alias "Robert" -> thread "RGV X"
            save_profile(
                conn,
                key="person:robert",
                kind="person",
                title="Robert",
                relation="friend",
                thread="RGV X",
                aliases=["Rob", "Robert"],
                summary="Jazz friend.",
                user_verified=True,
            )

            # resolve_person maps "Robert" to "RGV X" at rank 0
            rp = resolve_person(conn, "Robert")
            self.assertEqual(rp["candidates"][0]["thread"], "RGV X")
            self.assertEqual(rp["candidates"][0]["match_reason"], "profile_alias")

            # person_summary accepts `person=` and attaches paired pin context
            ps = person_summary(conn, person="Robert")
            self.assertEqual(ps["primary_thread"], "RGV X")
            self.assertTrue(len(ps["recent_locations"][0]["context"]) >= 1)

            # encounters combines pins + meetup cues + calendar overlap in ONE call
            enc = encounters(conn, "Robert")
            self.assertEqual(enc["resolved_thread"], "RGV X")
            self.assertEqual(enc["encounters"][0]["date"], "2024-10-28")
            self.assertEqual(len(enc["encounters"][0]["pins"]), 1)
            self.assertEqual(len(enc["encounters"][0]["calendar"]), 1)

            # search_life returns hits_by_source, filters by sources + category + with_context
            s_all = search_life(conn, "Tokyo", text_only=True)
            self.assertIn("gmail", s_all["hits_by_source"])
            self.assertIn("gdrive", s_all["hits_by_source"])
            s_gm = search_life(conn, "Tokyo", sources=["gmail"], category="travel", text_only=True)
            self.assertEqual(s_gm["count"], 1)
            self.assertEqual(s_gm["results"][0]["source"], "gmail")

            s_ctx = search_life(conn, "jazz", sources=["wechat"], with_context=True)
            self.assertGreaterEqual(len(s_ctx["results"][0]["context"]), 1)

            # day_snapshot capped per-source anchors + events_by_source
            snap = day_snapshot(conn, "2024-10-28")
            self.assertIn("calendar", snap["anchors_by_source"])
            self.assertIn("gmail", snap["anchors_by_source"])
            self.assertIn("gdrive", snap["anchors_by_source"])

            # fetch_detail returns expanded chat context
            det = fetch_detail(conn, s_ctx["results"][0]["event_id"], context_window=3)
            self.assertEqual(det["source"], "wechat")
            self.assertGreaterEqual(len(det["thread_context"]), 2)

            # life_stats 60-day photo sync nudge
            set_meta(conn, "last_photo_sync_at", "2025-01-01T00:00:00+00:00")
            conn.commit()
            st = life_stats(conn)
            self.assertTrue(st["sync_freshness"]["photo_sync_due"])
            self.assertGreater(st["sync_freshness"]["photo_sync_age_days"], 60)

            # Gmail index-time classifier
            keep_tr, cat_tr = classify_email({"subject": "Your Flight Confirmation to Kyoto", "from": "noreply@trip.com"}, ["INBOX"], "Boarding pass attached")
            self.assertTrue(keep_tr)
            self.assertEqual(cat_tr, "travel")
            keep_pr, cat_pr = classify_email({"subject": "50% off summer sale!", "from": "promo@shop.com", "list-unsubscribe": "<mailto:unsub@shop.com>"}, ["CATEGORY_PROMOTIONS"], "Buy now")
            self.assertFalse(keep_pr)
            self.assertEqual(cat_pr, "promo")
            keep_me, cat_me = classify_email({"subject": "Dinner Friday?", "from": "friend@example.com"}, ["INBOX"], "Want to meet at 7?")
            self.assertTrue(keep_me)
            self.assertEqual(cat_me, "personal")
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
