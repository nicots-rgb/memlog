"""Read-only WeChat 4.x (Windows xwechat_files / SQLCipher 4) adapter for memlog.

- Zero hardcoded user paths or account IDs: auto-discovers xwechat_files.
- Zero DLL injection, hooks, or admin elevation required when Weixin.exe runs
  under the current user account: recovers the per-process 32-byte XOR mask
  directly from SQLCipher codec_ctx/cipher_ctx known-plaintext salt_hex.
- Caches verified per-DB keys via Windows DPAPI in <vault>/secrets/wechat-keys.sec.
- Replays committed WAL frames and skips SQLite's 1 GiB lock-byte page safely.
- Supports fast incremental sync by tracking max local_id per (shard, table).
"""

from __future__ import annotations

import ctypes
import ctypes.wintypes as wt
import hashlib
import hmac
import html
import json
import os
import re
import sqlite3
import struct
import subprocess
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any

from memlog.schema import open_db, rebuild_threads_table, set_meta, sync_fts_incremental
from memlog.secrets import read_secret_file, write_secret_file

PAGE_SIZE = 4096
RESERVE_SIZE = 80
HMAC_SIZE = 64

RE_TITLE = re.compile(r"<title>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</title>", re.S)
RE_DES = re.compile(r"<des>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</des>", re.S)
RE_URL = re.compile(r"<url>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</url>", re.S)
RE_LOC_ATTR = re.compile(r'(\w+)="([^"]*)"')
RE_LOC_TAG = re.compile(r"<location\s+([^>]+)/?>", re.S)
RE_GROUP_PREFIX = re.compile(r"^([a-zA-Z0-9_@.-]+):\n", re.S)
RE_XML_TAGS = re.compile(r"<[^>]+>")
RE_FEES = re.compile(r"<feedesc>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</feedesc>", re.S)
RE_PAYMEMO = re.compile(r"<pay_memo>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</pay_memo>", re.S)


def discover_wechat4_dir(override: Path | None = None) -> tuple[Path, str]:
    """Return (db_storage_path, self_wxid) for Windows WeChat 4.x."""
    if override:
        p = override.resolve()
        db_storage = p if p.name == "db_storage" else (p / "db_storage")
        if not db_storage.is_dir():
            raise FileNotFoundError(f"db_storage not found under {override}")
        self_wxid = _infer_wxid_from_dir(db_storage.parent.name)
        return db_storage, self_wxid

    base = Path.home() / "Documents" / "xwechat_files"
    if not base.is_dir():
        raise FileNotFoundError(f"WeChat 4.x directory not found: {base}")

    candidates: list[tuple[float, Path, str]] = []
    for child in base.iterdir():
        if not child.is_dir() or child.name in ("all_users", "WMPF"):
            continue
        dbs = child / "db_storage"
        if (dbs / "message").is_dir():
            mtime = (dbs / "message").stat().st_mtime
            candidates.append((mtime, dbs, _infer_wxid_from_dir(child.name)))

    if not candidates:
        raise FileNotFoundError(f"No WeChat 4.x account db_storage found under {base}")
    candidates.sort(key=lambda x: x[0], reverse=True)
    return candidates[0][1], candidates[0][2]


def _infer_wxid_from_dir(dirname: str) -> str:
    # WeChat 4.x uses "<wxid>_<4hex>" (e.g. "wxid_abcdef123456_3313")
    m = re.match(r"^(wxid_[a-zA-Z0-9]+)_[0-9a-fA-F]{4}$", dirname)
    if m:
        return m.group(1)
    if "_" in dirname:
        parts = dirname.rsplit("_", 1)
        if len(parts[1]) == 4 and all(c in "0123456789abcdefABCDEF" for c in parts[1]):
            return parts[0]
    return dirname


def _read_file_shared(path: Path, max_bytes: int | None = None) -> bytes:
    """Read a file even if WeChat holds an open SQLite handle on Windows."""
    if os.name != "nt":
        with path.open("rb") as f:
            return f.read() if max_bytes is None else f.read(max_bytes)

    k32 = ctypes.windll.kernel32
    k32.CreateFileW.restype = ctypes.c_void_p
    k32.CreateFileW.argtypes = [
        wt.LPCWSTR, wt.DWORD, wt.DWORD, ctypes.c_void_p, wt.DWORD, wt.DWORD, ctypes.c_void_p
    ]
    h = k32.CreateFileW(str(path), 0x80000000, 7, None, 3, 0, None)
    if not h or h == ctypes.c_void_p(-1).value:
        raise OSError(f"CreateFileW failed for {path}: {ctypes.GetLastError()}")
    try:
        chunks = []
        remaining = max_bytes
        chunk_sz = 4 * 1024 * 1024
        while True:
            to_read = chunk_sz if remaining is None else min(chunk_sz, remaining)
            if to_read <= 0:
                break
            buf = ctypes.create_string_buffer(to_read)
            read = wt.DWORD(0)
            ok = k32.ReadFile(ctypes.c_void_p(h), buf, to_read, ctypes.byref(read), None)
            if not ok or read.value == 0:
                break
            chunks.append(buf.raw[: read.value])
            if remaining is not None:
                remaining -= read.value
        return b"".join(chunks)
    finally:
        k32.CloseHandle(ctypes.c_void_p(h))


class _MBI(ctypes.Structure):
    _fields_ = [
        ("BaseAddress", ctypes.c_void_p),
        ("AllocationBase", ctypes.c_void_p),
        ("AllocationProtect", wt.DWORD),
        ("PartitionId", wt.WORD),
        ("RegionSize", ctypes.c_size_t),
        ("State", wt.DWORD),
        ("Protect", wt.DWORD),
        ("Type", wt.DWORD),
    ]


def _read_mem(h: Any, addr: int, size: int) -> bytes | None:
    if addr < 0x10000 or addr > 0x7FFFFFFFFFFF:
        return None
    buf = ctypes.create_string_buffer(size)
    nread = ctypes.c_size_t(0)
    ok = ctypes.windll.kernel32.ReadProcessMemory(h, ctypes.c_void_p(addr), buf, size, ctypes.byref(nread))
    if not ok or nread.value < size:
        return None
    return buf.raw[:size]


def verify_sqlcipher4_key(enc_key: bytes, page1: bytes) -> bool:
    from Crypto.Cipher import AES

    if len(enc_key) != 32 or len(page1) < PAGE_SIZE:
        return False
    salt = page1[:16]
    mac_salt = bytes(b ^ 0x3A for b in salt)
    mac_key = hashlib.pbkdf2_hmac("sha512", enc_key, mac_salt, 2, dklen=32)
    hdata = page1[16 : PAGE_SIZE - HMAC_SIZE] + struct.pack("<I", 1)
    if not hmac.compare_digest(
        hmac.new(mac_key, hdata, hashlib.sha512).digest(),
        page1[PAGE_SIZE - HMAC_SIZE : PAGE_SIZE],
    ):
        return False
    iv = page1[PAGE_SIZE - RESERVE_SIZE : PAGE_SIZE - HMAC_SIZE]
    pt = AES.new(enc_key, AES.MODE_CBC, iv).decrypt(page1[16 : PAGE_SIZE - RESERVE_SIZE])
    return pt[0:2] == b"\x10\x00" and pt[2] in (1, 2) and pt[3] in (1, 2) and pt[5:8] == b"\x40\x20\x20"


def extract_keys_from_running_weixin(db_storage: Path) -> dict[str, str]:
    """Read-only scan of running Weixin.exe to recover verified SQLCipher 4 keys."""
    if os.name != "nt":
        raise RuntimeError("Weixin.exe live memory scan is supported on Windows only.")

    salts: dict[bytes, str] = {}
    pages: dict[str, bytes] = {}
    for p in sorted(db_storage.rglob("*.db")):
        rel = p.relative_to(db_storage).as_posix()
        try:
            page1 = _read_file_shared(p, PAGE_SIZE)
        except Exception:
            continue
        if len(page1) == PAGE_SIZE and not page1.startswith(b"SQLite format 3\x00"):
            salts[page1[:16]] = rel
            pages[rel] = page1

    out = subprocess.check_output(
        [
            "powershell",
            "-NoProfile",
            "-Command",
            "(Get-Process -Name Weixin -ErrorAction SilentlyContinue | Sort-Object WorkingSet64 -Descending).Id",
        ],
        text=True,
    )
    pids = [int(x.strip()) for x in out.splitlines() if x.strip().isdigit()]
    if not pids:
        raise RuntimeError("Weixin.exe is not running. Open and sign in to WeChat 4.x first.")

    k32 = ctypes.windll.kernel32
    k32.OpenProcess.restype = ctypes.c_void_p
    k32.OpenProcess.argtypes = [wt.DWORD, wt.BOOL, wt.DWORD]
    k32.VirtualQueryEx.restype = ctypes.c_size_t
    k32.VirtualQueryEx.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.POINTER(_MBI), ctypes.c_size_t]
    k32.ReadProcessMemory.restype = wt.BOOL
    k32.ReadProcessMemory.argtypes = [
        ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_size_t, ctypes.POINTER(ctypes.c_size_t)
    ]

    sig = struct.pack("<II", 256000, 2)
    collected: dict[str, tuple[bytes, bytes]] = {}
    plain_keys: dict[str, str] = {}
    pat_xhex = re.compile(rb"x'([0-9a-fA-F]{64})([0-9a-fA-F]{32})'")
    salt_hex_map = {s.hex().lower(): rel for s, rel in salts.items()}

    for pid in pids:
        h = k32.OpenProcess(0x0010 | 0x0400, False, pid)
        if not h:
            continue
        try:
            addr = 0
            mbi = _MBI()
            while addr < 0x7FFFFFFFFFFF:
                if not k32.VirtualQueryEx(h, ctypes.c_void_p(addr), ctypes.byref(mbi), ctypes.sizeof(mbi)):
                    break
                base = mbi.BaseAddress or 0
                size = mbi.RegionSize
                if size == 0:
                    break
                if (
                    mbi.State == 0x1000
                    and (mbi.Protect & 0xFF) in {0x04, 0x08, 0x40}
                    and not (mbi.Protect & 0x100)
                    and size <= 64 * 1024 * 1024
                ):
                    data = _read_mem(h, base, size)
                    if data:
                        # Path A: WeChat 4.0 ASCII x'<64hex><32hex>'
                        for m in pat_xhex.finditer(data):
                            sh = m.group(2).decode("ascii").lower()
                            if sh in salt_hex_map:
                                rel = salt_hex_map[sh]
                                if rel not in plain_keys:
                                    ek = bytes.fromhex(m.group(1).decode("ascii"))
                                    if verify_sqlcipher4_key(ek, pages[rel]):
                                        plain_keys[rel] = ek.hex()
                        # Path B: WeChat 4.1+/4.2 masked codec_ctx -> cipher_ctx -> keyspec
                        start = 0
                        while True:
                            idx = data.find(sig, start)
                            if idx == -1:
                                break
                            ctx_addr = base + idx
                            codec_tail = _read_mem(h, ctx_addr + 68, 48)
                            if codec_tail:
                                salt_ptr = struct.unpack_from("<Q", codec_tail, 0)[0]
                                read_ctx_ptr = struct.unpack_from("<Q", codec_tail, 32)[0]
                                sb = _read_mem(h, salt_ptr, 16)
                                if sb and sb in salts and salts[sb] not in collected:
                                    rel = salts[sb]
                                    cctx = _read_mem(h, read_ctx_ptr, 64)
                                    if cctx:
                                        p_kspec = struct.unpack_from("<Q", cctx, 32)[0]
                                        ks = _read_mem(h, p_kspec, 99)
                                        if ks:
                                            collected[rel] = (sb, ks)
                            start = idx + 4
                addr = base + size
        finally:
            k32.CloseHandle(h)
        if collected or plain_keys:
            break

    keys = dict(plain_keys)
    if collected:
        first_rel = next(iter(collected))
        sb0, ks0 = collected[first_rel]
        # Try direct ASCII keyspec first, then 32-byte repeating XOR mask recovery
        if ks0.startswith(b"x'") and ks0.endswith(b"'"):
            mask32 = bytes(32)
        else:
            m_66_98 = bytes(a ^ b for a, b in zip(ks0[66:98], sb0.hex().encode("ascii")))
            mask_arr = bytearray(32)
            for i in range(66, 98):
                mask_arr[i % 32] = m_66_98[i - 66]
            mask32 = bytes(mask_arr)

        for rel, (_, ksb) in collected.items():
            if rel in keys:
                continue
            unmasked = bytes(ksb[i] ^ mask32[i % 32] for i in range(99))
            if unmasked.startswith(b"x'") and unmasked.endswith(b"'"):
                try:
                    ek = bytes.fromhex(unmasked[2:66].decode("ascii"))
                except ValueError:
                    continue
                if verify_sqlcipher4_key(ek, pages[rel]):
                    keys[rel] = ek.hex()

    return keys


def load_or_extract_keys(db_storage: Path, secret_path: Path, required_rels: list[str]) -> dict[str, str]:
    """Use DPAPI-cached keys when valid; rescan Weixin.exe only if missing/stale."""
    keys: dict[str, str] = {}
    if secret_path.exists():
        try:
            keys = json.loads(read_secret_file(secret_path).decode("utf-8"))
        except Exception:
            keys = {}

    # Validate cached keys against page 1 of required DBs
    all_valid = True
    for rel in required_rels:
        p = db_storage / rel
        if not p.exists():
            continue
        if rel not in keys:
            all_valid = False
            break
        try:
            page1 = _read_file_shared(p, PAGE_SIZE)
            if not verify_sqlcipher4_key(bytes.fromhex(keys[rel]), page1):
                all_valid = False
                break
        except Exception:
            all_valid = False
            break

    if not all_valid:
        fresh = extract_keys_from_running_weixin(db_storage)
        keys.update(fresh)
        write_secret_file(secret_path, json.dumps(keys).encode("utf-8"), description="memlog-wechat4")
    return keys


def _decrypt_page(page_no: int, page: bytes, enc_key: bytes, mac_key: bytes) -> bytes:
    from Crypto.Cipher import AES

    # SQLite 1 GiB lock-byte page (0x40000000) stays all-zero in SQLCipher 4
    if page_no == 262145 and page == b"\x00" * PAGE_SIZE:
        return page
    offset = 16 if page_no == 1 else 0
    hdata = page[offset : PAGE_SIZE - HMAC_SIZE] + struct.pack("<I", page_no)
    expected = page[PAGE_SIZE - HMAC_SIZE : PAGE_SIZE]
    if not hmac.compare_digest(hmac.new(mac_key, hdata, hashlib.sha512).digest(), expected):
        raise ValueError(f"HMAC mismatch on page {page_no}")
    iv = page[PAGE_SIZE - RESERVE_SIZE : PAGE_SIZE - HMAC_SIZE]
    pt = AES.new(enc_key, AES.MODE_CBC, iv).decrypt(page[offset : PAGE_SIZE - RESERVE_SIZE])
    if page_no == 1:
        return b"SQLite format 3\x00" + pt + (b"\x00" * RESERVE_SIZE)
    return pt + (b"\x00" * RESERVE_SIZE)


def decrypt_sqlcipher4_db(src: Path, dst: Path, enc_key: bytes) -> tuple[int, int]:
    """Decrypt a WeChat 4.x SQLCipher 4 DB + committed WAL frames to a standard SQLite file."""
    raw = _read_file_shared(src)
    n_pages = len(raw) // PAGE_SIZE
    salt = raw[:16]
    mac_salt = bytes(b ^ 0x3A for b in salt)
    mac_key = hashlib.pbkdf2_hmac("sha512", enc_key, mac_salt, 2, dklen=32)

    out_pages = bytearray(n_pages * PAGE_SIZE)
    for pno in range(1, n_pages + 1):
        p = raw[(pno - 1) * PAGE_SIZE : pno * PAGE_SIZE]
        out_pages[(pno - 1) * PAGE_SIZE : pno * PAGE_SIZE] = _decrypt_page(pno, p, enc_key, mac_key)

    wal_applied = 0
    wal_path = Path(str(src) + "-wal")
    if wal_path.exists() and wal_path.stat().st_size > 32:
        try:
            wal = _read_file_shared(wal_path)
            if len(wal) >= 32:
                magic = struct.unpack_from(">I", wal, 0)[0]
                if magic in (0x377F0682, 0x377F0683):
                    wal_salt1, wal_salt2 = struct.unpack_from(">II", wal, 16)
                    frame_sz = 24 + PAGE_SIZE
                    n_frames = (len(wal) - 32) // frame_sz
                    pending = []
                    committed = []
                    for i in range(n_frames):
                        off = 32 + i * frame_sz
                        pgno, db_size, fs1, fs2 = struct.unpack_from(">IIII", wal, off)
                        if fs1 != wal_salt1 or fs2 != wal_salt2:
                            break
                        pending.append((pgno, wal[off + 24 : off + frame_sz]))
                        if db_size > 0:
                            committed.extend(pending)
                            pending = []
                    for pgno, fpage in committed:
                        if pgno < 1:
                            continue
                        try:
                            dec = _decrypt_page(pgno, fpage, enc_key, mac_key)
                        except ValueError:
                            continue
                        needed = pgno * PAGE_SIZE
                        if needed > len(out_pages):
                            out_pages.extend(b"\x00" * (needed - len(out_pages)))
                        out_pages[(pgno - 1) * PAGE_SIZE : pgno * PAGE_SIZE] = dec
                        wal_applied += 1
        except Exception:
            pass

    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_bytes(out_pages)
    return n_pages, wal_applied


def parse_wechat_message(
    local_type: int,
    raw_text: str,
    is_group: bool,
) -> tuple[str, str, str | None, float | None, float | None, str | None, str | None]:
    """Parse raw WeChat message content into normalized memlog fields.

    Returns (event_type, clean_text, location_name, lat, lon, meta_json, prefix_sender).
    """
    prefix_sender = None
    body = raw_text or ""
    if is_group and body:
        m = RE_GROUP_PREFIX.match(body)
        if m and not body.startswith("<?xml") and not body.startswith("<msg"):
            prefix_sender = m.group(1)
            body = body[m.end() :]

    base_type = local_type & 0xFFFFFFFF
    sub_type = local_type >> 32

    if base_type == 1:
        return ("text", body.strip(), None, None, None, None, prefix_sender)

    if base_type == 48:
        m = RE_LOC_TAG.search(body)
        if m:
            attrs = dict(RE_LOC_ATTR.findall(m.group(1)))
            poiname = html.unescape(attrs.get("poiname", "")).strip()
            label = html.unescape(attrs.get("label", "")).strip()
            cat = html.unescape(attrs.get("poiCategoryTips", "")).strip()
            try:
                lat = float(attrs["x"]) if attrs.get("x") else None
                lon = float(attrs["y"]) if attrs.get("y") else None
            except ValueError:
                lat, lon = None, None
            loc_str = " — ".join(x for x in (poiname, label) if x)
            txt = f"[Location] {loc_str}" + (f" ({cat})" if cat else "")
            meta = json.dumps({"poiname": poiname, "label": label, "category": cat}, ensure_ascii=False)
            return ("location", txt, loc_str or None, lat, lon, meta, prefix_sender)
        return ("location", "[Location]", None, None, None, None, prefix_sender)

    if base_type == 49:
        title_m = RE_TITLE.search(body)
        title = html.unescape(title_m.group(1)).strip() if title_m else ""
        if sub_type == 57:
            return ("quote", title, None, None, None, None, prefix_sender)
        if sub_type == 2000:
            fee_m = RE_FEES.search(body)
            memo_m = RE_PAYMEMO.search(body)
            fee = html.unescape(fee_m.group(1)).strip() if fee_m else ""
            memo = html.unescape(memo_m.group(1)).strip() if memo_m else ""
            return ("transfer", f"[Transfer {fee}] {memo}".strip(), None, None, None, None, prefix_sender)
        if sub_type == 2001:
            return ("transfer", f"[Red Packet] {title}".strip(), None, None, None, None, prefix_sender)
        if sub_type == 6:
            return ("file", f"[File] {title}".strip(), None, None, None, None, prefix_sender)
        des_m = RE_DES.search(body)
        des = html.unescape(des_m.group(1)).strip()[:240] if des_m else ""
        url_m = RE_URL.search(body)
        url = html.unescape(url_m.group(1)).strip() if url_m else ""
        txt = " — ".join(x for x in (title, des) if x)
        meta = json.dumps({"url": url, "sub_type": sub_type}, ensure_ascii=False) if url else None
        return ("link", txt or f"[AppMsg:{sub_type}]", None, None, None, meta, prefix_sender)

    if base_type == 3:
        return ("image", "[Image]", None, None, None, None, prefix_sender)
    if base_type == 34:
        return ("voice", "[Voice]", None, None, None, None, prefix_sender)
    if base_type == 43:
        return ("video", "[Video]", None, None, None, None, prefix_sender)
    if base_type == 47:
        return ("sticker", "[Sticker]", None, None, None, None, prefix_sender)
    if base_type == 50:
        return ("call", "[Voice/Video Call]", None, None, None, None, prefix_sender)
    if base_type == 10000:
        clean = RE_XML_TAGS.sub("", html.unescape(body)).strip()
        return ("system", clean[:300], None, None, None, None, prefix_sender)
    return (f"other_{base_type}", "", None, None, None, None, prefix_sender)


def _load_contacts(contact_db: Path, self_wxid: str, self_name: str) -> dict[str, str]:
    contacts: dict[str, str] = {}
    conn = sqlite3.connect(f"file:{contact_db}?mode=ro", uri=True)
    for u, remark, nick, alias in conn.execute("SELECT username, remark, nick_name, alias FROM contact").fetchall():
        if not u:
            continue
        disp = (remark or "").strip() or (nick or "").strip() or (alias or "").strip() or u
        contacts[u] = disp
    try:
        for u, remark, nick in conn.execute("SELECT username, remark, nick_name FROM stranger").fetchall():
            if u and u not in contacts:
                contacts[u] = (remark or "").strip() or (nick or "").strip() or u
    except Exception:
        pass
    conn.close()
    contacts[self_wxid] = self_name
    return contacts


def sync_wechat4(
    vault_dir: Path,
    wx_dir: Path | None = None,
    self_name: str = "Me",
    tz_offset_hours: int = 8,
    full_rebuild: bool = False,
) -> dict[str, Any]:
    """Decrypt changed WeChat 4.x DBs and incrementally sync messages into <vault>/life.sqlite."""
    import zstandard

    t0 = time.time()
    db_storage, self_wxid = discover_wechat4_dir(wx_dir)
    msg_dir = db_storage / "message"
    shards = sorted(p.name for p in msg_dir.glob("message_*.db") if re.fullmatch(r"message_\d+\.db", p.name))
    required_rels = ["contact/contact.db"] + [f"message/{s}" for s in shards]

    secrets_path = vault_dir / "secrets" / "wechat-keys.sec"
    raw_dir = vault_dir / "raw" / "wechat"
    db_path = vault_dir / "life.sqlite"

    keys = load_or_extract_keys(db_storage, secrets_path, required_rels)

    # Decrypt only DBs whose source file or WAL is newer than decrypted copy (or full_rebuild)
    decrypted_shards: list[str] = []
    for rel in required_rels:
        if rel not in keys:
            continue
        src = db_storage / rel
        dst = raw_dir / rel
        wal = Path(str(src) + "-wal")
        src_mtime = max(src.stat().st_mtime, wal.stat().st_mtime if wal.exists() else 0.0)
        if full_rebuild or not dst.exists() or src_mtime > dst.stat().st_mtime:
            decrypt_sqlcipher4_db(src, dst, bytes.fromhex(keys[rel]))
            decrypted_shards.append(rel)

    contacts = _load_contacts(raw_dir / "contact" / "contact.db", self_wxid, self_name)
    dctx = zstandard.ZstdDecompressor()
    local_tz = timezone(timedelta(hours=tz_offset_hours))

    out = open_db(db_path, readonly=False)
    if full_rebuild:
        out.execute("DELETE FROM sync_state WHERE source = 'wechat'")
        out.commit()

    # Load existing per-(shard, table) cursors
    cursors = {
        r[0]: int(r[1])
        for r in out.execute("SELECT scope, cursor FROM sync_state WHERE source = 'wechat'").fetchall()
    }

    batch = []
    new_events = 0
    now_iso = datetime.now(local_tz).isoformat()

    def flush():
        nonlocal new_events
        if not batch:
            return
        cur = out.executemany(
            """
            INSERT OR IGNORE INTO events
            (source, source_id, ts, date_local, time_local, thread_id, thread_name, is_group,
             sender_id, sender_name, is_self, event_type, text, location_name, lat, lon, meta_json)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            batch,
        )
        new_events += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        batch.clear()

    for shard_name in shards:
        shard_idx = re.search(r"(\d+)", shard_name).group(1)
        rel = f"message/{shard_name}"
        dec_path = raw_dir / rel
        if not dec_path.exists():
            continue
        # Skip untouched shards during incremental sync
        if not full_rebuild and rel not in decrypted_shards and any(k.startswith(f"s{shard_idx}:") for k in cursors):
            continue

        src_conn = sqlite3.connect(f"file:{dec_path}?mode=ro", uri=True)
        n2i = {r[0]: r[1] for r in src_conn.execute("SELECT rowid, user_name FROM Name2Id").fetchall()}
        md5_to_user = {f"Msg_{hashlib.md5(u.encode('utf-8')).hexdigest()}": u for u in n2i.values() if u}
        msg_tables = [
            r[0] for r in src_conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'Msg_%'").fetchall()
        ]

        cursor_updates = []
        for tbl in msg_tables:
            scope_key = f"s{shard_idx}:{tbl}"
            last_lid = 0 if full_rebuild else cursors.get(scope_key, 0)
            thread_id = md5_to_user.get(tbl, tbl)
            is_group = 1 if thread_id.endswith("@chatroom") else 0
            thread_name = contacts.get(thread_id, thread_id)

            max_lid = last_lid
            cur = src_conn.execute(
                f"SELECT local_id, local_type, real_sender_id, create_time, message_content, WCDB_CT_message_content "
                f"FROM {tbl} WHERE local_id > ? AND create_time > 1000000000 ORDER BY local_id ASC",
                (last_lid,),
            )
            for local_id, local_type, real_sender_id, create_time, content, ct in cur:
                if local_id > max_lid:
                    max_lid = local_id
                if content is None:
                    raw_text = ""
                elif ct == 4 and isinstance(content, (bytes, bytearray)):
                    try:
                        raw_text = dctx.decompress(content).decode("utf-8", errors="replace")
                    except Exception:
                        raw_text = ""
                elif isinstance(content, (bytes, bytearray)):
                    raw_text = content.decode("utf-8", errors="replace")
                else:
                    raw_text = str(content)

                etype, clean_text, loc_name, lat, lon, meta_json, pref_sender = parse_wechat_message(
                    local_type, raw_text, bool(is_group)
                )
                sender_id = n2i.get(real_sender_id) or pref_sender or (thread_id if not is_group else "")
                is_self = 1 if sender_id == self_wxid else 0
                sender_name = self_name if is_self else contacts.get(sender_id, sender_id)

                dt = datetime.fromtimestamp(create_time, tz=local_tz)
                sid = f"s{shard_idx}:{tbl}:{local_id}"
                batch.append(
                    (
                        "wechat",
                        sid,
                        int(create_time),
                        dt.strftime("%Y-%m-%d"),
                        dt.strftime("%H:%M:%S"),
                        thread_id,
                        thread_name,
                        is_group,
                        sender_id,
                        sender_name,
                        is_self,
                        etype,
                        clean_text,
                        loc_name,
                        lat,
                        lon,
                        meta_json,
                    )
                )
                if len(batch) >= 10000:
                    flush()
            if max_lid > last_lid:
                cursor_updates.append(("wechat", scope_key, str(max_lid), now_iso))

        flush()
        if cursor_updates:
            out.executemany(
                "INSERT OR REPLACE INTO sync_state(source, scope, cursor, updated_at) VALUES (?,?,?,?)",
                cursor_updates,
            )
        src_conn.close()
        out.commit()

    fts_added = sync_fts_incremental(out, rebuild=full_rebuild)
    if full_rebuild or new_events > 0:
        rebuild_threads_table(out)
    set_meta(out, "last_sync_at", now_iso)
    total_events = out.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    out.commit()
    out.close()

    return {
        "source": "wechat4",
        "db_storage": str(db_storage),
        "decrypted_dbs": decrypted_shards,
        "new_events": new_events,
        "fts_indexed": fts_added,
        "total_events": total_events,
        "elapsed_sec": round(time.time() - t0, 2),
    }
