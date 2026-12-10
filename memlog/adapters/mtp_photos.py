"""Zero-bloat Windows MTP (WPD) photo metadata adapter for memlog.

- Enumerates Android/Samsung phone folders over native Windows Portable Devices
  (WPD) COM in <1 second without copying raw photos or giant videos to disk.
- Drains JPEG streams in RAM (fast ~60-150 ms/photo, avoiding MTP cancel stalls)
  and extracts only the EXIF APP1 segment for timestamp + GPS parsing.
- Supports time-bucket GPS probing (default 2-hour buckets per day, falling back
  to additional photos in the same bucket if the first lacks GPS) plus a local
  JSONL cache so repeat syncs skip already-scanned files in seconds.
- Reverse-geocodes (lat, lon) 100% offline via GeoNames cities5000 and clusters
  same-day/same-city photos into compact timeline events.
"""

from __future__ import annotations

import base64
import json
import os
import re
import subprocess
import tempfile
import time
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any

from memlog.exif_fast import parse_jpeg_exif_header
from memlog.geo import OfflineGeocoder
from memlog.schema import open_db, rebuild_threads_table, set_meta, sync_fts_incremental

RE_SAMSUNG_DT = re.compile(r"(?:^|[_-])(20\d{2})(\d{2})(\d{2})[_-](\d{2})(\d{2})(\d{2})")
RE_EPOCH_MS = re.compile(r"(?:mmexport|FB_IMG_|VID_)(\d{13})")

WPD_CS_SCRIPT = r"""
param(
    [string]$FoldersCsv,
    [string]$CacheIdsFile,
    [int]$BucketHours = 2,
    [int]$ScanAll = 0
)

$cs = @"
using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Runtime.InteropServices.ComTypes;
using System.Text;
using System.Text.RegularExpressions;

public static class MemlogWpdScanner {
    [StructLayout(LayoutKind.Sequential)]
    public struct PROPERTYKEY {
        public Guid fmtid;
        public uint pid;
        public PROPERTYKEY(string g, uint p) { fmtid = new Guid(g); pid = p; }
    }

    static readonly PROPERTYKEY WPD_OBJECT_NAME = new PROPERTYKEY("EF6B490D-5CD8-437A-AFFC-DA8B60EE4A3C", 4);
    static readonly PROPERTYKEY WPD_OBJECT_ORIGINAL_FILE_NAME = new PROPERTYKEY("EF6B490D-5CD8-437A-AFFC-DA8B60EE4A3C", 12);
    static readonly PROPERTYKEY WPD_RESOURCE_DEFAULT = new PROPERTYKEY("E81E79BE-34F0-41BF-B53F-F1A06AE87842", 0);

    [ComImport, Guid("0af10cec-2ecd-4b92-9581-34f6ae0637f3"), ClassInterface(ClassInterfaceType.None)] class PortableDeviceManagerClass {}
    [ComImport, Guid("f7c0039a-4762-488a-b4b3-760ef9a1ba9b"), ClassInterface(ClassInterfaceType.None)] class PortableDeviceFTMClass {}
    [ComImport, Guid("0c15d503-d017-47ce-9016-7b3f978721cc"), ClassInterface(ClassInterfaceType.None)] class PortableDeviceValuesClass {}
    [ComImport, Guid("de2d022d-2480-43be-97f0-d1fa2cf98f4f"), ClassInterface(ClassInterfaceType.None)] class PortableDeviceKeyCollectionClass {}

    [ComImport, Guid("a1567595-4c2f-4574-a6fa-ecef917b9a40"), InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    interface IPortableDeviceManager {
        void GetDevices([In, Out, MarshalAs(UnmanagedType.LPArray, ArraySubType = UnmanagedType.LPWStr)] string[] pPnPDeviceIDs, ref uint pcPnPDeviceIDs);
        void RefreshDeviceList();
        void GetDeviceFriendlyName([MarshalAs(UnmanagedType.LPWStr)] string pszPnPDeviceID, [Out, MarshalAs(UnmanagedType.LPArray)] char[] pDeviceFriendlyName, ref uint pcchDeviceFriendlyName);
    }
    [ComImport, Guid("625e2df8-6392-4cf0-9ad1-3cfa5f17775c"), InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    interface IPortableDevice {
        void Open([MarshalAs(UnmanagedType.LPWStr)] string pszPnPDeviceID, IPortableDeviceValues pClientInfo);
        void SendCommand(uint dwFlags, IPortableDeviceValues pParameters, out IPortableDeviceValues ppResults);
        void Content(out IPortableDeviceContent ppContent);
        void Capabilities(out IntPtr ppCapabilities);
        void Cancel();
        void Close();
    }
    [ComImport, Guid("6a96ed84-7c73-4480-9938-bf5af477d426"), InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    interface IPortableDeviceContent {
        void EnumObjects(uint dwFlags, [MarshalAs(UnmanagedType.LPWStr)] string pszParentObjectID, IPortableDeviceValues pFilter, out IEnumPortableDeviceObjectIDs ppEnum);
        void Properties(out IPortableDeviceProperties ppProperties);
        void Transfer(out IPortableDeviceResources ppResources);
    }
    [ComImport, Guid("10ece955-cf41-4728-bfa0-41eedf1bbf19"), InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    interface IEnumPortableDeviceObjectIDs {
        [PreserveSig] int Next(uint cObjects, [Out, MarshalAs(UnmanagedType.LPArray, ArraySubType = UnmanagedType.LPWStr, SizeParamIndex = 0)] string[] pObjIDs, out uint pcFetched);
        void Skip(uint cObjects); void Reset(); void Clone(out IEnumPortableDeviceObjectIDs ppEnum); void Cancel();
    }
    [ComImport, Guid("7f6d695c-03df-4439-a809-59266beee3a6"), InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    interface IPortableDeviceProperties {
        void GetSupportedProperties([MarshalAs(UnmanagedType.LPWStr)] string pszObjectID, out IntPtr ppKeys);
        void GetPropertyAttributes([MarshalAs(UnmanagedType.LPWStr)] string pszObjectID, ref PROPERTYKEY Key, out IPortableDeviceValues ppAttributes);
        void GetValues([MarshalAs(UnmanagedType.LPWStr)] string pszObjectID, IPortableDeviceKeyCollection pKeys, out IPortableDeviceValues ppValues);
    }
    [ComImport, Guid("dada2357-e0ad-492e-98db-dd61c53ba353"), InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    interface IPortableDeviceKeyCollection {
        void GetCount(out uint pcElems); void GetAt(uint dwIndex, out PROPERTYKEY pKey); void Add(ref PROPERTYKEY Key); void Clear(); void RemoveAt(uint dwIndex);
    }
    [ComImport, Guid("fd8878ac-d841-4d17-891c-e6829cdb6934"), InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    interface IPortableDeviceResources {
        void GetSupportedResources([MarshalAs(UnmanagedType.LPWStr)] string pszObjectID, out IPortableDeviceKeyCollection ppKeys);
        void GetResourceAttributes([MarshalAs(UnmanagedType.LPWStr)] string pszObjectID, ref PROPERTYKEY Key, out IPortableDeviceValues ppResourceAttributes);
        void GetStream([MarshalAs(UnmanagedType.LPWStr)] string pszObjectID, ref PROPERTYKEY Key, uint dwMode, ref uint pdwOptimalBufferSize, out IStream ppStream);
    }
    [ComImport, Guid("6848f6f2-3155-4f86-b6f5-263eeeab3143"), InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    interface IPortableDeviceValues {
        void GetCount(out uint pcelt); void GetAt(uint index, ref PROPERTYKEY pKey, IntPtr pValue);
        void SetValue(ref PROPERTYKEY key, IntPtr pValue); void GetValue(ref PROPERTYKEY key, IntPtr pValue);
        void SetStringValue(ref PROPERTYKEY key, [MarshalAs(UnmanagedType.LPWStr)] string Value);
        void GetStringValue(ref PROPERTYKEY key, [MarshalAs(UnmanagedType.LPWStr)] out string pValue);
        void SetUnsignedIntegerValue(ref PROPERTYKEY key, uint Value); void GetUnsignedIntegerValue(ref PROPERTYKEY key, out uint pValue);
    }

    static string GetName(IPortableDeviceProperties props, string objId, IPortableDeviceKeyCollection keys) {
        IPortableDeviceValues vals;
        props.GetValues(objId, keys, out vals);
        try { string fn; PROPERTYKEY k1 = WPD_OBJECT_ORIGINAL_FILE_NAME; vals.GetStringValue(ref k1, out fn); if (!string.IsNullOrEmpty(fn)) return fn; } catch {}
        try { string n; PROPERTYKEY k2 = WPD_OBJECT_NAME; vals.GetStringValue(ref k2, out n); return n ?? ""; } catch {}
        return "";
    }

    static string FindChild(IPortableDeviceContent content, IPortableDeviceProperties props, IPortableDeviceKeyCollection keys, string parentId, string targetName) {
        IEnumPortableDeviceObjectIDs en;
        content.EnumObjects(0, parentId, null, out en);
        string[] ids = new string[64];
        uint fetched;
        while (en.Next(64, ids, out fetched) >= 0 && fetched > 0) {
            for (int i = 0; i < fetched; i++) {
                string nm = GetName(props, ids[i], keys);
                if (string.Equals(nm, targetName, StringComparison.OrdinalIgnoreCase)) return ids[i];
            }
        }
        return null;
    }

    static byte[] ReadJpegHeadAndDrain(IPortableDeviceResources res, string objId, int maxKeep) {
        uint optBuf = 0;
        IStream stream;
        PROPERTYKEY rk = WPD_RESOURCE_DEFAULT;
        res.GetStream(objId, ref rk, 0, ref optBuf, out stream);
        int chunk = (int)(optBuf > 65536 ? optBuf : 262144);
        byte[] buf = new byte[chunk];
        byte[] head = new byte[maxKeep];
        int kept = 0;
        IntPtr pcb = Marshal.AllocCoTaskMem(4);
        try {
            while (true) {
                stream.Read(buf, chunk, pcb);
                int n = Marshal.ReadInt32(pcb);
                if (n <= 0) break;
                if (kept < maxKeep) {
                    int take = Math.Min(n, maxKeep - kept);
                    Buffer.BlockCopy(buf, 0, head, kept, take);
                    kept += take;
                }
            }
        } finally {
            Marshal.FreeCoTaskMem(pcb);
            Marshal.ReleaseComObject(stream);
        }
        if (kept == maxKeep) return head;
        byte[] trimmed = new byte[kept];
        Buffer.BlockCopy(head, 0, trimmed, 0, kept);
        return trimmed;
    }

    static bool HasGpsTagQuick(byte[] b) {
        // Exact 8-byte TIFF IFD0 entry signature for GPSInfoIFDPointer (tag=0x8825, type=LONG(4), count=1)
        if (b == null || b.Length < 40 || b[0] != 0xFF || b[1] != 0xD8) return false;
        int limit = Math.Min(b.Length - 8, 32768);
        for (int i = 12; i < limit; i++) {
            if (b[i] == 0x25 && b[i+1] == 0x88 && b[i+2] == 0x04 && b[i+3] == 0x00 && b[i+4] == 0x01 && b[i+5] == 0x00 && b[i+6] == 0x00 && b[i+7] == 0x00) return true;
            if (b[i] == 0x88 && b[i+1] == 0x25 && b[i+2] == 0x00 && b[i+3] == 0x04 && b[i+4] == 0x00 && b[i+5] == 0x00 && b[i+6] == 0x00 && b[i+7] == 0x01) return true;
        }
        return false;
    }

    static string Esc(string s) {
        return (s ?? "").Replace("\\", "\\\\").Replace("\"", "\\\"");
    }

    public static void Scan(string foldersCsv, string cacheIdsFile, int bucketHours, int scanAll) {
        var cached = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        if (!string.IsNullOrEmpty(cacheIdsFile) && File.Exists(cacheIdsFile)) {
            foreach (var line in File.ReadAllLines(cacheIdsFile)) {
                var t = line.Trim();
                if (t.Length > 0) cached.Add(t);
            }
        }

        var mgr = (IPortableDeviceManager)new PortableDeviceManagerClass();
        uint cnt = 0; mgr.GetDevices(null, ref cnt);
        if (cnt == 0) { Console.Error.WriteLine("NO_MTP_DEVICE"); return; }
        string[] devs = new string[cnt]; mgr.GetDevices(devs, ref cnt);

        uint nlen = 0; mgr.GetDeviceFriendlyName(devs[0], null, ref nlen);
        char[] nbuf = new char[nlen]; mgr.GetDeviceFriendlyName(devs[0], nbuf, ref nlen);
        string devName = new string(nbuf).TrimEnd('\0');
        Console.WriteLine("{\"type\":\"device\",\"name\":\"" + Esc(devName) + "\"}");

        var dev = (IPortableDevice)new PortableDeviceFTMClass();
        dev.Open(devs[0], (IPortableDeviceValues)new PortableDeviceValuesClass());
        try {
            IPortableDeviceContent content; dev.Content(out content);
            IPortableDeviceProperties props; content.Properties(out props);
            IPortableDeviceResources res; content.Transfer(out res);
            var keys = (IPortableDeviceKeyCollection)new PortableDeviceKeyCollectionClass();
            PROPERTYKEY k1 = WPD_OBJECT_NAME; keys.Add(ref k1);
            PROPERTYKEY k2 = WPD_OBJECT_ORIGINAL_FILE_NAME; keys.Add(ref k2);

            // Pick first storage ("Internal storage" or first child of DEVICE)
            string stId = FindChild(content, props, keys, "DEVICE", "Internal storage");
            if (stId == null) {
                IEnumPortableDeviceObjectIDs sen; content.EnumObjects(0, "DEVICE", null, out sen);
                string[] sids = new string[4]; uint sf;
                if (sen.Next(4, sids, out sf) >= 0 && sf > 0) stId = sids[0];
            }
            if (stId == null) { Console.Error.WriteLine("NO_STORAGE"); return; }

            var dtRe = new Regex(@"(?:^|[_-])(20\d{2})(\d{2})(\d{2})[_-](\d{2})(\d{2})(\d{2})");
            var folders = foldersCsv.Split(new[] { ',' }, StringSplitOptions.RemoveEmptyEntries);

            foreach (var rawFolder in folders) {
                string folderPath = rawFolder.Trim();
                string curId = stId;
                foreach (var seg in folderPath.Split(new[] { '/', '\\' }, StringSplitOptions.RemoveEmptyEntries)) {
                    curId = FindChild(content, props, keys, curId, seg);
                    if (curId == null) break;
                }
                if (curId == null) continue;

                // Enumerate all items in this folder first (fast ~0.6s for 7000 items)
                var items = new List<Tuple<string, string>>();
                IEnumPortableDeviceObjectIDs en; content.EnumObjects(0, curId, null, out en);
                string[] ids = new string[128]; uint fetched;
                while (en.Next(128, ids, out fetched) >= 0 && fetched > 0) {
                    for (int i = 0; i < fetched; i++) {
                        string nm = GetName(props, ids[i], keys);
                        if (!string.IsNullOrEmpty(nm)) items.Add(Tuple.Create(ids[i], nm));
                    }
                }
                items.Sort((a, b) => string.CompareOrdinal(a.Item2, b.Item2));

                // Group items by time bucket so we probe 1-3 JPEGs per bucket for GPS instead of all 6400
                var bucketHasGps = new Dictionary<string, bool>();
                var bucketAttempts = new Dictionary<string, int>();

                foreach (var it in items) {
                    string objId = it.Item1;
                    string nm = it.Item2;
                    string relKey = folderPath + "/" + nm;
                    string lower = nm.ToLowerInvariant();
                    bool isJpg = lower.EndsWith(".jpg") || lower.EndsWith(".jpeg");
                    bool isVid = lower.EndsWith(".mp4") || lower.EndsWith(".mov");
                    if (!isJpg && !isVid) continue;

                    if (cached.Contains(relKey)) {
                        Console.WriteLine("{\"type\":\"cached\",\"rel\":\"" + Esc(relKey) + "\"}");
                        continue;
                    }

                    string bucketKey = null;
                    var m = dtRe.Match(nm);
                    if (m.Success && bucketHours > 0) {
                        int hr = int.Parse(m.Groups[4].Value);
                        int bIdx = hr / bucketHours;
                        bucketKey = folderPath + "|" + m.Groups[1].Value + m.Groups[2].Value + m.Groups[3].Value + "|" + bIdx;
                    }

                    bool shouldProbe = false;
                    if (isJpg) {
                        if (scanAll != 0 || bucketKey == null) {
                            shouldProbe = true;
                        } else {
                            bool gotGps = bucketHasGps.ContainsKey(bucketKey) && bucketHasGps[bucketKey];
                            int att = bucketAttempts.ContainsKey(bucketKey) ? bucketAttempts[bucketKey] : 0;
                            if (!gotGps && att < 2) {
                                shouldProbe = true;
                                bucketAttempts[bucketKey] = att + 1;
                            }
                        }
                    }

                    if (shouldProbe) {
                        try {
                            byte[] head = ReadJpegHeadAndDrain(res, objId, 65536);
                            if (bucketKey != null && HasGpsTagQuick(head)) {
                                bucketHasGps[bucketKey] = true;
                            }
                            string b64 = Convert.ToBase64String(head);
                            Console.WriteLine("{\"type\":\"exif\",\"folder\":\"" + Esc(folderPath) + "\",\"name\":\"" + Esc(nm) + "\",\"rel\":\"" + Esc(relKey) + "\",\"b64\":\"" + b64 + "\"}");
                        } catch {
                            Console.WriteLine("{\"type\":\"stub\",\"folder\":\"" + Esc(folderPath) + "\",\"name\":\"" + Esc(nm) + "\",\"rel\":\"" + Esc(relKey) + "\"}");
                        }
                    } else {
                        Console.WriteLine("{\"type\":\"stub\",\"folder\":\"" + Esc(folderPath) + "\",\"name\":\"" + Esc(nm) + "\",\"rel\":\"" + Esc(relKey) + "\"}");
                    }
                }
            }
        } finally {
            dev.Close();
        }
    }
}
"@

Add-Type -TypeDefinition $cs -Language CSharp
[MemlogWpdScanner]::Scan($FoldersCsv, $CacheIdsFile, $BucketHours, $ScanAll)
"""


def infer_dt_from_filename(name: str, local_tz: timezone) -> datetime | None:
    m = RE_SAMSUNG_DT.search(name)
    if m:
        try:
            return datetime(
                int(m.group(1)), int(m.group(2)), int(m.group(3)),
                int(m.group(4)), int(m.group(5)), int(m.group(6)),
                tzinfo=local_tz,
            )
        except ValueError:
            pass
    m2 = RE_EPOCH_MS.search(name)
    if m2:
        try:
            ms = int(m2.group(1))
            if 1_200_000_000_000 <= ms <= 2_000_000_000_000:
                return datetime.fromtimestamp(ms / 1000.0, tz=local_tz)
        except Exception:
            pass
    return None


def cluster_photo_records(
    records: list[dict[str, Any]],
    geocoder: OfflineGeocoder,
    self_name: str = "Me",
) -> list[tuple]:
    """Cluster per-file photo metadata into clean (date, place) timeline events.

    Returns rows ready for INSERT INTO events.
    """
    # Group by date_local first
    by_date: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for rec in records:
        if rec.get("date_local"):
            by_date[rec["date_local"]].append(rec)

    event_rows: list[tuple] = []
    for date_local in sorted(by_date):
        day_items = sorted(by_date[date_local], key=lambda x: x["ts"])

        # Resolve GPS -> city label for any item with coordinates
        geo_items: dict[str, list[dict[str, Any]]] = defaultdict(list)
        no_gps_items: list[dict[str, Any]] = []

        for item in day_items:
            lat, lon = item.get("lat"), item.get("lon")
            if lat is not None and lon is not None:
                g = geocoder.lookup(lat, lon)
                item["_place"] = g["label"]
                geo_items[g["label"]].append(item)
            else:
                no_gps_items.append(item)

        # Fold same-day no-GPS photos/videos into the nearest GPS anchor on that day
        if geo_items and no_gps_items:
            if len(geo_items) == 1:
                sole_place = next(iter(geo_items))
                geo_items[sole_place].extend(no_gps_items)
                geo_items[sole_place].sort(key=lambda x: x["ts"])
                no_gps_items = []
            else:
                gps_anchors = [
                    (it["ts"], it["_place"])
                    for grp in geo_items.values()
                    for it in grp
                    if it.get("lat") is not None
                ]
                remaining_no_gps: list[dict[str, Any]] = []
                for it in no_gps_items:
                    nearest_dt, nearest_place = min(
                        ((abs(it["ts"] - ats), apl) for ats, apl in gps_anchors),
                        key=lambda x: x[0],
                    )
                    if nearest_dt <= 4 * 3600:
                        geo_items[nearest_place].append(it)
                    else:
                        remaining_no_gps.append(it)
                for grp in geo_items.values():
                    grp.sort(key=lambda x: x["ts"])
                no_gps_items = remaining_no_gps

        for place_label, grp in sorted(geo_items.items(), key=lambda kv: kv[1][0]["ts"]):
            gps_pts = [(x["lat"], x["lon"]) for x in grp if x.get("lat") is not None and x.get("lon") is not None]
            avg_lat = round(sum(p[0] for p in gps_pts) / len(gps_pts), 6) if gps_pts else None
            avg_lon = round(sum(p[1] for p in gps_pts) / len(gps_pts), 6) if gps_pts else None
            first_item = grp[0]
            last_item = grp[-1]
            t_span = (
                f"{first_item['time_local'][:5]}–{last_item['time_local'][:5]}"
                if first_item["time_local"][:5] != last_item["time_local"][:5]
                else first_item["time_local"][:5]
            )
            folders = sorted({x.get("folder", "Camera") for x in grp})
            cameras = sorted({x.get("camera", "") for x in grp if x.get("camera")})
            n = len(grp)
            unit = "photo" if n == 1 else "photos/videos"
            txt = f"[Photos] {n} {unit} in {place_label} ({t_span}; {', '.join(folders)})"
            meta = json.dumps(
                {
                    "count": n,
                    "gps_samples": len(gps_pts),
                    "folders": folders,
                    "cameras": cameras[:3],
                    "first_file": first_item["name"],
                    "last_file": last_item["name"],
                },
                ensure_ascii=False,
            )
            sid = f"cluster:{date_local}:{place_label}"
            event_rows.append(
                (
                    "photo",
                    sid,
                    int(first_item["ts"]),
                    date_local,
                    first_item["time_local"],
                    "photos",
                    "Photos",
                    0,
                    "self",
                    self_name,
                    1,
                    "photo",
                    txt,
                    place_label,
                    avg_lat,
                    avg_lon,
                    meta,
                )
            )

        if no_gps_items:
            first_item = no_gps_items[0]
            last_item = no_gps_items[-1]
            t_span = (
                f"{first_item['time_local'][:5]}–{last_item['time_local'][:5]}"
                if first_item["time_local"][:5] != last_item["time_local"][:5]
                else first_item["time_local"][:5]
            )
            folders = sorted({x.get("folder", "Camera") for x in no_gps_items})
            n = len(no_gps_items)
            unit = "item" if n == 1 else "items"
            txt = f"[Photos] {n} {unit} (no GPS; {t_span}; {', '.join(folders)})"
            meta = json.dumps(
                {
                    "count": n,
                    "gps_samples": 0,
                    "folders": folders,
                    "first_file": first_item["name"],
                    "last_file": last_item["name"],
                },
                ensure_ascii=False,
            )
            sid = f"cluster:{date_local}:no-gps"
            event_rows.append(
                (
                    "photo",
                    sid,
                    int(first_item["ts"]),
                    date_local,
                    first_item["time_local"],
                    "photos",
                    "Photos",
                    0,
                    "self",
                    self_name,
                    1,
                    "photo",
                    txt,
                    None,
                    None,
                    None,
                    meta,
                )
            )

    return event_rows


def sync_mtp_photos(
    vault_dir: Path,
    folders: list[str] | None = None,
    self_name: str = "Me",
    tz_offset_hours: int = 8,
    bucket_hours: int = 2,
    scan_all: bool = False,
) -> dict[str, Any]:
    """Scan connected Android/Samsung phone via Windows WPD MTP and index clustered photo anchors."""
    if os.name != "nt":
        raise RuntimeError("Windows WPD MTP sync is supported on Windows only.")

    t0 = time.time()
    target_folders = folders or ["DCIM/Camera", "DCIM/Trip"]
    local_tz = timezone(timedelta(hours=tz_offset_hours))

    raw_dir = vault_dir / "raw" / "photos"
    raw_dir.mkdir(parents=True, exist_ok=True)
    cache_path = raw_dir / "mtp-cache.jsonl"

    # Load existing cached metadata
    cache_map: dict[str, dict[str, Any]] = {}
    if cache_path.exists():
        for line in cache_path.read_text(encoding="utf-8", errors="replace").splitlines():
            if not line.strip():
                continue
            try:
                obj = json.loads(line)
                if obj.get("rel"):
                    cache_map[obj["rel"]] = obj
            except Exception:
                continue

    # Write temporary PowerShell script and cached-IDs list
    with tempfile.TemporaryDirectory() as td:
        ps_file = Path(td) / "wpd_scan.ps1"
        ids_file = Path(td) / "cached_ids.txt"
        ps_file.write_text(WPD_CS_SCRIPT, encoding="utf-8")
        # Only skip files already probed with EXIF or already recorded
        ids_file.write_text("\n".join(cache_map.keys()), encoding="utf-8")

        proc = subprocess.Popen(
            [
                "powershell",
                "-NoProfile",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(ps_file),
                "-FoldersCsv",
                ",".join(target_folders),
                "-CacheIdsFile",
                str(ids_file),
                "-BucketHours",
                str(bucket_hours),
                "-ScanAll",
                "1" if scan_all else "0",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )

        device_name = ""
        probed_exif = 0
        gps_hits = 0
        stubs = 0
        cached_hits = 0
        new_cache_lines: list[str] = []

        assert proc.stdout is not None
        for line in proc.stdout:
            line = line.strip()
            if not line or not line.startswith("{"):
                continue
            try:
                msg = json.loads(line)
            except Exception:
                continue
            mtype = msg.get("type")
            if mtype == "device":
                device_name = msg.get("name", "")
            elif mtype == "cached":
                cached_hits += 1
            elif mtype == "exif":
                probed_exif += 1
                raw_head = base64.b64decode(msg["b64"])
                ex = parse_jpeg_exif_header(raw_head)
                dt = None
                if ex.get("datetime"):
                    try:
                        dt = datetime.strptime(ex["datetime"][:19], "%Y:%m:%d %H:%M:%S").replace(tzinfo=local_tz)
                    except ValueError:
                        dt = None
                if dt is None:
                    dt = infer_dt_from_filename(msg["name"], local_tz)
                if ex.get("lat") is not None and ex.get("lon") is not None:
                    gps_hits += 1
                rec = {
                    "rel": msg["rel"],
                    "folder": msg["folder"],
                    "name": msg["name"],
                    "ts": int(dt.timestamp()) if dt else None,
                    "date_local": dt.strftime("%Y-%m-%d") if dt else "",
                    "time_local": dt.strftime("%H:%M:%S") if dt else "00:00:00",
                    "lat": ex.get("lat"),
                    "lon": ex.get("lon"),
                    "camera": ex.get("camera", ""),
                    "probed": True,
                }
                cache_map[rec["rel"]] = rec
                new_cache_lines.append(json.dumps(rec, ensure_ascii=False))
            elif mtype == "stub":
                stubs += 1
                dt = infer_dt_from_filename(msg["name"], local_tz)
                rec = {
                    "rel": msg["rel"],
                    "folder": msg["folder"],
                    "name": msg["name"],
                    "ts": int(dt.timestamp()) if dt else None,
                    "date_local": dt.strftime("%Y-%m-%d") if dt else "",
                    "time_local": dt.strftime("%H:%M:%S") if dt else "00:00:00",
                    "lat": None,
                    "lon": None,
                    "camera": "",
                    "probed": False,
                }
                cache_map[rec["rel"]] = rec
                new_cache_lines.append(json.dumps(rec, ensure_ascii=False))

        stderr_txt = proc.stderr.read() if proc.stderr else ""
        rc = proc.wait()
        if rc != 0 and not device_name:
            raise RuntimeError(f"WPD MTP scan failed (rc={rc}): {stderr_txt.strip()}")

    if new_cache_lines:
        with cache_path.open("a", encoding="utf-8") as cf:
            cf.write("\n".join(new_cache_lines) + "\n")

    # Offline reverse-geocode + cluster all cached photo records into life.sqlite
    geocoder = OfflineGeocoder(vault_dir / "geo", auto_download=True)
    all_records = [r for r in cache_map.values() if r.get("ts") and r.get("date_local")]
    cluster_rows = cluster_photo_records(all_records, geocoder, self_name=self_name)

    db_path = vault_dir / "life.sqlite"
    out = open_db(db_path, readonly=False)
    # Replace photo clusters cleanly so re-clustering stays idempotent
    out.execute("DELETE FROM events WHERE source = 'photo'")
    out.executemany(
        """
        INSERT OR REPLACE INTO events
        (source, source_id, ts, date_local, time_local, thread_id, thread_name, is_group,
         sender_id, sender_name, is_self, event_type, text, location_name, lat, lon, meta_json)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        cluster_rows,
    )
    out.commit()
    fts_added = sync_fts_incremental(out, rebuild=True)
    rebuild_threads_table(out)
    set_meta(out, "last_photo_sync_at", datetime.now(local_tz).isoformat())
    out.commit()
    out.close()

    places = sorted({r[13] for r in cluster_rows if r[13]})
    dates = [r[3] for r in cluster_rows]
    return {
        "source": "mtp_photos",
        "device": device_name,
        "folders": target_folders,
        "total_media_indexed": len(all_records),
        "probed_exif": probed_exif,
        "gps_hits": gps_hits,
        "stubs_by_filename": stubs,
        "cached_reused": cached_hits,
        "clustered_events": len(cluster_rows),
        "unique_places": len(places),
        "date_span": {"from": min(dates) if dates else "", "to": max(dates) if dates else ""},
        "sample_places": places[:20],
        "fts_rows": fts_added,
        "elapsed_sec": round(time.time() - t0, 2),
    }
