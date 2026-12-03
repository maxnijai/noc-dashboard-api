"""PM NodeB results (explicit request): import the PM_NodeB_R4_RNSA Excel export and
show a site's infrastructure next to tickets of the Mobile SA1-4 / NSA3-4 bookmarks.

Storage (survives Railway restarts, shared by every viewer), in the realtime spreadsheet:
  tab PM_NodeB       one row per cabinet: key | SiteID | Cabinet | Actual PM Date | data | imported_at | imported_by
                     data = JSON {column index: value} of the non-empty cells of that Excel row
  tab PM_NodeB_Meta  A1 = JSON {"h1": [...], "h2": [...]} (Excel rows 1 and 2), A2 = JSON of the last import

Import rule: match on SiteID + Cabinet No.; an existing cabinet is replaced only when the
file's Actual PM Date is newer; cabinets missing from the file are kept.
"""

import io
import json
import logging
import threading
import time

from realtime_monitor import REALTIME_SHEET_ID
from pending_ticket import bangkok_now

log = logging.getLogger(__name__)

TAB = "PM_NodeB"
META_TAB = "PM_NodeB_Meta"
HEAD = ["key", "SiteID", "Cabinet", "Actual PM Date", "data", "imported_at", "imported_by"]
CACHE_TTL = 1800
MIN_COLS = 250            # the export has 272 columns; refuse files that are clearly something else
CHUNK = 400               # rows per write request (keeps each request well under the API size limit)

_cache = {"data": None, "ts": 0.0}
_lock = threading.Lock()


def _ws(gs_client, title, rows, cols):
    sh = gs_client.open_by_key(REALTIME_SHEET_ID)
    try:
        return sh.worksheet(title)
    except Exception:
        return sh.add_worksheet(title=title, rows=rows, cols=cols)


def _norm_date(v):
    """'2026-07-13' / datetime / '13/07/2026' -> 'YYYY-MM-DD' ('' if unknown)."""
    if v is None:
        return ""
    if hasattr(v, "strftime"):
        return v.strftime("%Y-%m-%d")
    s = str(v).strip()
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    p = s.split(" ")[0].split("/")
    if len(p) == 3 and len(p[2]) == 4:
        try:
            return "%04d-%02d-%02d" % (int(p[2]), int(p[1]), int(p[0]))
        except ValueError:
            return ""
    return ""


def _cell(v):
    if v is None:
        return ""
    if hasattr(v, "strftime"):
        return v.strftime("%Y-%m-%d")
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v).strip()


def parse_xlsx(raw):
    """-> (h1, h2, rows) where rows = [{"site","cab","pm","data":{idx:val}}]. Raises ValueError on a wrong file."""
    import openpyxl
    try:
        wb = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
    except Exception as e:
        raise ValueError("เปิดไฟล์ Excel ไม่ได้: %s" % e)
    ws = wb.worksheets[0]
    it = ws.iter_rows(values_only=True)
    try:
        h1 = [_cell(v) for v in next(it)]
        h2 = [_cell(v) for v in next(it)]
    except StopIteration:
        raise ValueError("ไฟล์ว่าง")
    if len(h2) < MIN_COLS or h2[0] != "SiteID" or "Actual PM Date" not in h2[:10] or "Cabinet No." not in h2[:10]:
        raise ValueError("รูปแบบไฟล์ไม่ตรงกับ PM NodeB (แถว 2 ต้องเริ่มด้วย SiteID และมี %d+ คอลัมน์ · ไฟล์นี้มี %d)" % (MIN_COLS, len(h2)))
    i_cab, i_pm = h2.index("Cabinet No."), h2.index("Actual PM Date")
    rows = []
    for r in it:
        if not r or not r[0]:
            continue
        vals = [_cell(v) for v in r]
        site = vals[0].upper()
        cab = vals[i_cab] if i_cab < len(vals) else ""
        rows.append({"site": site, "cab": cab or "1", "pm": _norm_date(r[i_pm] if i_pm < len(r) else ""),
                     "data": {str(i): v for i, v in enumerate(vals) if v != ""}})
    if not rows:
        raise ValueError("ไม่พบข้อมูลตั้งแต่แถว 3")
    return h1, h2, rows


def _load(gs_client, use_cache=True):
    with _lock:
        if use_cache and _cache["data"] is not None and time.time() - _cache["ts"] < CACHE_TTL:
            return _cache["data"]
        data = {"head": None, "meta": None, "cabs": {}}
        try:
            mws = _ws(gs_client, META_TAB, 5, 2)
            mv = mws.col_values(1)
            if mv:
                data["head"] = json.loads(mv[0])
            if len(mv) > 1 and mv[1]:
                data["meta"] = json.loads(mv[1])
            ws = _ws(gs_client, TAB, 10, len(HEAD))
            for row in ws.get_all_values()[1:]:
                if len(row) < 5 or not row[0]:
                    continue
                data["cabs"][row[0]] = {"site": row[1], "cab": row[2], "pm": row[3], "data": row[4],
                                        "at": row[5] if len(row) > 5 else "", "by": row[6] if len(row) > 6 else ""}
        except Exception:
            log.exception("PM NodeB: sheet read failed")
            if _cache["data"] is not None:
                return _cache["data"]
            raise
        _cache["data"], _cache["ts"] = data, time.time()
        return data


def index(gs_client):
    d = _load(gs_client)
    sites = sorted({c["site"] for c in d["cabs"].values()})
    return {"sites": sites, "meta": d["meta"]}


def site_detail(gs_client, site_id):
    d = _load(gs_client)
    sid = str(site_id or "").strip().upper()
    cabs = [c for c in d["cabs"].values() if c["site"] == sid]
    if not cabs or not d["head"]:
        return {"site": sid, "found": False}
    n = len(d["head"]["h2"])
    recs = []
    for c in sorted(cabs, key=lambda c: (c["cab"].zfill(3), c["pm"])):
        vals = [""] * n
        try:
            for k, v in json.loads(c["data"]).items():
                if int(k) < n:
                    vals[int(k)] = v
        except Exception:
            log.warning("PM NodeB: bad data for %s cab %s", sid, c["cab"])
        recs.append(vals)
    return {"site": sid, "found": True, "h1": d["head"]["h1"], "h2": d["head"]["h2"], "recs": recs, "meta": d["meta"]}


def import_file(gs_client, raw, filename, user, dry_run=True):
    h1, h2, rows = parse_xlsx(raw)
    d = _load(gs_client, use_cache=False)
    cabs = dict(d["cabs"])
    new = upd = skip = 0
    pms = []
    now = bangkok_now().strftime("%Y-%m-%d %H:%M:%S")
    seen = {}
    for r in rows:   # the same cabinet twice in one file: keep the newest
        k = r["site"] + "|" + r["cab"]
        if k not in seen or r["pm"] > seen[k]["pm"]:
            seen[k] = r
    for k, r in seen.items():
        if r["pm"]:
            pms.append(r["pm"])
        old = cabs.get(k)
        if old is None:
            new += 1
        elif r["pm"] and r["pm"] > (old["pm"] or ""):
            upd += 1
        else:
            skip += 1
            continue
        cabs[k] = {"site": r["site"], "cab": r["cab"], "pm": r["pm"], "at": now, "by": user,
                   "data": json.dumps(r["data"], ensure_ascii=False, separators=(",", ":"))}
    stats = {"file": filename, "rows": len(rows), "cabinets": len(seen), "new": new, "updated": upd, "skipped": skip,
             "pm_from": min(pms) if pms else "", "pm_to": max(pms) if pms else "",
             "sites_total": len({c["site"] for c in cabs.values()}), "columns": len(h2)}
    if dry_run or not (new or upd):
        return dict(stats, saved=False)
    ws = _ws(gs_client, TAB, len(cabs) + 10, len(HEAD))
    out = [HEAD] + [[k, c["site"], c["cab"], c["pm"], c["data"], c["at"], c["by"]]
                    for k, c in sorted(cabs.items())]
    if ws.row_count < len(out) + 5:
        ws.resize(rows=len(out) + 50, cols=len(HEAD))
    for i in range(0, len(out), CHUNK):
        ws.update(range_name="A%d" % (i + 1), values=out[i:i + CHUNK], value_input_option="RAW")
    if ws.row_count > len(out):
        ws.batch_clear(["A%d:G%d" % (len(out) + 1, ws.row_count)])
    meta = {"imported_at": now, "imported_by": user, "file": filename,
            "pm_from": min([c["pm"] for c in cabs.values() if c["pm"]] or [""]),
            "pm_to": max([c["pm"] for c in cabs.values() if c["pm"]] or [""]),
            "sites": stats["sites_total"], "cabinets": len(cabs)}
    mws = _ws(gs_client, META_TAB, 5, 2)
    mws.update(range_name="A1", values=[[json.dumps({"h1": h1, "h2": h2}, ensure_ascii=False)],
                                        [json.dumps(meta, ensure_ascii=False)]], value_input_option="RAW")
    with _lock:
        _cache["data"] = None
    log.info("PM NodeB import by %s: %s", user, stats)
    return dict(stats, saved=True, meta=meta)
