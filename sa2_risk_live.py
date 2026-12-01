"""SA2 Risk Live - read-only board fed by the INOC_Risk_SA2_Live sheet.

Replaces the old manual SA2 Risk entry (explicit request): nothing is typed
on the web any more. Each row of the sheet is one ticket at risk of becoming
SA2 (a ring that would drop N sites). The OWS (MatelineX) status of each
ticket is mapped by INC number from the new GGS sheet with the same rule as
Focus P0 (mateline_status.build_mateline_status_lookup: today's latest
Departed/Arrived/Completed/Closed, else "Wait Action"; no work order = "nf").

The service account must have Viewer access to SA2_LIVE_SHEET_ID.
"""

import logging
import re
import threading
import time
from datetime import datetime, timedelta, timezone

import mateline_status

log = logging.getLogger(__name__)

SA2_LIVE_SHEET_ID = "14hHdjTxnhUkqGBxsNTPpLUxDzpxsuVWPNVs-w6ZBJaQ"
SA2_LIVE_GID = 1991671219            # preferred over the tab name, so a renamed tab keeps working
SA2_LIVE_TAB = "Risk_SA2_Live"
CACHE_TTL_SECONDS = 60

BKK = timezone(timedelta(hours=7))
_cache = {"data": None, "ts": 0.0}
_lock = threading.Lock()

_DT_RE = re.compile(r"(\d{1,2})/(\d{1,2})/(\d{4})\s+(\d{1,2}):(\d{2})(?::(\d{2}))?")
_RISK_N_RE = re.compile(r"เสี่ยงล้ม\s*(\d+)")
_POS_RE = re.compile(r"\((หัว|กลาง|ท้าย)\s*Ring")
_PAREN_RE = re.compile(r"\((.*)\)")
_OWS_LABEL = {"Wait Action": "wait", "Departed": "dep", "Arrived": "arr", "Completed": "done", "Closed": "done"}


def _parse_dt(s):
    """'1/12/2026 15:43:43' (d/m/yyyy) -> '2026-12-01T15:43:43+07:00', or '' if not a date."""
    m = _DT_RE.search(str(s or ""))
    if not m:
        return ""
    d, mo, y, h, mi, sec = m.groups()
    try:
        dt = datetime(int(y), int(mo), int(d), int(h), int(mi), int(sec or 0), tzinfo=BKK)
    except ValueError:
        return ""
    return dt.isoformat()


def _blank(v):
    v = str(v or "").strip()
    return "" if v in ("-", "None", "none", "N/A") else v


def _read_sheet(gs_client):
    sh = gs_client.open_by_key(SA2_LIVE_SHEET_ID)
    ws = None
    try:
        ws = sh.get_worksheet_by_id(SA2_LIVE_GID)
    except Exception:
        ws = None
    if ws is None:
        ws = sh.worksheet(SA2_LIVE_TAB)
    return ws.get_all_values()


def _team_parts(team):
    """'CH-NR-CRI-NOD-001 (ratchawut_xx_BBT.0857099307_N09)' -> (code, user, tel)."""
    team = _blank(team)
    if not team:
        return "", "", ""
    code = team.split(" (")[0].strip()
    inner = (_PAREN_RE.search(team) or [None, ""])[1] if _PAREN_RE.search(team) else ""
    user = inner.split("_")[0] if inner else ""
    tel_m = re.search(r"BBT[._\s]*(0\d{8,9})", team) or re.search(r"\b(0\d{8,9})\b", team)
    return code, user, tel_m.group(1) if tel_m else ""


def build_rows(values, ows_lookup):
    if not values:
        return [], ""
    header = [h.strip() for h in values[0]]
    col = {h: i for i, h in enumerate(header) if h}

    def g(row, name):
        i = col.get(name)
        return row[i].strip() if i is not None and i < len(row) and row[i] is not None else ""

    out, updated = [], ""
    for row in values[1:]:
        inc = g(row, "INC Number")
        if not inc:
            continue
        upd = _parse_dt(g(row, "Updated_At"))
        if upd > updated:
            updated = upd
        detail = g(row, "Risk SA2 Detail")
        n_m = _RISK_N_RE.search(detail)
        pos_m = _POS_RE.search(detail)
        paren = _PAREN_RE.search(detail)
        head = paren.group(1) if paren else ""
        head = re.sub(r"^(หัว|กลาง|ท้าย)\s*Ring\s*•\s*", "", head).strip()
        ring_site = g(row, "Ring / Site").split("|")
        code, user, tel = _team_parts(g(row, "OWS Team"))
        o = ows_lookup.get(inc.strip().upper())
        if o is None:
            vtt = _blank(g(row, "Vendor Ticket"))
            o = ows_lookup.get(vtt.upper()) if vtt else None
        if o is None:
            ows, ows_at, wo = "nf", "", ""
        else:
            ows = _OWS_LABEL.get(o.get("status_mateline"), "wait")
            ows_at, wo = o.get("mateline_at", ""), o.get("mateline_wo_status", "")
        out.append({
            "inc": inc,
            "vendor_tt": _blank(g(row, "Vendor Ticket")),
            "open_dt": _parse_dt(g(row, "Open Date")),
            "finish_dt": _parse_dt(g(row, "Finish Date")),
            "sla_text": g(row, "SLA Status"),
            "ticket_status": g(row, "Status"),
            "severity": g(row, "Severity"),
            "zone": g(row, "Zone / Owner"),
            "region": (re.match(r"(NOR\d)", g(row, "Zone / Owner")) or [None, ""])[1] if re.match(r"(NOR\d)", g(row, "Zone / Owner")) else "",
            "ring": ring_site[0].strip() if ring_site else "",
            "site": ring_site[1].strip() if len(ring_site) > 1 else "",
            "risk_n": int(n_m.group(1)) if n_m else 0,
            "risk_pos": pos_m.group(1) if pos_m else "",
            "risk_head": head,
            "risk_detail": detail,
            "description": g(row, "Description"),
            "team": _blank(g(row, "OWS Team")),
            "team_code": code, "team_user": user, "team_tel": tel,
            "ows": ows, "ows_at": ows_at, "ows_wo_status": wo,
            "event_end": _parse_dt(g(row, "Event_End_Time")),
        })
    return out, updated


def get_live(gs_client, use_cache=True):
    with _lock:
        if use_cache and _cache["data"] is not None and time.time() - _cache["ts"] < CACHE_TTL_SECONDS:
            return _cache["data"]
        values = _read_sheet(gs_client)
        today = datetime.now(BKK).strftime("%Y-%m-%d")
        lookup = mateline_status.build_mateline_status_lookup(gs_client, today)
        rows, updated = build_rows(values, lookup)
        data = {"rows": rows, "sheet_updated_at": updated, "ows_ok": bool(lookup),
                "fetched_at": datetime.now(BKK).isoformat(timespec="seconds")}
        _cache["data"], _cache["ts"] = data, time.time()
        return data


OWS_TEXT = {"wait": "Wait Action", "dep": "Departed", "arr": "Arrived", "done": "Completed", "nf": "ไม่มี WO ใน OWS"}
EXPORT_HEADERS = ["INC Number", "Vendor Ticket", "Severity", "Zone", "Ring", "Site", "เสี่ยงล้ม (ไซต์)", "ตำแหน่ง",
                  "หัว/ท้าย", "Description", "Open Date", "Finish Date", "SLA Status", "Ticket Status",
                  "OWS Team", "สถานะ OWS", "เวลา OWS", "Event End"]


def build_export_rows(rows):
    out = []
    for r in rows:
        out.append({
            "INC Number": r["inc"], "Vendor Ticket": r["vendor_tt"], "Severity": r["severity"], "Zone": r["zone"],
            "Ring": r["ring"], "Site": r["site"], "เสี่ยงล้ม (ไซต์)": r["risk_n"], "ตำแหน่ง": r["risk_pos"],
            "หัว/ท้าย": r["risk_head"], "Description": r["description"],
            "Open Date": r["open_dt"][:19].replace("T", " "), "Finish Date": r["finish_dt"][:19].replace("T", " "),
            "SLA Status": r["sla_text"], "Ticket Status": r["ticket_status"], "OWS Team": r["team"],
            "สถานะ OWS": OWS_TEXT.get(r["ows"], r["ows"]), "เวลา OWS": r["ows_at"],
            "Event End": r["event_end"][:19].replace("T", " "),
        })
    return out, EXPORT_HEADERS
