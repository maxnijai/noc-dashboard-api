"""Intrusion / Door alarm tab (explicit request): live GGS Pending tickets of NOR1 + NOR2
whose SUBJECT contains "Intrusion" or "Door" (case-insensitive). CORP owner groups are
excluded like everywhere else. OWS status = the same rule as the P0 pages (today's
Mateline action; not in MatelineX -> 🆕 / ⏳ by CREATIONDATE). No history is read.
"""

import logging
import re
import threading
import time

import pending_ticket as pt

log = logging.getLogger(__name__)

SUBJ_RE = re.compile(r"intrusion|(?<!out)door", re.I)   # "OUTDOOR" (e.g. OLT OUTDOOR) is not a door alarm
CACHE_TTL = 60
_cache = {"data": None, "ts": 0.0}
_lock = threading.Lock()


def _kind(subject):
    return "in" if re.search(r"intrusion", subject or "", re.I) else "dr"


def build(gs_client, use_cache=True):
    with _lock:
        if use_cache and _cache["data"] is not None and time.time() - _cache["ts"] < CACHE_TTL:
            return _cache["data"]
        rows = pt.fetch_live_rows(gs_client)
        now_dt = pt.bangkok_now()
        today = now_dt.strftime("%Y-%m-%d")
        try:
            ml = pt.build_mateline_status_lookup(gs_client, today)
        except Exception:
            log.exception("intrusion: mateline lookup failed")
            ml = {}
        try:
            extras = pt._dd_daily_extras(gs_client, today)
        except Exception:
            extras = {}
        apply_tog = pt._rows_have_owner_group(rows)
        out = []
        for r in rows:
            subj = str(r.get("SUBJECT", "") or "").strip()
            if not SUBJ_RE.search(subj):
                continue
            region = str(r.get("Region", "")).strip()
            if region not in pt.PENDING_TICKET_REGIONS:
                continue
            if not pt._owner_group_ok(r, apply_tog):
                continue
            tid = str(r.get("TICKETID", "")).strip()
            prov = (pt._extract_region_province(r.get("TRUEOWNERGROUP"))[1] if apply_tog else None) \
                or str(r.get("PROVINCE", "") or "").strip() or "(ไม่ระบุ)"
            m = ml.get(tid.upper()) if ml else None
            status = m["status_mateline"] if m else (pt._nf_entry(r, now_dt)["status_mateline"] if ml else "(ไม่พบใน MatelineX)")
            cd = pt._parse_dt(r.get("CREATIONDATE"))
            age_d = round((now_dt.replace(tzinfo=None) - cd.replace(tzinfo=None)).total_seconds() / 86400, 2) if cd else None
            ex = extras.get(tid.upper()) or {}
            out.append({
                "id": tid, "kind": _kind(subj), "sev": str(r.get("SEVERITY", "") or "").strip(),
                "pr": pt._classify_priority(r.get("TARGETFINISH"), now_dt), "rg": region, "prov": prov,
                "dist": str(r.get("DISTRICT", "") or "").strip() or "(ไม่ระบุ)",
                "ci": str(r.get("CINAME", "") or "").strip(), "subj": subj,
                "created": cd.strftime("%Y-%m-%d %H:%M") if cd else str(r.get("CREATIONDATE", "") or ""),
                "age": age_d, "ows": status, "ins": str(r.get("insert_time", "") or "").strip(),
                "team": ex.get("team") or str(r.get("Tech_Team", "") or "").strip(),
                "la": pt._dd_coord(r.get("LATITUDE"), 5, 21), "lo": pt._dd_coord(r.get("LONGITUDE"), 97, 106),
            })
        out.sort(key=lambda t: (t["prov"], t["dist"], -(t["age"] or 0)))
        ins = [str(r.get("insert_time", "") or "").strip() for r in rows]
        ins = [x for x in ins if x]
        data = {"generated_at": now_dt.strftime("%Y-%m-%d %H:%M:%S"), "tickets": out, "mateline_ok": bool(ml),
                "insert_time": max(ins, key=lambda x: pt._parse_dt(x) or pt._parse_dt("1900-01-01 00:00")) if ins else ""}
        _cache["data"], _cache["ts"] = data, time.time()
        return data
