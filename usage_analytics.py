"""Dashboard usage analytics (explicit request): which tab / which button each user uses most.

Browser -> POST /api/usage/events every 60 s with what happened since the last post:
  views   {page: active seconds}   (only while the window is in front and the user moved in the last 5 min)
  opens   {page: times opened}
  hours   {"0".."23": active seconds}
  actions [{t: epoch ms, page, feature}]   button label with digits replaced by '#' (never typed text)
  filters [{page, feature, value}]
  mobile  true/false (screen width)

Server keeps today's totals in memory and writes them every 5 min (scheduler) to the realtime spreadsheet:
  Usage_Daily    date | email | name | kind | page | feature | count | seconds   (one row per key per day)
                 kind: view, action, filter, hours (feature = hour), device (page = mobile/desktop)
  Usage_Actions  ts | email | name | page | feature   (button clicks with time, for "recent activity"; last 30 days)
Today's rows sit at the end of Usage_Daily and are rewritten in place; after midnight a new block starts.
Rows older than 90 days (Daily) / 30 days (Actions) are removed by the 02:00 job.
Only ADMIN_EMAILS may read the report.
"""

import logging
import re
import threading
import time
from collections import defaultdict
from datetime import datetime, timedelta

from realtime_monitor import REALTIME_SHEET_ID
from pending_ticket import bangkok_now

log = logging.getLogger(__name__)

ADMIN_EMAILS = {"saridphong_n@bbtec.co.th"}
DAILY_TAB, ACT_TAB = "Usage_Daily", "Usage_Actions"
DAILY_HEAD = ["date", "email", "name", "kind", "page", "feature", "count", "seconds"]
ACT_HEAD = ["ts", "email", "name", "page", "feature"]
KEEP_DAILY_DAYS, KEEP_ACT_DAYS = 90, 30

_lock = threading.Lock()
_st = {"day": "", "agg": {}, "names": {}, "start_row": None, "n_rows": 0, "loaded": False, "actions": [], "dirty": False}
_rep = {"data": None, "ts": 0.0, "key": None}


def is_admin(email):
    return str(email or "").strip().lower() in ADMIN_EMAILS


def _clean(s, n=60, mask_digits=False):
    s = re.sub(r"\s+", " ", str(s or "")).strip()
    if mask_digits:                     # button labels: "Flag Priority ▸ +5" and "+7" count as the same button
        s = re.sub(r"\d+", "#", s)
    return s[:n]


def _ws(gs_client, title, head):
    sh = gs_client.open_by_key(REALTIME_SHEET_ID)
    try:
        return sh.worksheet(title)
    except Exception:
        ws = sh.add_worksheet(title=title, rows=1000, cols=len(head))
        ws.update(range_name="A1", values=[head], value_input_option="RAW")
        return ws


def _today():
    return bangkok_now().strftime("%Y-%m-%d")


def _ensure_loaded(gs_client):
    """Loads today's rows (written before a restart) into memory once."""
    if _st["loaded"] and _st["day"] == _today():
        return
    day = _today()
    agg, start, n = {}, None, 0
    try:
        vals = _ws(gs_client, DAILY_TAB, DAILY_HEAD).get_all_values()
        for i, r in enumerate(vals[1:], start=2):
            if len(r) >= 8 and r[0] == day:
                if start is None:
                    start = i
                n += 1
                k = (r[1], r[3], r[4], r[5])
                c, sec = agg.get(k, (0, 0))
                agg[k] = (c + int(float(r[6] or 0)), sec + int(float(r[7] or 0)))
                _st["names"][r[1]] = r[2]
        if start is None:
            start = len(vals) + 1
    except Exception:
        log.exception("usage: could not load today's rows")
        start = None
    if _st["day"] == day:                    # keep what browsers posted before this first load
        for k, (c, sec) in _st["agg"].items():
            oc, os_ = agg.get(k, (0, 0))
            agg[k] = (oc + c, os_ + sec)
    _st.update(day=day, agg=agg, start_row=start, n_rows=n, loaded=True)


def record(email, name, payload):
    """Adds one browser post to today's totals (memory only; flush() writes)."""
    email = str(email or "").strip().lower()
    if not email or not isinstance(payload, dict):
        return
    with _lock:
        if _st["day"] != _today():           # midnight: the old day's block was flushed by the job before
            _st.update(day=_today(), agg={}, start_row=None, n_rows=0, loaded=False)
        agg = _st["agg"]
        _st["names"][email] = name or email

        def add(kind, page, feature, c=0, s=0):
            k = (email, kind, _clean(page, 40), str(feature) if kind == "hours" else _clean(feature, 80, kind == "action"))
            oc, os_ = agg.get(k, (0, 0))
            agg[k] = (oc + int(c), os_ + int(s))

        views = payload.get("views") or {}
        tot = 0
        for p, sec in list(views.items())[:40]:
            sec = max(0, min(int(sec or 0), 900))
            if sec:
                add("view", p, "", 0, sec)
                tot += sec
        for p, c in list((payload.get("opens") or {}).items())[:40]:
            add("view", p, "", max(0, min(int(c or 0), 200)), 0)
        for h, sec in list((payload.get("hours") or {}).items())[:24]:
            if str(h).isdigit() and 0 <= int(h) <= 23 and int(sec or 0) > 0:
                add("hours", "", int(h), 0, min(int(sec), 900))
        if tot:
            add("device", "mobile" if payload.get("mobile") else "desktop", "", 0, tot)
        now = bangkok_now()
        for a in (payload.get("actions") or [])[:200]:
            f = _clean(a.get("feature"), 80, True)
            if not f:
                continue
            add("action", a.get("page"), f, 1, 0)
            try:
                ts = datetime.fromtimestamp(int(a.get("t")) / 1000, tz=now.tzinfo).strftime("%Y-%m-%d %H:%M:%S")
            except Exception:
                ts = now.strftime("%Y-%m-%d %H:%M:%S")
            _st["actions"].append([ts, email, name or email, _clean(a.get("page"), 40), f])
        for x in (payload.get("filters") or [])[:50]:
            add("filter", x.get("page"), (_clean(x.get("feature"), 40) + " = " + str(x.get("value") or "")[:40]), 1, 0)
        _st["dirty"] = True


_flush_lock = threading.Lock()


def flush(gs_client):
    """Writes today's totals over today's block of Usage_Daily, and appends new button clicks. Scheduler: every 5 min."""
    with _flush_lock:
        return _flush(gs_client)


def _flush(gs_client):
    with _lock:
        _ensure_loaded(gs_client)
        if not _st["dirty"]:
            return {"written": 0}
        rows = [[_st["day"], e, _st["names"].get(e, e), k, p, f, c, s] for (e, k, p, f), (c, s) in sorted(_st["agg"].items())]
        acts, _st["actions"] = _st["actions"], []
        start, old_n = _st["start_row"], _st["n_rows"]
        _st["dirty"] = False
    try:
        ws = _ws(gs_client, DAILY_TAB, DAILY_HEAD)
        if start is None:
            start = len(ws.col_values(1)) + 1
        need = start + max(len(rows), old_n) + 5
        if ws.row_count < need:
            ws.add_rows(need - ws.row_count + 200)
        if rows:
            ws.update(range_name="A%d" % start, values=rows, value_input_option="RAW")
        if old_n > len(rows):
            ws.batch_clear(["A%d:H%d" % (start + len(rows), start + old_n - 1)])
        with _lock:
            if not rows or _st["day"] == rows[0][0]:
                _st["start_row"], _st["n_rows"] = start, len(rows)
        if acts:
            _ws(gs_client, ACT_TAB, ACT_HEAD).append_rows(acts, value_input_option="RAW")
        _rep["ts"] = 0.0
        return {"written": len(rows), "actions": len(acts)}
    except Exception:
        log.exception("usage flush failed")
        with _lock:
            _st["dirty"] = True
            _st["actions"] = acts + _st["actions"]
        return {"error": True}


def cleanup(gs_client):
    """02:00 job: drop Daily rows older than 90 days and Action rows older than 30 days."""
    flush(gs_client)
    for tab, head, days in ((DAILY_TAB, DAILY_HEAD, KEEP_DAILY_DAYS), (ACT_TAB, ACT_HEAD, KEEP_ACT_DAYS)):
        try:
            ws = _ws(gs_client, tab, head)
            vals = ws.get_all_values()
            cut = (bangkok_now() - timedelta(days=days)).strftime("%Y-%m-%d")
            old = sum(1 for r in vals[1:] if r and r[0][:10] < cut)
            if old:
                ws.delete_rows(2, 1 + old)          # rows are in time order
                if tab == DAILY_TAB:
                    with _lock:
                        _st["loaded"] = False
        except Exception:
            log.exception("usage cleanup failed for %s", tab)


def report(gs_client, days=7, nav=None):
    """Aggregates for the admin page. nav = [[page name, ...]] all menu pages (for the 'not used' list)."""
    days = max(1, min(int(days or 7), 90))
    flush(gs_client)
    key = (days, _st["day"])
    if _rep["data"] is not None and _rep["key"] == key and time.time() - _rep["ts"] < 120:
        out = dict(_rep["data"])
    else:
        today = bangkok_now()
        since = (today - timedelta(days=days - 1)).strftime("%Y-%m-%d")
        since30 = (today - timedelta(days=29)).strftime("%Y-%m-%d")
        dv = _ws(gs_client, DAILY_TAB, DAILY_HEAD).get_all_values()[1:]
        av = _ws(gs_client, ACT_TAB, ACT_HEAD).get_all_values()[1:]
        names = {}
        page_s, page_o, feat = defaultdict(int), defaultdict(int), defaultdict(int)
        um = defaultdict(lambda: defaultdict(int))
        uh = defaultdict(lambda: [0] * 24)
        uf = defaultdict(lambda: defaultdict(int))
        dev = defaultdict(int)
        used30 = set()
        feat_seen, feat30 = set(), set()
        for r in dv:
            if len(r) < 8:
                continue
            d, e, nm, k, p, f = r[:6]
            c, s = int(float(r[6] or 0)), int(float(r[7] or 0))
            names[e] = nm or e
            if k == "view" and d >= since30 and s:
                used30.add(p)
            if k == "action":
                feat_seen.add(f)
                if d >= since30:
                    feat30.add(f)
            if d < since:
                continue
            if k == "view":
                page_s[p] += s
                page_o[p] += c
                um[e][p] += s
            elif k == "action":
                feat[f] += c
                uf[e][f] += c
            elif k == "filter":
                feat["ตัวกรอง: " + f.split(" = ")[0]] += c
            elif k == "hours" and f.isdigit():
                uh[e][int(f)] += s
            elif k == "device":
                dev[p] += s
        recent = defaultdict(list)
        for r in reversed(av):
            if len(r) >= 5 and r[0][:10] >= since and len(recent[r[1]]) < 15:
                recent[r[1]].append({"t": r[0][5:16], "page": r[3], "feature": r[4]})
        users = sorted(um, key=lambda e: -sum(um[e].values()))
        out = {
            "days": days, "since": since,
            "pages": [{"page": p, "seconds": page_s[p], "opens": page_o[p]} for p in sorted(page_s, key=lambda p: -page_s[p])],
            "features": [{"feature": f, "count": c} for f, c in sorted(feat.items(), key=lambda x: -x[1])[:25]],
            "users": [{"email": e, "name": names.get(e, e), "seconds": sum(um[e].values()), "pages": dict(um[e]),
                       "hours": uh[e], "features": sorted(uf[e].items(), key=lambda x: -x[1])[:8], "recent": recent.get(e, [])}
                      for e in users],
            "device": dict(dev),
            "unused_pages": [p for p in (nav or []) if p not in used30],
            "unused_features": sorted(feat_seen - feat30)[:20],
        }
        _rep.update(data=out, ts=time.time(), key=key)
    out["generated_at"] = bangkok_now().strftime("%Y-%m-%d %H:%M")
    return out
