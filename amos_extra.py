"""AMOS "lga" (alarm log, 3 days) and "sdi" (site diagnostics) readers for the AMOS diagnosis (MAX, Dec 2026).

The Auto_Alarms sheet holds three AMOS outputs per ticket:
  K  AMOS alt Output  - the alarms active now (alarm time = when each alarm was raised; header says UTC or Local)
  L  AMOS lga Output  - `lga -m 3d -tz +7`, every raise/clear of the last 3 days in Thai time
  M  AMOS sdi Output  - `sdi`, CPRI/SFP/RF/board health measured now

Both readers return small dicts: the page shows them, and they go to Claude instead of the raw text (a few hundred
tokens instead of 10-40 thousand characters). They also check that the text belongs to the ticket's node: an AMOS
session that stayed on another node once filled lga/sdi with a different site, which must never reach the analysis.
"""
import re
from collections import OrderedDict

SITE_TOKEN = re.compile(r"\b([A-Z]{3}[A-Z0-9]\d{3})[A-Z0-9]?_")    # PCT1119P_9NB01 / NAN6925K_68T01_S11 -> PCT1119
PROMPT_RE = re.compile(r"^([A-Z0-9_]{5,})>\s", re.M)
IP_RE = re.compile(r"^\d{6}-\d\d:\d\d:\d\d\+\d{4} (\d+\.\d+\.\d+\.\d+)", re.M)

# ---------------------------------------------------------------------------
# lga
# ---------------------------------------------------------------------------
LGA_EV = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)\s+AL\s+(\S)\s+(.*)$")
SECONDARY = re.compile(r"^(Service (Degraded|Unavailable)|PLMN Service|LTE Anchor Service|ESS Service|Cell CU Service|Cell State Inactive)", re.I)
NEIGHBOUR = re.compile(r"^(External Link Failure|External Link to GNodeB|XnC Link|Inter Node Carrier)", re.I)
RANK = [(r"Power|Voltage|Battery|Rectifier|\bLV\b|External Alarm", 0),
        (r"Link Failure|Link Degraded|SoCC|No Connection|CPRI|Ethernet Link|Node Group", 1),
        (r"HW Fault|FRU|Fault|VSWR|Reflected|RX Diversity|RET|Fan|Temperature|Restart|SW Error|Inconsistent", 2),
        (r"Sync|PTP|GNSS|TimeSync", 3)]


def _rank(p, mo):
    if mo == "[X2]":
        return 9
    if mo == "[cells]":
        return 8
    for rx, n in RANK:
        if re.search(rx, p, re.I):
            return n
    return 5


def lga_events(text):
    out = []
    for ln in str(text or "").splitlines():
        m = LGA_EV.match(ln.strip())
        if not m:
            continue
        rest = m.group(3).strip()
        parts = re.split(r"\s{2,}", rest, maxsplit=1)
        prob = parts[0].strip()
        mo_full = parts[1] if len(parts) > 1 else ""
        mo = re.split(r"\s+\(", mo_full, maxsplit=1)[0].strip()
        if prob.startswith("External Alarm"):
            t = re.search(r"\(([^()]*)", mo_full)
            if t:
                mo += " (" + t.group(1)[:40] + ")"
        out.append((m.group(1), m.group(2) == "*", prob, mo, mo_full))
    return sorted(set(out))


def _sites_in(text):
    return {m.group(1) for m in SITE_TOKEN.finditer(str(text or ""))}


def check_node(text, node, site, alt_text=""):
    """'' when the output belongs to the ticket's node, else the reason it does not (shown as a warning, data dropped)."""
    t = str(text or "")
    if not t.strip():
        return ""
    node = str(node or "").strip().upper()
    prompts = {p for p in PROMPT_RE.findall(t)}
    other = sorted(p for p in prompts if node and p != node)
    if other:
        return "AMOS ต่ออยู่กับ Node อื่น (" + ", ".join(other[:2]) + ")"
    ip = IP_RE.findall(t)
    ip_alt = IP_RE.findall(str(alt_text or ""))
    if ip and ip_alt and ip[0] != ip_alt[0]:
        return "IP ไม่ตรงกับ alt (%s ≠ %s)" % (ip[0], ip_alt[0])
    sites = _sites_in(t)
    want = {s for s in (str(site or "").upper()[:7], node[:7]) if s}
    if sites and want and not (sites & want) and len(sites) == 1:
        # a node can carry cells of a remote site (MHS6217 -> MHS6221), so only a single foreign site with none of ours fails
        return "ชื่อเซลล์เป็นของไซต์ " + next(iter(sites))
    return ""


def lga_summary(text, node="", site="", alt_text="", max_groups=12):
    """{ok, warn, n, groups:[{p, mo, up, down, first, last, active, flap}], first:[...], sig}"""
    warn = check_node(text, node, site, alt_text)
    if warn:
        return {"ok": False, "warn": warn, "n": 0, "groups": [], "first": [], "sig": "mismatch"}
    ev = lga_events(text)
    if not ev:
        return {"ok": bool(str(text or "").strip()), "warn": "", "n": 0, "groups": [], "first": [], "sig": "none"}
    g = OrderedDict()
    for ts, clr, p, mo, _full in ev:
        if SECONDARY.match(p):
            key = (re.sub(r"_[SR]\b", "", p), "[cells]")
        elif NEIGHBOUR.match(p):
            key = ("X2 / XnC ไปไซต์ข้างเคียง", "[X2]")
        else:
            key = (p, mo.split(",")[-1][-60:])
        x = g.setdefault(key, {"up": 0, "down": 0, "first": ts, "last": ts, "active": False})
        if clr:
            x["down"] += 1
        else:
            x["up"] += 1
        x["last"] = ts
        x["active"] = not clr
    groups = []
    for (p, mo), x in sorted(g.items(), key=lambda kv: (_rank(*kv[0]), kv[1]["first"])):
        groups.append({"p": p, "mo": mo, "up": x["up"], "down": x["down"], "first": x["first"][5:16], "last": x["last"][5:16],
                       "active": x["active"], "flap": x["up"] >= 3})
    real = [e for e in ev if not SECONDARY.match(e[2]) and not NEIGHBOUR.match(e[2])]
    first = [("%s %s%s %s" % (ts[5:16], "(clear) " if clr else "", p, mo[-50:])).strip() for ts, clr, p, mo, _ in real[:5]]
    # coarse fingerprint: which kinds of root-cause alarm happened, and roughly how often (1 / 2-4 / 5+);
    # a new raise of the same alarm does not make Claude read the ticket again
    sig = sorted("%s|%s" % (x["p"], "1" if x["up"] <= 1 else "2" if x["up"] <= 4 else "5") for x in groups if x["mo"] not in ("[cells]", "[X2]"))
    return {"ok": True, "warn": "", "n": len(ev), "groups": groups[:max_groups], "more": max(0, len(groups) - max_groups),
            "first": first, "sig": ";".join(sig) or "x2only", "sig2": ";".join(sorted({x.split("|")[0] for x in sig})) or "x2only", "span": "%s → %s" % (ev[0][0][5:16], ev[-1][0][5:16])}


# ---------------------------------------------------------------------------
# sdi
# ---------------------------------------------------------------------------
TOTAL_RE = re.compile(r"Total: (\d+) CPRI links \((\d+) OK, (\d+) OKW, (\d+) NOK, (\d+) NT\)")
ISSUE_RE = re.compile(r"^\s*(\d+)\s+(\S+)\s+(\S+)\s+(OK|OKW|NOK|NT)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(.*)$")


def _first_run(text):
    """sdi was sometimes run twice in one cell: keep the first run."""
    t = str(text or "")
    idx = [m.start() for m in TOTAL_RE.finditer(t)]
    if len(idx) > 1:
        cut = t.rfind("\n", 0, idx[1])
        prompt = t.rfind(">", 0, idx[1])
        t = t[:max(cut, 0)] if cut > 0 else t
        if 0 < prompt < idx[1]:
            t = t[:t.rfind("\n", 0, prompt) if t.rfind("\n", 0, prompt) > 0 else len(t)]
    return t


def _rows_after(text, head_has):
    """Semicolon rows of the table whose header line contains every word in head_has."""
    lines = text.splitlines()
    for i, ln in enumerate(lines):
        if all(h in ln for h in head_has) and ";" in ln:
            head = [h.strip() for h in ln.split(";")]
            out = []
            for ln2 in lines[i + 1:]:
                s = ln2.strip()
                if not s or s.startswith("==="):
                    if out:
                        pass
                    continue
                if s.startswith("---") or (";" not in s):
                    if out:
                        break
                    continue
                cells = [c.strip() for c in s.split(";")]
                out.append(dict(zip(head, cells)))
            return out
    return []


def _num(s):
    try:
        return float(str(s).strip())
    except (TypeError, ValueError):
        return None


def sdi_summary(text, node="", site="", alt_text=""):
    """{ok, warn, total, nok:[...], units:[...], rf_bad:[...], alarms:[...], coli, sig}"""
    warn = check_node(text, node, site, alt_text)
    if warn:
        return {"ok": False, "warn": warn, "sig": "mismatch"}
    t = _first_run(text)
    if not t.strip():
        return {"ok": False, "warn": "", "sig": "none"}
    out = {"ok": True, "warn": "", "coli": "permission to run COLI" in t, "errors": []}
    m = TOTAL_RE.search(t)
    if not m:
        out.update(ok=False, warn="sdi ไม่มีผลตรวจ CPRI (AMOS อาจเชื่อมต่อไม่สำเร็จ)", sig="noresult")
        return out
    out["total"] = {"links": int(m.group(1)), "ok": int(m.group(2)), "okw": int(m.group(3)), "nok": int(m.group(4)), "nt": int(m.group(5))}
    # Issue table: one line per CPRI link
    links = []
    for ln in t.splitlines():
        im = ISSUE_RE.match(ln)
        if im and im.group(4) in ("OK", "OKW", "NOK", "NT") and re.search(r"\(", ln):
            rru = re.search(r"(IRU-[\w-]+|RD-[\w-]+|RRU-?\w+|AuxPiu=[\w-]+|\bRU-?\w+)", im.group(6))
            issue = re.split(r"\)\s+", ln.strip())[-1].strip() if ")" in ln else ""
            mi = re.search(r"[A-Z][a-z].*$", issue)       # drop board / radio names sdi prints before the issue text
            issue = mi.group(0) if mi else issue
            links.append({"id": im.group(1), "ril": im.group(2), "res": im.group(4), "rru": rru.group(1) if rru else im.group(6), "issue": issue[:90]})
    # optics per link (needs COLI permission; NA otherwise) and length/MO from the link table
    optic = {r.get("ID"): r for r in _rows_after(t, ["DlLoss", "UlLoss"])}
    lk = {r.get("ID"): r for r in _rows_after(t, ["LENGTH", "MO1 - MO2"])}
    nok = []
    for l in links:
        o, k = optic.get(l["id"], {}), lk.get(l["id"], {})
        l["len"] = (o.get("LENGTH") or k.get("LENGTH") or "").strip()
        l["rx_du"], l["rx_ru"] = o.get("RXdBm1", ""), o.get("RXdBm2", "")
        l["dl_loss"], l["ul_loss"] = o.get("DlLoss", ""), o.get("UlLoss", "")
        l["ber"] = (k.get("BER") or "").strip()
        if l["res"] == "NOK":
            nok.append(l)
    out["nok"] = nok
    out["links"] = [{k: l.get(k) for k in ("id", "ril", "res", "rru", "issue", "len", "rx_du", "rx_ru", "dl_loss", "ul_loss", "ber")} for l in links[:24]]
    # boards / radios with product number + serial (newer RadioNode table, older CPP table)
    units = []
    for r in _rows_after(t, ["FRU", "BOARD", "PRODUCTNUMBER"]):
        if r.get("PRODUCTNUMBER"):
            units.append({"fru": r.get("FRU", ""), "board": r.get("BOARD", ""), "pn": r.get("PRODUCTNUMBER", ""), "rev": r.get("REV", ""),
                          "sn": r.get("SERIAL", ""), "fault": r.get("FAULT", ""), "oper": r.get("OPER", "")})
    if not units:
        for r in _rows_after(t, ["XPBOARD", "PRODUCTNUMBER"]):
            mo = r.get("MO (LNH)") or r.get("MO") or ""
            fru = re.search(r"(RRU-?\w+)", mo)
            if r.get("PRODUCTNUMBER"):
                units.append({"fru": fru.group(1) if fru else r.get("XPBOARD", ""), "board": r.get("XPBOARD", "").rstrip("*"), "pn": r.get("PRODUCTNUMBER", ""),
                              "rev": r.get("REV", ""), "sn": r.get("SERIAL/NAME", ""), "fault": r.get("FAULT", ""), "oper": r.get("OPER", "")})
    out["units"] = [u for u in units if u["pn"]][:16]
    # RF branches: BP other than 11 means the branch is not fully working; VSWR column when COLI was allowed
    # BP codes vary by radio (0 = branch not used, D = disabled, L = locked), so a code other than 11 counts only on a
    # radio that the active alarms name; a measured VSWR of 1.5 or more counts anywhere
    alt_frus = set(re.findall(r"(?:FieldReplaceableUnit|AuxPlugInUnit)=(RRU-?\w+)", str(alt_text or "")))
    rf_bad = []
    ports = {}
    for r in _rows_after(t, ["VSWR (RL)", "BP"]):
        f, pt = r.get("FRU", "").strip(), r.get("RF", "").strip()
        if f and pt and len(pt) <= 2:
            ports.setdefault(f, [])
            if pt not in ports[f]:
                ports[f].append(pt)
        bp, vs = (r.get("BP") or "").strip(), (r.get("VSWR (RL)") or "").strip()
        v = _num(vs.split(" ")[0]) if vs and vs != "-" else None
        if (bp and "D" in bp and r.get("FRU", "").strip() in alt_frus) or (v is not None and v >= 1.5):
            rf_bad.append({"fru": r.get("FRU", ""), "board": r.get("BOARD", ""), "port": r.get("RF", ""), "bp": bp, "vswr": vs})
    out["rf_bad"] = rf_bad[:8]
    out["ports"] = ports
    # alarms that sdi tied to a link
    al = []
    take = False
    for ln in t.splitlines():
        if ln.startswith("AlmID IDs RiLs Status Alarm"):
            take = True
            continue
        if take:
            if ln.startswith("---") and al:
                break
            if re.match(r"^\d+\s", ln.strip()):
                al.append(re.sub(r"\s+", " ", ln.strip())[:200])
    out["alarms"] = al[:6]
    # RET motors (RCU) and which radio's AISG port drives them: AntennaUnitGroup=2,AntennaNearUnit=1 ; ST ; TYPE ; PRODUCTNR ; REV ; UNIQUEID ; RfPort
    rets = []
    for r in _rows_after(t, ["AntennaNearUnit", "UNIQUEID"]):
        m = re.search(r"AntennaUnitGroup=(\d+),AntennaNearUnit=(\d+)", r.get("AntennaNearUnit", ""))
        fp = re.search(r"FieldReplaceableUnit=([\w-]+)(?:,RfPort=(\w+))?", r.get("RfPort", ""))
        if m:
            rets.append({"aug": m.group(1), "anu": m.group(2), "st": (r.get("ST") or "").strip(), "type": r.get("TYPE", ""),
                         "pn": r.get("PRODUCTNR", ""), "sn": r.get("UNIQUEID", ""),
                         "fru": fp.group(1) if fp else "", "port": (fp.group(2) or "") if fp else ""})
    if not rets:
        # older RBS (CPP): one ARETU per sector in the unit list, e.g.
        #   ARETU ; 0;  N/A N/A N/A ;ARETU000 ;* ; ;00000000 ; ; ;ExternalAntenna=1-1-2,AuxPlugInUnit=2 (Z??_1)
        seen = set()
        for ln in t.splitlines():
            c = [x.strip() for x in ln.split(";")]
            if len(c) >= 10 and c[0] == "ARETU":
                m = re.search(r"ExternalAntenna=(\d+)-(\d+)-(\d+),AuxPlugInUnit=(\w+)", c[-1])
                if m and m.group(0) not in seen:
                    seen.add(m.group(0))
                    rets.append({"aug": "", "anu": "", "sector": m.group(1), "ant": "%s-%s-%s" % m.groups()[:3], "st": c[1], "type": "ARETU",
                                 "pn": c[3] if c[3] not in ("ARETU000",) else "", "sn": c[5], "fru": "AuxPlugInUnit=" + m.group(4), "port": ""})
    out["rets"] = rets[:24]
    # Indoor: Radio Dots behind each IRU (IRUFRU ; ... ; ID ; RDFRU ; RDTYPE ; ... ; ST ; FAULT ; OPER ; ...)
    dots = []
    for r in _rows_after(t, ["IRUFRU", "RDFRU"]):
        if r.get("RDFRU"):
            dots.append({"iru": r.get("IRUFRU", ""), "iru_type": r.get("IRUTYPE", ""), "port": (r.get("ID") or "").strip(), "rd": r.get("RDFRU", ""),
                         "type": r.get("RDTYPE", ""), "st": (r.get("ST") or "").strip(), "fault": (r.get("FAULT") or "").strip()})
    out["dots"] = dots[:64]
    # links whose cells are locked (sdi "NT ... Locked MO"): their Link Failure alarms are not a fault
    out["locked"] = sorted({l["ril"] for l in links if l["res"] == "NT" and "Locked" in l.get("issue", "")})
    er = re.search(r"Errors:\n(.*?)Please check", t, re.S)
    if er:
        out["errors"] = [x.strip(" -\t") for x in er.group(1).splitlines() if x.strip(" -\t")][:3]
    sig = sorted("%s:%s" % (l["ril"], l["rru"]) for l in nok) + sorted("%s/%s:%s" % (r["fru"], r["port"], r["bp"]) for r in rf_bad)
    if out["locked"]:
        sig.append("lk:" + "".join(out["locked"]))
    if dots:
        sig.append("rd:%d/%d" % (sum(1 for d in dots if d["st"] == "0"), len(dots)))
    out["sig"] = ",".join(sig) or "allok"
    return out


def sdi_for_ai(s):
    """The part of the sdi summary Claude needs (short)."""
    if not s or not s.get("ok"):
        return {"available": False, "note": (s or {}).get("warn") or "ไม่มีข้อมูล sdi"}
    keep = {"available": True, "cpri_total": s.get("total"),
            "nok_links": [{k: l.get(k) for k in ("ril", "rru", "issue", "len", "rx_du", "rx_ru", "dl_loss", "ul_loss")} for l in s.get("nok", [])],
            "rf_branches_not_ok": s.get("rf_bad", []),
            "radios": [{k: u.get(k) for k in ("fru", "board", "pn", "sn", "fault")} for u in s.get("units", []) if re.match(r"RRU|RU|AuxPiu|Radio", u.get("fru", "") + u.get("board", ""), re.I)][:10],
            "alarms_tied_to_links": s.get("alarms", []),
            "locked_links": s.get("locked") or [],
            "radio_dots": ({"total": len(s["dots"]), "not_responding": [d["rd"] for d in s["dots"] if d["st"] == "0"],
                            "locked": sum(1 for d in s["dots"] if d["st"] == "L"),
                            "by_iru": {i: "%d/%d ตอบ" % (sum(1 for d in s["dots"] if d["iru"] == i and d["st"] == "1"),
                                                          sum(1 for d in s["dots"] if d["iru"] == i))
                                       for i in sorted({d["iru"] for d in s["dots"]})}} if s.get("dots") else None)}
    if s.get("coli"):
        keep["note"] = "บัญชี AMOS ไม่มีสิทธิ์ COLI: ค่าแสง SFP และ VSWR สด เป็น NA (ไม่ได้แปลว่าเสีย)"
    if s.get("locked"):
        keep["note_locked"] = "RiLink " + ", ".join(s["locked"]) + " ไปเซลล์ที่ถูก Lock: Link Failure ของ link นี้ไม่ใช่ต้นเหตุ"
    return keep


def lga_for_ai(g):
    if not g or not g.get("ok"):
        return {"available": False, "note": (g or {}).get("warn") or "ไม่มีข้อมูล lga"}
    if not g.get("groups"):
        return {"available": True, "note": "3 วันที่ผ่านมาไม่มี alarm ขึ้นเลย"}
    return {"available": True, "span_th": g.get("span"),
            "groups": ["%s | %s | ขึ้น %d หาย %d | %s→%s | %s%s" % (x["p"], x["mo"], x["up"], x["down"], x["first"], x["last"],
                                                                 "ยังค้าง" if x["active"] else "หายแล้ว", " · FLAP" if x["flap"] else "")
                       for x in g["groups"]],
            "first_events": g.get("first", [])}
