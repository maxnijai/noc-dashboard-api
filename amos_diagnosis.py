"""AMOS diagnosis (explicit request): reads the "AMOS alt Output" column of the Auto_Alarms tab and says,
per ticket, what the root cause is, where it is, what to do and what to bring.

Two layers:
  1. Rules (always on, free): parse every alarm line, use Ericsson's own correlation codes (P:x->y / S:y->x),
     pick one primary cause by priority, and grade the confidence (high / medium / low).
  2. Claude (optional): when ANTHROPIC_API_KEY is set, a background job sends every ticket whose alarm set is
     new or changed to Claude (AMOS_AI_MODEL, default claude-haiku-5-5). Results are cached in the realtime
     spreadsheet tab AMOS_Diagnosis so a restart does not pay again. Spend per Bangkok day is capped by
     AMOS_AI_DAILY_USD (default 0.10). The rules still check the AI: when they disagree the card is marked
     medium confidence and both views are shown. No key, no credit or an API error -> the rules result is used.

The service account needs Viewer access to AMOS_SHEET_ID.
"""

import hashlib
import json
import logging
import os
import re
import threading
import time
import urllib.error
import urllib.request
from collections import Counter, OrderedDict

from pending_ticket import bangkok_now

log = logging.getLogger(__name__)

AMOS_SHEET_ID = "1hFsxjZT2ejmEDWk6U65WR0lRTZvQjlQBgOOv6ve2aoU"
AMOS_TAB = "Auto_Alarms"
AI_TAB = "AMOS_Diagnosis"            # in REALTIME_SHEET_ID
CACHE_TTL = 300
AI_PRICE_IN, AI_PRICE_OUT = 0.10, 0.50   # USD per million tokens (Claude Haiku 5.5, prompts up to 100K tokens)

_cache = {"data": None, "ts": 0.0}
_lock = threading.Lock()
_ai = {"rows": None, "ts": 0.0, "day": "", "usd": 0.0, "calls": 0, "last_error": ""}
_ai_lock = threading.Lock()

# key: (icon, Thai name, priority rank, chain position 0..5)
CAT = OrderedDict([
    ("pwr", ("⚡", "ไฟฟ้า (AC ดับ / แรงดันเข้า RRU)", 1, 0)),
    ("bat", ("🔋", "แบตเตอรี่ / Rectifier", 2, 0)),
    ("cpri", ("🔗", "สาย CPRI/Fiber ไป RRU ขาด (RiLink)", 3, 2)),
    ("ber", ("📉", "CPRI/Fiber BER สูง · SFP RX ต่ำ", 4, 2)),
    ("hw", ("🧩", "RRU/อุปกรณ์เสีย (HW Fault)", 5, 3)),
    ("vswr", ("📶", "VSWR สูง (สาย Feeder/Jumper/Antenna)", 6, 4)),
    ("rx", ("📡", "RX Imbalance / Diversity (RF path)", 7, 4)),
    ("ret", ("🎚️", "RET / Tilt เสีย", 8, 5)),
    ("sync", ("🛰️", "Sync เวลา (GPS/NTP/PTP)", 9, 1)),
    ("env", ("🚪", "Door / Smoke / Intrusion", 10, 0)),
    ("fan", ("🌀", "พัดลมตู้เสีย", 11, 0)),
    ("cfg", ("⚙️", "Config / ทรัพยากรเซลล์", 12, 1)),
    ("x2", ("🔀", "X2/Xn Link ไปไซต์ข้างเคียง", 13, 1)),
    ("oth", ("❓", "alarm อื่น (ให้ NOC ดู)", 14, 1)),
])
CHAIN = ["⚡ ไฟ/DC", "DU", "Fiber/CPRI", "RRU", "Jumper", "สายอากาศ"]

# Suggested steps and parts per cause: a starting point for the team leads to adjust.
# parts: (kind, name, note) kind r = replace, c = bring to check, t = tool
PLAYBOOK = {
    "pwr": (["เช็คไฟ PEA / MDB / เบรกเกอร์หน้าไซต์", "ถ้าไฟดับนาน เตรียม GEN และดูเวลาแบตสำรอง", "ถ้าเป็นไฟเข้า RRU ผิดช่วง เช็คเบรกเกอร์ DC และแรงดันที่ปลายสาย RRU"],
            [("c", "เบรกเกอร์ / ฟิวส์สำรอง", ""), ("c", "GEN (ถ้าไฟดับนาน)", ""), ("t", "มัลติมิเตอร์", "เครื่องมือ")]),
    "bat": (["เช็ค Rectifier module และ Controller", "เช็คแบตและเบรกเกอร์แบต", "ถ้า Battery Stolen: แจ้งความ และเตรียมแบตทดแทน"],
            [("c", "Rectifier module สำรอง", ""), ("c", "แบตเตอรี่ทดแทน (ถ้าถูกขโมย/เสื่อม)", ""), ("t", "มัลติมิเตอร์ / แคลมป์มิเตอร์", "เครื่องมือ")]),
    "cpri": (["เช็คไฟเข้า RRU ก่อน (ถ้า RRU ไม่มีไฟ ปัญหาอยู่ที่ DC ไม่ใช่ Fiber)", "ทำความสะอาดหัว Fiber + วัดแสงที่ DU พอร์ตที่ระบุ", "สลับ SFP กับตัวสำรอง", "เปลี่ยน Fiber Jumper / ซ่อม Fiber ขึ้นเสา"],
             [("c", "SFP สำรอง (รุ่นเดียวกับพอร์ตเดิม)", "2 ตัว"), ("c", "Fiber Patch cord LC-LC / Jumper ขึ้นเสา", ""), ("t", "Optical Power Meter + ชุดทำความสะอาดหัว Fiber", "เครื่องมือ")]),
    "ber": (["ทำความสะอาดหัว Fiber ทั้ง 2 ฝั่ง", "วัดแสง RX ที่พอร์ตที่ระบุ", "เปลี่ยน SFP", "ถ้ายังไม่หาย เช็ค Fiber ขึ้นเสา (งอ/หัก)"],
            [("r", "SFP สำรอง (รุ่นเดียวกับพอร์ตเดิม)", "1–2 ตัว"), ("c", "Fiber Patch cord LC-LC", ""), ("t", "ชุดทำความสะอาดหัว Fiber, Optical Power Meter", "เครื่องมือ")]),
    "hw": (["NOC สั่ง Reset อุปกรณ์ระยะไกลก่อน", "ถ้าไม่หาย เช็คไฟ DC และสายไฟเข้าอุปกรณ์", "เปลี่ยนอุปกรณ์ตามรุ่นใน AMOS", "ให้ NOC ยืนยันว่าเซลล์ขึ้น"],
           [("c", "สายไฟ DC + ขั้วต่อสำรอง", ""), ("t", "มัลติมิเตอร์ DC", "เครื่องมือ")]),
    "vswr": (["ขึ้นเสาเช็คหัว Connector ที่ RRU/พอร์ตที่ระบุ (หลวม/น้ำเข้า/ไหม้)", "วัด VSWR/DTF หาจุดเสีย", "เปลี่ยน Jumper + พันเทปกันน้ำใหม่", "ให้ NOC ยืนยัน VSWR < 1.5"],
             [("r", "Jumper 1/2\" พร้อมหัว (ความยาวตามเดิม)", "1 เส้น"), ("c", "Connector สำรอง + เทปกันน้ำ", ""), ("t", "Site Master (VSWR/DTF), ประแจทอร์ก", "เครื่องมือ")]),
    "rx": (["เช็ค Jumper/Connector ฝั่ง RX ของ Sector ที่ระบุ", "วัด VSWR/DTF ของสายเส้นนั้น", "เปลี่ยน Jumper ที่เสีย"],
           [("c", "Jumper 1/2\" + Connector สำรอง", ""), ("t", "Site Master", "เครื่องมือ")]),
    "ret": (["เช็คสาย AISG และ RCU", "NOC สั่ง Calibrate RET", "ถ้า RCU เสีย เปลี่ยน RCU"],
            [("c", "สาย AISG สำรอง", ""), ("c", "RCU สำรอง", "")]),
    "sync": (["เช็คสายและหัว GPS", "เช็ค Transmission ไป NTP/PTP server", "ให้ NOC เช็ค Sync status หลังแก้"],
             [("c", "หัว GPS + สาย", "")]),
    "env": (["ตรวจไซต์ ปิดประตู/ตรวจควัน", "เช็คเซนเซอร์และกล่อง Alarm", "แจ้ง รปภ. ถ้าสงสัยบุกรุก"], []),
    "fan": (["เปลี่ยน Fan unit", "เช็คอุณหภูมิในตู้และฟิลเตอร์"], [("r", "Fan unit สำรอง", "")]),
    "cfg": (["ส่ง OSS/BO ตรวจ Config และ Resource ของเซลล์"], []),
    "x2": (["NOC เช็ค Transmission และไซต์ข้างเคียงที่ X2 ชี้", "Monitor · ส่วนใหญ่หายเองเมื่อไซต์ข้างเคียงกลับมา"], []),
    "oth": (["NOC อ่าน alarm ใน AMOS แล้วระบุต้นเหตุ"], []),
}

LINE_RE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) (\w) (.{36})(.*)$")
P_RE = re.compile(r"P:\d+->")


def _ext_txt(t):
    m = re.search(r"\(([^()]*)\)\s*$", t)
    return m.group(1) if m else t


def _unit(t):
    m = re.match(r"(?:FieldReplaceableUnit|AuxPlugInUnit|HwUnit)=([\w-]+)", t)
    return m.group(1) if m else ""


def parse_alarms(text):
    out = []
    for ln in str(text or "").split("\n"):
        m = LINE_RE.match(ln)
        if m:
            out.append({"t": m.group(1), "s": m.group(2), "p": m.group(3).strip(), "x": m.group(4).strip()})
    return out


def cat_of(a):
    p, t = a["p"], a["x"]
    if p.startswith("Service "):
        return None
    if p == "External Alarm":
        x = _ext_txt(t).lower()
        if re.search(r"main ac|main_fail|lv alarm|spd", x):
            return "pwr"
        if re.search(r"rectifier|battery|controller", x):
            return "bat"
        if re.search(r"door|smoke|intrusion", x):
            return "env"
        return "pwr"
    if p in ("Input Power Failure", "Power Disturbance", "Current Too High"):
        return "pwr"
    if p in ("Link Failure", "Node Group Sync Loss of All SoCC", "Ethernet Link Failure"):
        return "cpri"
    if p == "Link Degraded":
        return "ber"
    if p in ("HW Partial Fault", "HW Fault") and "AntennaNearUnit" not in t:
        return "hw"
    if p.startswith("Linearization"):
        return "hw"
    if p == "HW Fault":
        return "ret"
    if p.startswith("VSWR") or p == "RF Reflected Power High" or p == "Indoor RAP Cable Insertion Loss":
        return "vswr"
    if p.startswith("RX ") or p.startswith("AntennaBranch"):
        return "rx"
    if (p.startswith("RET") or p.startswith("RetDevice") or p.startswith("AuxPlugInUnit_Comm")
            or (p == "No Connection" and "AntennaNearUnit" in t) or "Tilt" in t):
        return "ret"
    if p == "No Connection":
        return "hw"
    if "Sync" in p or "TimeSync" in p or "Packet Server" in p:
        return "sync"
    if p == "Fan Failure":
        return "fan"
    if "Link to GNodeB" in p or p == "External Link Failure" or "XnC" in p:
        return "x2"
    if p == "Inconsistent Configuration":
        return "cpri" if "CPRI" in t else "ret"
    if p.startswith("UtranCell"):
        return "oth"
    if "Resource" in p or "Carrier" in p or "Inter Node" in p:
        return "cfg"
    return "oth"


def _detail(k, al):
    out = []
    for a in al:
        if cat_of(a) != k:
            continue
        p, t = a["p"], a["x"]
        if p == "External Alarm":
            s = _ext_txt(t)
        elif k == "vswr":
            m = re.search(r"RfPort=(\w).*?VSWR ([\w.]+)", t)
            s = (_unit(t) + " พอร์ต " + m.group(1) + " · VSWR " + m.group(2)) if m else (_unit(t) or p)
        elif k in ("cpri", "ber"):
            m = re.search(r"RiLink=(\w+)", t)
            s = ("RiLink " + m.group(1)) if m else p
            if "RX-LOW" in t:
                s += " · SFP RX ต่ำ"
            if "No signal" in t:
                s += " · No signal"
        elif k == "hw":
            m = re.search(r"\[ ([^\]]+) \]", t)
            pn = re.search(r'"PN":"([^"]+)"', t)
            s = (_unit(t) or p) + ((" " + m.group(1)) if m else "") + ((" · " + pn.group(1)) if pn else "")
        elif k == "sync":
            m = re.search(r"\(([^()]*)\)", t)
            s = re.sub(r"\s*AI:.*", "", m.group(1) if m else p)[:70]
        elif k == "rx":
            m = re.match(r"AntennaUnitGroup=(\d+)", t)
            s = (p + " Sector " + m.group(1)) if m else p
        elif k == "ret":
            m = re.search(r"reason (\w+)", t)
            s = ("ANU ไม่ตอบ" if p == "No Connection" else p) + ((" " + m.group(1).replace("ANTP_ANU_ERROR_", "")) if m else "")
        elif k == "pwr":
            s = p + ((" " + _unit(t)) if _unit(t) else "")
        else:
            s = p
        if s not in out:
            out.append(s)
    return out


def _hw_units(al):
    """RRU part data Ericsson prints in the alarm: [{unit, pn, sn, pnr}]."""
    out = []
    for a in al:
        for m in re.finditer(r'\{"PN":"([^"]*)","SN":"([^"]*)","PNR":"([^"]*)"', a["x"]):
            u = {"unit": _unit(a["x"]), "pn": m.group(1), "sn": m.group(2), "pnr": m.group(3)}
            if u not in out:
                out.append(u)
    return out


def _conf(prim, cats, al, node):
    if prim is None:
        return "l", "ไม่พบ alarm ต้นเหตุ (มีแต่ secondary)"
    ext = Counter(a["t"] for a in al if a["p"] == "External Alarm")
    if ext and max(ext.values()) >= 4:
        return "l", "External Alarm ขึ้นพร้อมกันหลายพอร์ตในวินาทีเดียว · สงสัยกล่อง Alarm/Controller หรือสาย Alarm"
    if prim in ("x2", "oth"):
        return "l", ("มีแค่ X2/Xn · ปัญหาน่าจะอยู่ที่ Transmission หรือไซต์ข้างเคียงที่ AMOS ของไซต์นี้มองไม่เห็น"
                     if prim == "x2" else "alarm ชนิดที่กฎยังไม่รู้จัก")
    eq = [c for c in cats if c not in ("x2",)]
    P = [a for a in al if P_RE.search(a["x"])]
    sec = [a for a in al if a["p"].startswith("Service ")]
    if len(eq) >= 2 and not set(eq) <= {"pwr", "bat", "env"}:
        if len(P) >= 2 and len({a["p"] for a in P}) >= 2:
            return "m", "มี 2 alarm ต่างชนิดเป็นต้นเหตุของเซลล์เดียวกัน · ตรวจสอบก่อนเปลี่ยนอุปกรณ์"
        if P:
            return "h", "Ericsson ระบุความสัมพันธ์ต้นเหตุ → เซลล์ที่กระทบไว้เอง (โค้ด P/S)"
        return "m", "มีหลายกลุ่ม alarm · เลือกตัวหลักตามลำดับความสำคัญ"
    if P:
        return "h", "Ericsson ระบุความสัมพันธ์ต้นเหตุ → เซลล์ที่กระทบไว้เอง (โค้ด P/S)"
    if sec:
        return "m", "มีเซลล์กระทบแต่ไม่มีโค้ดผูกยืนยัน"
    return "h", "alarm ชัดเจน ระบุอุปกรณ์/พอร์ต"


def _evidence(prim, al):
    """The alarm lines that decided the cause, plus the secondaries they point to (max 8)."""
    keep = [a for a in al if cat_of(a) == prim]
    keep += [a for a in al if a["p"].startswith("Service ")]
    return [{"t": a["t"][5:16], "s": a["s"], "p": a["p"], "x": a["x"][:260]} for a in keep[:8]]


def diagnose(row):
    al = parse_alarms(row.get("AMOS alt Output"))
    cats = OrderedDict()
    for a in al:
        k = cat_of(a)
        if k:
            cats.setdefault(k, []).append(a)
    ks = sorted(cats, key=lambda k: CAT[k][2])
    prim = ks[0] if ks else None
    cells = sorted({a["x"].split(" ")[0] for a in al if a["p"].startswith("Service ")})
    conf, why = _conf(prim, ks, al, row.get("Node"))
    steps, parts = PLAYBOOK.get(prim or "oth", ([], []))
    parts = [list(p) for p in parts]
    units = _hw_units(al) if prim == "hw" else []
    for u in units:
        parts.insert(0, ["r", (u["unit"] + " · " if u["unit"] else "") + u["pn"], "PNR " + u["pnr"] + " · ตัวเดิม SN " + u["sn"]])
    alarms_key = "|".join(a["t"] + a["p"] + a["x"][:80] for a in al)
    return {
        "inc": str(row.get("INC Number", "")).strip(), "sev": row.get("Severity", ""), "status": row.get("Status", ""),
        "owner": row.get("Owner", ""), "site": str(row.get("Site", "")).strip().upper(), "node": row.get("Node", ""),
        "open": row.get("Open Date", ""), "checked": row.get("Timestamp", ""),
        "prim": prim, "cats": ks, "det": {k: _detail(k, al) for k in ks},
        "cells": len(cells), "cell_names": cells, "unav": any(a["p"] == "Service Unavailable" for a in al),
        "conf": conf, "why": why, "steps": list(steps), "parts": parts, "units": units,
        "evidence": _evidence(prim, al) if prim else [{"t": a["t"][5:16], "s": a["s"], "p": a["p"], "x": a["x"][:260]} for a in al[:8]],
        "n_alarms": len(al), "hash": hashlib.sha1(alarms_key.encode("utf-8")).hexdigest()[:12],
        "source": "rules",
    }


def _read(gs_client):
    ws = gs_client.open_by_key(AMOS_SHEET_ID).worksheet(AMOS_TAB)
    vals = ws.get_all_values()
    if not vals:
        return []
    head = [h.strip() for h in vals[0]]
    return [dict(zip(head, r + [""] * (len(head) - len(r)))) for r in vals[1:] if any(r)]


def _ts_key(s):
    m = re.match(r"(\d{1,2})/(\d{1,2})/(\d{4}) (\d{1,2}):(\d{2}):?(\d{2})?", str(s or ""))
    return (int(m.group(3)), int(m.group(2)), int(m.group(1)), int(m.group(4)), int(m.group(5)), int(m.group(6) or 0)) if m else (0,)


def load(gs_client, use_cache=True):
    """{inc: diagnosis} of the latest AMOS run per ticket, with the AI result merged in when there is one."""
    with _lock:
        if use_cache and _cache["data"] is not None and time.time() - _cache["ts"] < CACHE_TTL:
            data = _cache["data"]
        else:
            latest = {}
            for r in _read(gs_client):
                inc = str(r.get("INC Number", "")).strip().upper()
                if inc and (inc not in latest or _ts_key(r.get("Timestamp")) >= _ts_key(latest[inc].get("Timestamp"))):
                    latest[inc] = r
            data = {inc: diagnose(r) for inc, r in latest.items()}
            _cache["data"], _cache["ts"] = data, time.time()
    ai = _ai_rows(gs_client)
    out = {}
    for inc, d in data.items():
        a = ai.get(inc)
        out[inc] = _merge(d, a) if a and a.get("hash") == d["hash"] else d
    return out


# ---------------------------------------------------------------------------
# Claude layer
# ---------------------------------------------------------------------------
PROMPT = """คุณคือวิศวกร NOC ของ BBTEC ที่วิเคราะห์ Alarm Ericsson (AMOS "alt") ให้ทีมภาคสนาม NOR1/NOR2

อินพุต: JSON ของ 1 Ticket {inc, severity, node, open_date, alarms:[{time, sev(M=Major m=minor w=warning), problem, text}]}

กติกา:
1. อ่านโค้ด P:x->y / S:y->x ใน text ก่อนอย่างอื่น: เป็นการผูกต้นเหตุ->ผลกระทบที่ Ericsson ยืนยันเอง
2. เลือกต้นเหตุหลัก 1 ข้อ ลำดับความสำคัญ: ไฟฟ้า > แบต/Rectifier > RiLink/CPRI ขาด > Link Degraded(BER/SFP) > RRU HW Fault > VSWR > RX Imbalance > RET/ANU > Sync > Door/Smoke > Fan > Config > X2/Xn
3. Service Degraded/Unavailable ที่เป็น secondary ไม่ใช่ต้นเหตุ ให้นับเป็นผลกระทบ (กี่เซลล์)
4. External Alarm ให้อ่านข้อความในวงเล็บ ถ้าขึ้นพร้อมกันหลายพอร์ตในวินาทีเดียว ให้สงสัยกล่อง Alarm/Controller หรือสาย Alarm และให้ความเชื่อมั่นต่ำ
5. ถ้า alarm ที่เลือกเป็นต้นเหตุเกิดหลังเวลาเปิด Ticket มาก (หลังหลายชั่วโมง) ให้ความเชื่อมั่นต่ำ เพราะอาจไม่ใช่ต้นเหตุของ Ticket นี้
6. มีแต่ X2/Xn = ปัญหาอยู่ที่ Transmission หรือไซต์ข้างเคียง ความเชื่อมั่นต่ำ
7. ถ้าเซลล์ที่ล่มเป็นชื่อไซต์อื่น ให้บอกใน where ว่าต้องไปไซต์นั้น
8. VSWR "inf" = สายหลุดหรือขาด · VSWR > 3 = เสีย
9. ห้ามเดาสิ่งที่ไม่มีใน alarm · ถ้ามี PN/SN ของ Radio ให้ใส่ในอะไหล่

ตอบเป็น JSON เท่านั้น ไม่มีข้อความอื่น:
{"cause_key":"pwr|bat|cpri|ber|hw|vswr|rx|ret|sync|env|fan|cfg|x2|oth",
 "cause_th":"ปัญหาเป็นประโยคเดียว ไม่เกิน 60 ตัวอักษร",
 "where":"จุดที่ต้องไปดู/ไซต์ที่ต้องไป",
 "steps":["ขั้นตอนตามลำดับ เช็คก่อนแล้วค่อยเปลี่ยน ไม่เกิน 4 ข้อ"],
 "parts":[{"kind":"r|c|t","name":"ชื่ออะไหล่/เครื่องมือ","note":"PN/SN/จำนวน หรือว่าง"}],
 "confidence":"high|medium|low",
 "reason":"เหตุผลที่มั่นใจ/ไม่มั่นใจ 1 ประโยค"}"""


def ai_enabled():
    return bool(os.environ.get("ANTHROPIC_API_KEY", "").strip())


def _ai_ws(gs_client):
    from realtime_monitor import REALTIME_SHEET_ID
    sh = gs_client.open_by_key(REALTIME_SHEET_ID)
    try:
        return sh.worksheet(AI_TAB)
    except Exception:
        ws = sh.add_worksheet(title=AI_TAB, rows=500, cols=5)
        ws.update(range_name="A1", values=[["inc", "hash", "json", "analyzed_at", "usd"]], value_input_option="RAW")
        return ws


def _ai_rows(gs_client):
    """{inc: ai result} from the AMOS_Diagnosis tab (read at most every 5 min)."""
    if not ai_enabled():
        return {}
    with _ai_lock:
        if _ai["rows"] is not None and time.time() - _ai["ts"] < CACHE_TTL:
            return _ai["rows"]
        rows = {}
        try:
            for r in _ai_ws(gs_client).get_all_values()[1:]:
                if len(r) >= 3 and r[0] and r[2]:
                    try:
                        j = json.loads(r[2])
                        j["hash"], j["at"] = r[1], r[3] if len(r) > 3 else ""
                        rows[r[0].upper()] = j
                    except ValueError:
                        pass
        except Exception:
            log.exception("AMOS AI cache read failed")
            if _ai["rows"] is not None:
                return _ai["rows"]
        _ai["rows"], _ai["ts"] = rows, time.time()
        return rows


def _merge(rule, ai):
    d = dict(rule)
    key = ai.get("cause_key") if ai.get("cause_key") in CAT else rule["prim"]
    conf = {"high": "h", "medium": "m", "low": "l"}.get(ai.get("confidence"), rule["conf"])
    agree = key == rule["prim"]
    if not agree and conf == "h":
        conf = "m"
    d.update({
        "source": "ai", "ai_at": ai.get("at", ""), "prim": key, "conf": conf, "agree": agree,
        "rule_prim": rule["prim"], "problem": ai.get("cause_th") or "", "where": ai.get("where") or "",
        "why": ai.get("reason") or rule["why"],
        "steps": [str(s) for s in (ai.get("steps") or rule["steps"])][:5],
        "parts": [[p.get("kind", "c"), p.get("name", ""), p.get("note", "")] for p in (ai.get("parts") or []) if isinstance(p, dict) and p.get("name")] or rule["parts"],
    })
    if key not in d["cats"]:
        d["cats"] = [key] + d["cats"]
        d["det"] = dict(d["det"], **{key: []})
    return d


class AIError(Exception):
    def __init__(self, msg, usd=0.0):
        super().__init__(msg)
        self.usd = usd


def _parse_json(text):
    """The first complete {...} object in the reply (also inside ```json fences)."""
    t = re.sub(r"```(?:json)?", "", text or "")
    start = t.find("{")
    while start >= 0:
        depth, ins, esc = 0, False, False
        for i in range(start, len(t)):
            ch = t[i]
            if ins:
                if esc:
                    esc = False
                elif ch == "\\":
                    esc = True
                elif ch == '"':
                    ins = False
            elif ch == '"':
                ins = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    try:
                        return json.loads(t[start:i + 1])
                    except ValueError:
                        break
        start = t.find("{", start + 1)
    return None


def _call_claude(payload):
    body = json.dumps({
        "model": os.environ.get("AMOS_AI_MODEL", "claude-haiku-5-5"),
        "max_tokens": int(os.environ.get("AMOS_AI_MAX_TOKENS", "4000") or 4000),
        "system": PROMPT,
        "messages": [{"role": "user", "content": json.dumps(payload, ensure_ascii=False)}],
    }).encode("utf-8")
    req = urllib.request.Request("https://api.anthropic.com/v1/messages", data=body, method="POST", headers={
        "x-api-key": os.environ["ANTHROPIC_API_KEY"].strip(), "anthropic-version": "2023-06-01", "content-type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=90) as r:
            res = json.loads(r.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raise AIError("HTTP %s: %s" % (e.code, e.read().decode("utf-8", "replace")[:300]))
    u = res.get("usage", {}) or {}
    usd = (u.get("input_tokens", 0) * AI_PRICE_IN + u.get("output_tokens", 0) * AI_PRICE_OUT) / 1e6
    text = "".join(b.get("text", "") for b in res.get("content", []) if b.get("type") == "text")
    j = _parse_json(text)
    if not isinstance(j, dict):
        raise AIError("Claude ไม่ได้ตอบเป็น JSON (stop_reason=%s, blocks=%s, text=%r)" % (
            res.get("stop_reason"), [b.get("type") for b in res.get("content", [])], text[:200]), usd)
    return j, usd


def _budget():
    return float(os.environ.get("AMOS_AI_DAILY_USD", "0.10") or 0.10)


def run_ai_batch(gs_client, max_items=60):
    """Background job: send new/changed tickets to Claude until the daily budget is used. Safe to call often."""
    if not ai_enabled():
        return {"enabled": False}
    today = bangkok_now().strftime("%Y-%m-%d")
    if _ai["day"] != today:
        _ai.update(day=today, usd=0.0, calls=0)
    with _lock:
        _cache["ts"] = 0.0          # read the newest AMOS run
    rules = {}
    load(gs_client)
    with _lock:
        rules = dict(_cache["data"] or {})
    done = _ai_rows(gs_client)
    todo = [d for inc, d in rules.items() if not (done.get(inc) and done[inc].get("hash") == d["hash"])]
    todo.sort(key=lambda d: (0 if str(d["sev"]).startswith("SA") else 1, not d["unav"]))
    ws = None
    sent = fails = 0
    for d in todo[:max_items]:
        if _ai["usd"] >= _budget():
            break
        try:
            payload = {"inc": d["inc"], "severity": d["sev"], "node": d["node"], "open_date": d["open"],
                       "alarms": [{"time": a["t"], "sev": a["s"], "problem": a["p"], "text": a["x"]}
                                  for a in parse_alarms(_raw_text(gs_client, d["inc"]))]}
            res, usd = _call_claude(payload)
            _ai["usd"] += usd
            _ai["calls"] += 1
            ws = ws or _ai_ws(gs_client)
            ws.append_row([d["inc"], d["hash"], json.dumps(res, ensure_ascii=False), bangkok_now().strftime("%Y-%m-%d %H:%M"), round(usd, 6)],
                          value_input_option="RAW")
            sent += 1
            fails = 0
        except Exception as e:
            _ai["usd"] += getattr(e, "usd", 0.0)       # a failed reply is still billed
            _ai["calls"] += 1 if getattr(e, "usd", 0.0) else 0
            _ai["last_error"] = str(e)[:300]
            fails += 1
            log.warning("AMOS AI failed for %s: %s", d["inc"], str(e)[:400])
            # stop the round early: 3 failures in a row means the next ones will fail the same way
            if fails >= 3 or "credit" in str(e).lower() or "HTTP 401" in str(e) or "HTTP 403" in str(e) or "HTTP 404" in str(e):
                break
    if sent:
        with _ai_lock:
            _ai["ts"] = 0.0
    return {"enabled": True, "sent": sent, "todo": len(todo), "usd_today": round(_ai["usd"], 4), "budget": _budget()}


_raw = {"rows": None, "ts": 0.0}


def _raw_text(gs_client, inc):
    if _raw["rows"] is None or time.time() - _raw["ts"] > 120:
        latest = {}
        for r in _read(gs_client):
            k = str(r.get("INC Number", "")).strip().upper()
            if k and (k not in latest or _ts_key(r.get("Timestamp")) >= _ts_key(latest[k].get("Timestamp"))):
                latest[k] = r
        _raw.update(rows=latest, ts=time.time())
    r = _raw["rows"].get(str(inc).upper())
    return r.get("AMOS alt Output", "") if r else ""


def ai_status():
    return {"enabled": ai_enabled(), "usd_today": round(_ai["usd"], 4), "calls_today": _ai["calls"], "budget": _budget(),
            "model": os.environ.get("AMOS_AI_MODEL", "claude-haiku-5-5"), "last_error": _ai["last_error"]}


# ---------------------------------------------------------------------------
# API helpers
# ---------------------------------------------------------------------------
def ticket(gs_client, inc):
    d = load(gs_client).get(str(inc or "").strip().upper())
    return {"found": bool(d), "diag": d, "cat": CAT, "chain": CHAIN, "ai": ai_status()}


def summary(gs_client, incs=None):
    """Counts per Severity group (SA / NSA) and a compact list. incs limits it to those tickets (e.g. the P0 list)."""
    allx = load(gs_client)
    if incs:
        want = {str(i).strip().upper() for i in incs}
        allx = {k: v for k, v in allx.items() if k in want}
    rows = [{k: d[k] for k in ("inc", "sev", "owner", "node", "site", "prim", "conf", "cells", "unav", "source")}
            for d in allx.values()]
    for r, d in zip(rows, allx.values()):
        r["det"] = (d["det"].get(d["prim"]) or [])[:2]
        r["problem"] = d.get("problem", "")
    return {"tickets": rows, "cat": CAT, "ai": ai_status(), "generated_at": bangkok_now().strftime("%Y-%m-%d %H:%M:%S")}


_one_lock = threading.Lock()
_inflight = set()


def analyze_one(gs_client, inc):
    """Claude reads one ticket right now (Log popup opened a ticket it has not read yet). Respects the daily budget.
    -> the same payload as ticket(); 'ai_note' says why Claude did not run when it did not."""
    inc = str(inc or "").strip().upper()
    out = ticket(gs_client, inc)
    d = out.get("diag")
    if not d or d.get("source") == "ai" or not ai_enabled():
        return out
    today = bangkok_now().strftime("%Y-%m-%d")
    if _ai["day"] != today:
        _ai.update(day=today, usd=0.0, calls=0)
    if _ai["usd"] >= _budget():
        out["ai_note"] = "ใช้ AI ครบเพดานวันนี้แล้ว ($%.2f)" % _budget()
        return out
    with _one_lock:
        if inc in _inflight:
            out["ai_note"] = "Claude กำลังวิเคราะห์ใบนี้อยู่"
            return out
        _inflight.add(inc)
    try:
        payload = {"inc": d["inc"], "severity": d["sev"], "node": d["node"], "open_date": d["open"],
                   "alarms": [{"time": a["t"], "sev": a["s"], "problem": a["p"], "text": a["x"]}
                              for a in parse_alarms(_raw_text(gs_client, inc))]}
        try:
            res, usd = _call_claude(payload)
        except Exception as e:
            _ai["usd"] += getattr(e, "usd", 0.0)
            _ai["calls"] += 1 if getattr(e, "usd", 0.0) else 0
            _ai["last_error"] = str(e)[:300]
            log.warning("AMOS AI (on demand) failed for %s: %s", inc, str(e)[:400])
            out["ai_note"] = "Claude วิเคราะห์ไม่สำเร็จ: " + str(e)[:160]
            out["ai"] = ai_status()
            return out
        _ai["usd"] += usd
        _ai["calls"] += 1
        at = bangkok_now().strftime("%Y-%m-%d %H:%M")
        try:
            _ai_ws(gs_client).append_row([inc, d["hash"], json.dumps(res, ensure_ascii=False), at, round(usd, 6)], value_input_option="RAW")
        except Exception:
            log.exception("AMOS AI cache write failed for %s", inc)
        with _ai_lock:
            rows = dict(_ai["rows"] or {})
            rows[inc] = dict(res, hash=d["hash"], at=at)
            _ai["rows"] = rows
        out = ticket(gs_client, inc)
        return out
    finally:
        with _one_lock:
            _inflight.discard(inc)


SITE_RE = re.compile(r"^([A-Z]{3}[A-Z0-9]\d{3})")


def site_of(text):
    m = SITE_RE.match(str(text or "").strip().upper())
    return m.group(1) if m else ""
