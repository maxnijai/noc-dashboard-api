"""AMOS diagnosis (explicit request): reads the "AMOS alt Output" column of the Auto_Alarms tab and says,
per ticket, what the root cause is, where it is, what to do and what to bring.

Two layers:
  1. Rules (always on, free): parse every alarm line, use Ericsson's own correlation codes (P:x->y / S:y->x),
     pick one primary cause by priority, and grade the confidence (high / medium / low).
  2. Claude (optional): when ANTHROPIC_API_KEY is set, a background job sends every ticket whose alarm set is
     new or changed to Claude (AMOS_AI_MODEL, default claude-haiku-5-5). Results are cached in the realtime
     spreadsheet tab AMOS_Diagnosis so a restart does not pay again. Spend per Bangkok day is capped by
     AMOS_AI_DAILY_USD (default 0.30). The rules still check the AI: when they disagree the card is marked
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

import amos_extra as AX

AMOS_SHEET_ID = "1hFsxjZT2ejmEDWk6U65WR0lRTZvQjlQBgOOv6ve2aoU"
AMOS_TAB = "Auto_Alarms"
AI_TAB = "AMOS_Diagnosis"            # in REALTIME_SHEET_ID
CACHE_TTL = 300
AI_PRICE_IN, AI_PRICE_OUT = 0.10, 0.50   # USD per million tokens (Claude Haiku 5.5, prompts up to 100K tokens)

_cache = {"data": None, "ts": 0.0}
_lock = threading.Lock()
_ai = {"rows": None, "ts": 0.0, "day": "", "usd": 0.0, "calls": 0, "last_error": "", "running": False, "run_at": 0.0, "run_sent": 0, "run_todo": 0}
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

# Suggested steps (do, why) and parts per cause: a starting point for the team leads to adjust.
# parts: (kind, name, note) kind r = replace, c = bring to check, t = tool
PLAYBOOK = {
    "pwr": ([("เช็คไฟ AC เข้าไซต์: มิเตอร์ PEA / MDB / Main breaker", "ไฟ PEA ดับ = แจ้ง PEA + เตรียม GEN"),
             ("ดูเวลาแบตสำรองและแรงดัน DC bus (-48 V)", "แบตใกล้หมด = ต้องเอา GEN ไปก่อนไซต์ล่ม"),
             ("ถ้าเป็น Input Power Failure ของ RRU: เช็ค Breaker DC และแรงดันปลายสาย RRU", "")],
            [("c", "GEN (ถ้าไฟดับนาน)", ""), ("c", "Breaker / ฟิวส์ DC สำรอง", ""), ("t", "มัลติมิเตอร์ / แคลมป์มิเตอร์", "")]),
    "bat": ([("เช็ค Rectifier module และ Controller (CSU/SMU)", "Rectifier Urgent = โมดูลเสียหรือไฟเข้าไม่พอ"),
             ("เช็คแบต: แรงดัน, Breaker แบต, SOH", ""),
             ("Battery Stolen: แจ้งความ + เตรียมแบตทดแทน", "")],
            [("c", "Rectifier module สำรอง", ""), ("c", "แบตเตอรี่ทดแทน", "ถ้าถูกขโมย/เสื่อม"), ("t", "มัลติมิเตอร์ / แคลมป์มิเตอร์", "")]),
    "cpri": ([("เช็คไฟ DC เข้า RRU (-48 V) ก่อน", "RRU ไม่มีไฟ = ปัญหาอยู่ที่ Breaker/สาย DC ไม่ใช่ Fiber"),
              ("Clean หัว LC + วัด Tx/Rx power ที่ RiPort ที่ระบุ", "Rx ต่ำกว่าเกณฑ์ SFP หรือ No light = Fiber/SFP เสีย · หาจุดไม่ได้ใช้ OTDR"),
              ("เปลี่ยน SFP หรือ Fiber jumper ที่เสีย", "แล้วให้ NOC ยืนยัน RiLink = Enabled และเซลล์กลับมาให้บริการ")],
             [("c", "SFP CPRI (รุ่นเดียวกับพอร์ตเดิม)", "×2"), ("c", "Fiber jumper LC-LC", ""), ("t", "Optical Power Meter", ""), ("t", "OTDR", ""), ("t", "Fiber cleaner", "")]),
    "ber": ([("Clean หัว LC ทั้ง 2 ฝั่ง (BB และ RRU)", "สาเหตุที่พบบ่อยที่สุดของ High BER"),
             ("วัด Rx power ที่ RiPort ที่ระบุ", "RX-LOW PWR = แสงขาเข้าต่ำกว่าเกณฑ์ SFP"),
             ("เปลี่ยน SFP ถ้า Rx ยังต่ำ · ยังไม่หายเช็ค Fiber ขึ้นเสา (งอ/หัก)", "")],
            [("r", "SFP CPRI (รุ่นเดียวกับพอร์ตเดิม)", "×1–2"), ("c", "Fiber jumper LC-LC", ""), ("t", "Optical Power Meter", ""), ("t", "Fiber cleaner", "")]),
    "hw": ([("NOC สั่ง Restart อุปกรณ์ระยะไกลก่อน", "HW Partial Fault บางครั้งหายหลัง Restart"),
            ("ถ้าไม่หาย เช็คไฟ DC (-48 V) และสาย DC เข้าอุปกรณ์", "ไฟไม่นิ่งทำให้ Radio ทำงานไม่ครบ"),
            ("เปลี่ยน Radio/RRU ตาม PN ใน AMOS", "แล้วให้ NOC ยืนยันเซลล์กลับมาให้บริการ")],
           [("c", "สาย DC + ขั้วต่อสำรอง", ""), ("t", "มัลติมิเตอร์ DC", "")]),
    "vswr": ([("ขึ้นเสาเช็ค Connector ที่ RRU/RfPort ที่ระบุ", "หลวม / น้ำเข้า / ไหม้ · VSWR inf = สายหลุดหรือขาด"),
              ("วัด VSWR/DTF ด้วย Site Master หาจุดเสีย", "VSWR > 1.5 = ผิดปกติ"),
              ("เปลี่ยน Jumper + พันกันน้ำใหม่", "แล้วให้ NOC ยืนยัน VSWR < 1.5")],
             [("r", "Jumper 1/2\" พร้อมหัว (ความยาวตามเดิม)", "×1"), ("c", "Connector สำรอง + เทปกันน้ำ", ""), ("t", "Site Master (VSWR/DTF)", ""), ("t", "ประแจทอร์ก", "")]),
    "rx": ([("เช็ค Jumper/Connector ฝั่ง RX ของ Sector ที่ระบุ", "RX Imbalance = สาย RX สองเส้นรับสัญญาณไม่เท่ากัน"),
            ("วัด VSWR/DTF ของ Branch ที่ผิดปกติ", ""),
            ("เปลี่ยน Jumper ที่เสีย", "")],
           [("c", "Jumper 1/2\" + Connector สำรอง", ""), ("t", "Site Master", "")]),
    "ret": ([("เช็คสาย AISG และ RCU", ""), ("NOC สั่ง Calibrate RET", "RET Not Calibrated มักหายหลัง Calibrate"), ("ถ้า RCU เสีย (Actuator jam) เปลี่ยน RCU", "")],
            [("c", "สาย AISG สำรอง", ""), ("c", "RCU สำรอง", "")]),
    "sync": ([("เช็คหัว GPS และสาย GPS", "TimeSyncIO Reference Failed = ไม่ได้สัญญาณอ้างอิงเวลา"), ("เช็ค Transmission ไป NTP/PTP server", ""), ("ให้ NOC เช็ค Sync status หลังแก้", "")],
             [("c", "หัว GPS + สาย", "")]),
    "env": ([("ตรวจไซต์ ปิดประตู/ตรวจควัน", ""), ("เช็คเซนเซอร์และกล่อง Alarm", ""), ("ถ้าสงสัยบุกรุก แจ้ง รปภ.", "")], []),
    "fan": ([("เปลี่ยน Fan unit", ""), ("เช็คอุณหภูมิในตู้และฟิลเตอร์", "")], [("r", "Fan unit สำรอง", "")]),
    "cfg": ([("ส่ง OSS/BO ตรวจ Config และ Resource ของเซลล์", "")], []),
    "x2": ([("NOC เช็ค Transmission และไซต์ข้างเคียงที่ X2 ชี้", "X2/Xn = ลิงก์ไปไซต์อื่น ไม่ใช่อุปกรณ์ในไซต์นี้"), ("Monitor · ส่วนใหญ่หายเองเมื่อไซต์ข้างเคียงกลับมา", "")], []),
    "oth": ([("NOC อ่าน alarm ใน AMOS แล้วระบุต้นเหตุ", "")], []),
}
PROMPT_VER = "v4"
TITLE = {"pwr": "ไฟฟ้าที่ไซต์ผิดปกติ", "bat": "แบตเตอรี่ / Rectifier มีปัญหา", "cpri": "สาย Fiber (CPRI) จาก DU ไป RRU ขาด",
         "ber": "สัญญาณ Fiber (CPRI) แย่ · แสง SFP ต่ำ", "hw": "Radio/RRU เสีย", "vswr": "สาย Jumper/Feeder มีปัญหา (VSWR สูง)",
         "rx": "สายฝั่งรับ (RX) ไม่สมดุล", "ret": "ตัวปรับ Tilt (RET) มีปัญหา", "sync": "สัญญาณเวลา (GPS/Sync) หาย",
         "env": "ประตู / ควัน / บุกรุกที่ไซต์", "fan": "พัดลมตู้เสีย", "cfg": "Config เซลล์ผิดพลาด",
         "x2": "ลิงก์ X2 ไปไซต์ข้างเคียงหลุด", "oth": "alarm อื่น รอ NOC ดู"}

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
            p, x = m.group(3).strip(), m.group(4)
            # a problem name longer than the 36-char column runs into the MO text: "...CommunicationLostWithR" + "et SectorAntenna=1-1"
            if not m.group(3).endswith(" ") and re.match(r"^[A-Za-z_]+ ", x):
                tail, x = x.split(" ", 1)
                p += tail
            out.append({"t": m.group(1), "s": m.group(2), "p": p, "x": x.strip()})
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
    if p in ("Indoor RAP No Connection", "Indoor RAP Communication Problem"):
        return "hw"          # Radio Dot / IRU side of an indoor system
    if p in ("SW Error", "Resource Configuration Failure", "Unit Restart") and re.search(r"FieldReplaceableUnit=(" + RADIO_RE + r")", t):
        return "hw"          # software fault inside a radio: same field work as a radio fault (log, reset, replace)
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


def _level(pct):
    return "h" if pct >= 80 else "m" if pct >= 50 else "l"


def _conf(prim, cats, al, node):
    """-> (pct 0..100, reason) by the same scale the prompt gives Claude."""
    if prim is None:
        return 25, "ไม่พบ alarm ต้นเหตุ (มีแต่ secondary)"
    ext = Counter(a["t"] for a in al if a["p"] == "External Alarm")
    if ext and max(ext.values()) >= 4:
        return 30, "External Alarm ขึ้นพร้อมกันหลายพอร์ตในวินาทีเดียว (−) · สงสัยกล่อง Alarm/Controller หรือสาย Alarm"
    if prim == "x2":
        return 35, "มีแค่ X2/Xn (−) · ปัญหาน่าจะอยู่ที่ Transmission หรือไซต์ข้างเคียงที่ AMOS ของไซต์นี้มองไม่เห็น"
    if prim == "oth":
        return 30, "alarm ชนิดที่กฎยังไม่รู้จัก (−)"
    eq = [c for c in cats if c != "x2"]
    P = [a for a in al if P_RE.search(a["x"])]
    sec = [a for a in al if a["p"].startswith("Service ")]
    if len(eq) >= 2 and not set(eq) <= {"pwr", "bat", "env"}:
        if len(P) >= 2 and len({a["p"] for a in P}) >= 2:
            return 60, "มี 2 alarm ต่างชนิดเป็นต้นเหตุของเซลล์เดียวกัน (−) · ต้องเช็คก่อนเปลี่ยนอุปกรณ์"
        if P:
            return 88, "Ericsson ผูกต้นเหตุ → เซลล์ด้วยโค้ด P/S (+) · มี alarm กลุ่มอื่นร่วม (−)"
        return 65, "มีหลายกลุ่ม alarm (−) · เลือกตัวหลักตามลำดับความสำคัญ"
    if P:
        return 92, "Ericsson ผูกต้นเหตุ → เซลล์ด้วยโค้ด P/S (+) · ระบุอุปกรณ์/พอร์ต (+)"
    if sec:
        return 70, "มีเซลล์กระทบแต่ไม่มีโค้ดผูกยืนยัน (−)"
    return 85, "alarm ชัดเจน ระบุอุปกรณ์/พอร์ต (+) · ไม่มีโค้ดผูกกับเซลล์ (−)"


def _alt_local(text):
    """AMOS alt prints 'Date & Time (UTC)' or, when run with -tz, 'Date & Time (Local)' (already Thai time)."""
    return "Date & Time (Local)" in str(text or "")


def _th_time(t, local=False):
    """'2026-12-04 06:57:12' -> '04/12 13:57' Bangkok (adds 7 h unless the alt header said Local)."""
    try:
        from datetime import datetime, timedelta
        x = datetime.strptime(t[:19], "%Y-%m-%d %H:%M:%S") + timedelta(hours=0 if local else 7)
        return x.strftime("%d/%m %H:%M")
    except ValueError:
        return t[5:16]


def _evidence(prim, al, local=False):
    """The alarm lines that decided the cause, plus the secondaries they point to (max 8)."""
    keep = [a for a in al if cat_of(a) == prim]
    keep += [a for a in al if a["p"].startswith("Service ")]
    return [{"t": _th_time(a["t"], local), "s": a["s"], "p": a["p"], "x": a["x"][:260]} for a in keep[:8]]


RADIO_CATS = ("cpri", "ber", "hw", "vswr", "rx", "ret")
RADIO_RE = r"RRU-?\w+|ARU-?\w+|AAS-?\w+|IRU-[\w-]+|RD-[\w-]+|AIR[\w-]*"


def _fault(al, sdi):
    """(radio, RF port) named by the root-cause alarm, or by sdi when the alarm does not say."""
    for a in al:
        if a["p"].startswith("Service "):
            continue
        m = re.search(r"(?:FieldReplaceableUnit|AuxPlugInUnit)=(" + RADIO_RE + r")(?:,RfPort=(\w))?", a["x"])
        if m:
            return m.group(1), m.group(2) or ""
        if not re.search(r"Link|SFP|Ethernet|Clock|Sync|Time|SoCC|External|Door|Power|Battery|Fan|Temperature", a["p"], re.I) and _bb_unit(a["x"], sdi):
            # HW alarm on the baseband itself (FieldReplaceableUnit=1 / BBxxxx); link alarms there are about the CPRI link
            return "BB", ""
        # RET / RCU alarm (AntennaUnitGroup=2,AntennaNearUnit=1): the radio whose AISG port drives that RCU, from sdi
        m = re.search(r"AntennaUnitGroup=(\d+),AntennaNearUnit=(\d+)", a["x"])
        if m and re.search(r"RET|Tilt|HW Fault|Antenna", a["p"], re.I):
            for r in (sdi or {}).get("rets") or []:
                if (r["aug"], r["anu"]) == m.groups() and r.get("fru"):
                    return r["fru"], r.get("port", "")
    for r in (sdi or {}).get("rf_bad") or []:
        return r.get("fru", ""), r.get("port", "")
    for l in (sdi or {}).get("nok") or []:
        return l.get("rru", ""), ""
    return "", ""


SHARED_TITLE = "Combiner/Diplexer หรือสายร่วมเสีย (VSWR หลาย RRU)"
SHARED_PLAY = ([("วัด VSWR/DTF แยกทีละช่วง: RRU → Combiner → สายหลัก → Antenna", "ช่วงที่ค่าพุ่งคือจุดเสีย"),
                ("เช็ค Connector/น้ำเข้า ที่ Combiner/Diplexer ทั้งขาเข้าและขาออก", "RRU หลายตัวเสียพร้อมกัน = อุปกรณ์ร่วม"),
                ("เปลี่ยน Combiner/Diplexer หรือ Jumper ร่วมที่วัดเจอ", "ไม่ต้องเปลี่ยน RRU (ตัวเครื่อง Normal)"),
                ("ให้ NOC ยืนยัน VSWR < 1.5 ทุก RRU ในเซกเตอร์", "")],
               [("c", "Combiner/Diplexer (รุ่นเดิมของเซกเตอร์)", "×1"), ("c", "Jumper 1/2\" + Connector สำรอง", ""), ("t", "Site Master (VSWR/DTF)", ""), ("t", "ประแจทอร์ก", "")])


def _shared_vswr(al):
    """VSWR on 2+ different radios of one sector within a few minutes -> the shared part after them
    (combiner / diplexer / common feeder / antenna), not each radio's own jumper. [] otherwise."""
    rows = []
    for a in al:
        if a["p"].startswith("Service ") or cat_of(a) != "vswr":
            continue
        m = re.search(r"FieldReplaceableUnit=(" + RADIO_RE + r"),RfPort=(\w)", a["x"])
        if not m:
            continue
        v = re.search(r"VSWR ([\d.]+|inf)", a["x"])
        pid = re.search(r"P:(\d+)->([\d,]+)", a["x"])
        rows.append({"fru": m.group(1), "port": m.group(2), "vswr": v.group(1) if v else "", "t": a["t"],
                     "sec": set(pid.group(2).split(",")) if pid else set()})
    if len({r["fru"] for r in rows}) < 2:
        return []
    from datetime import datetime
    try:
        ts = [datetime.strptime(r["t"], "%Y-%m-%d %H:%M:%S") for r in rows]
    except ValueError:
        return []
    if (max(ts) - min(ts)).total_seconds() > 600:
        return []
    # sector of each radio: the cells its alarm is primary for (P:x->y / S:y->x) ; else all Service cells must be one sector
    cell_of = {}
    for a in al:
        m = re.search(r"S:(\d+)->", a["x"])
        if a["p"].startswith("Service ") and m:
            cell_of[m.group(1)] = a["x"].split(" ")[0]
    secs = set()
    for r in rows:
        ss = {re.search(r"_S0*(\d+)$", cell_of.get(i, "")) for i in r["sec"]}
        ss = {x.group(1) for x in ss if x}
        secs |= ss or {"?"}
    if "?" in secs:
        cells = {re.search(r"_S0*(\d+)$", a["x"].split(" ")[0]) for a in al if a["p"].startswith("Service ")}
        cells = {x.group(1) for x in cells if x}
        secs = cells if cells else ({"port:" + r["port"] for r in rows} if (max(ts) - min(ts)).total_seconds() <= 120 else {"?", "x"})
    if len(secs) != 1:
        return []
    sec = secs.pop()
    seen, out = set(), []
    for r in rows:
        if r["fru"] not in seen:
            seen.add(r["fru"])
            out.append({"fru": r["fru"], "port": r["port"], "vswr": r["vswr"], "sector": "" if sec.startswith("port:") else sec})
    return out


BB_BOARD = re.compile(r"^(BB|Baseband|DU[SL]|RANP)", re.I)


def _bb_unit(text, sdi):
    """The sdi unit of the baseband an alarm text names (FieldReplaceableUnit=<digit> whose board is BBxxxx), or None."""
    m = re.search(r"FieldReplaceableUnit=(\d+)\b", str(text or ""))
    if not m:
        if re.search(r'"PN":"Baseband', str(text or "")):
            return next((u for u in (sdi or {}).get("units") or [] if BB_BOARD.match(u.get("board", ""))), {"board": "Baseband"})
        return None
    for u in (sdi or {}).get("units") or []:
        if u.get("fru") == m.group(1) and BB_BOARD.match(u.get("board", "")):
            return u
    return {"board": "Baseband"} if re.search(r"Baseband|BB\d", str(text)) else None


def _normal_from_sdi(al, sdi):
    """What sdi measured as working (rule result; Claude may replace it)."""
    if not sdi or not sdi.get("ok"):
        return []
    out = []
    t = sdi.get("total") or {}
    if t.get("links") and not t.get("nok"):
        out.append("สาย Fiber (CPRI)")
    faulty = _fault(al, sdi)[0]
    bad_links = {l.get("rru") for l in sdi.get("nok") or []}
    names = {u["fru"] for u in _unit_info(al, sdi)
             if str(u.get("fault", "")).upper() == "OFF" and u["fru"] != faulty and u["fru"] not in bad_links}
    out += sorted(names)[:2]
    return out[:3]


def _unit_info(al, sdi, extra=""):
    """Model / product number / serial of the radio the root-cause alarm names, from sdi (or the alarm's own PN/SN)."""
    frus = []
    for a in al:
        m = re.search(r"(?:FieldReplaceableUnit|AuxPlugInUnit)=(" + RADIO_RE + r"|\d+)", a["x"])
        if m and m.group(1) not in frus and not a["p"].startswith("Service "):
            frus.append(m.group(1))
    if extra and extra != "BB" and extra not in frus:
        frus.insert(0, extra)          # the radio that drives a faulty RET (not named by the alarm itself)
    for l in (sdi or {}).get("nok", []) or []:
        if l.get("rru") and l["rru"] not in frus:
            frus.append(l["rru"])
    units = {u["fru"]: u for u in (sdi or {}).get("units", []) or []}
    out = []
    for f in frus[:3]:
        u = units.get(f)
        if u:
            if f.isdigit() and BB_BOARD.match(u.get("board", "")):
                f = "BB"              # FieldReplaceableUnit=1 is the baseband: never show a bare "1"
            out.append({"fru": f, "model": re.sub(r"\*$", "", u.get("board", "")), "pn": u.get("pn", ""), "sn": u.get("sn", ""), "fault": u.get("fault", "")})
    return out


CELL_MO_RE = re.compile(r"^(?:EUtranCellFDD|EUtranCellTDD|NRCellDU|NRCellCU)=")
BB_EV_RE = re.compile(r"Too many restarts|fault-marked|Loading was rejected", re.I)


def _is_bb_mo(mo):
    """The baseband / DU itself (Subrack=1,Slot=1,PlugInUnit=1 or FieldReplaceableUnit=1), not a radio."""
    mo = str(mo or "")
    return bool(re.search(r"Slot=\d+,PlugInUnit=\d+|FieldReplaceableUnit=\d+\b", mo)) and not re.search(r"AuxPlugInUnit|RRU|ARU|AAS|IRU", mo)


def _ts(t):
    from datetime import datetime
    try:
        return datetime.strptime(str(t)[:19], "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None


def _bb_restart(lga_text, al):
    """DU restart loop that keeps the cells from coming up: lga shows 'Too many restarts. PIU fault-marked'
    (or SW loading rejected) on the baseband and Resource Activation Timeout on cells within 30 min after.
    -> list of episodes [{t, p, x}] (lga time, already Thai time), [] when not this pattern."""
    if not any(a["p"] == "Resource Activation Timeout" for a in al):
        return []
    ev = AX.lga_events(lga_text)
    bb = [e for e in ev if not e[1] and _is_bb_mo(e[3]) and BB_EV_RE.search(e[4])]
    rat = [_ts(e[0]) for e in ev if not e[1] and e[2] == "Resource Activation Timeout"]
    rat = [t for t in rat if t]
    out, seen = [], set()
    for ts, _c, p, mo, full in bb:
        t = _ts(ts)
        if not t or not any(0 <= (r - t).total_seconds() <= 1800 for r in rat):
            continue
        k = ts[:15]                       # one episode per 10 minutes (PIU + SW Download Failure come together)
        if k in seen:
            continue
        seen.add(k)
        out.append({"t": ts, "p": p, "x": re.sub(r"^.*?\(", "", full).rstrip(")")[:80]})
    return out


def _rat_cause(lga_text, al, sdi):
    """Cell stuck in Resource Activation Timeout after a link / radio alarm that has already cleared
    (e.g. Link Degraded on a cascade RiLink 15 min before): that alarm is the cause, not Config.
    -> {cat, t, p, x, ril, rru, mins} or None."""
    if not any(a["p"] == "Resource Activation Timeout" for a in al):
        return None
    ev = AX.lga_events(lga_text)
    rat = sorted(t for t in (_ts(e[0]) for e in ev if not e[1] and e[2] == "Resource Activation Timeout") if t)
    best = None
    for ts, clr, p, mo, full in ev:
        t = _ts(ts)
        if clr or not t:
            continue
        m = re.match(r"(.*\S)\s+((?:RiLink|FieldReplaceableUnit|AuxPlugInUnit)=\S+)$", p)
        if m:
            p, mo = m.group(1), m.group(2)
        k = cat_of({"p": p, "x": mo + " " + full})
        if k not in ("cpri", "ber", "hw", "pwr", "bat"):
            continue
        after = [r for r in rat if 0 <= (r - t).total_seconds() <= 1800]
        if after and (best is None or t > best[0]):
            best = (t, ts, k, p, full, int((after[0] - t).total_seconds() // 60))
    if not best:
        return None
    t, ts, k, p, full, mins = best
    ril = (re.search(r"RiLink=(\w+)", full) or re.search(r"RiLink=(\w+)", p) or [None, ""])[1]
    link = next((l for l in (sdi or {}).get("links") or [] if l.get("ril") == ril), {}) if ril else {}
    near = re.search(r"Near end port:FieldReplaceableUnit=([\w-]+),RiPort=(\w+)", full)
    return {"cat": k, "t": ts, "p": p, "x": re.sub(r"\s+", " ", full)[:200], "ril": ril, "rru": link.get("rru", ""),
            "near": (near.group(1) + " " + near.group(2)) if near else "", "len": link.get("len", ""), "mins": mins}


def _bb_board(sdi_text, sdi):
    """Model / PN / SN / date of the baseband (BB6630, DUS3102 ...) from sdi."""
    for u in (sdi or {}).get("units") or []:
        if BB_BOARD.match(u.get("board", "")):
            return {"model": u.get("board", ""), "pn": u.get("pn", ""), "sn": u.get("sn", ""), "date": ""}
    m = re.search(r";\s*((?:DU[SL]|BB|RANP)\w*)\s*;[^\n]*?;\s*(KDU[\w/]+)\s*;\s*(\S+)\s*;\s*(\S+)\s*;\s*(\d{8})", str(sdi_text or ""))
    if m:
        return {"model": m.group(1), "pn": m.group(2), "sn": m.group(4), "date": m.group(5)}
    return {"model": "Baseband", "pn": "", "sn": "", "date": ""}


PRE_RE = re.compile(r"Linearization|HW (?:Partial )?Fault|SW Error|Unit Restart|Resource Configuration Failure")


def _precursor(lga_text, fu, al):
    """Other alarms on the same radio in the 3 days before (e.g. Linearization Disturbance before a SW Error):
    the radio was already going bad, so the team should bring a spare on the first trip."""
    if not fu or fu == "BB" or fu == "Combiner":
        return []
    now = {a["p"] for a in al if ("=" + fu) in a["x"]}
    g = OrderedDict()
    for ts, clr, p, mo, full in AX.lga_events(lga_text):
        m = re.match(r"(.*\S)\s+((?:FieldReplaceableUnit|AuxPlugInUnit)=\S+)$", p)
        if m:                     # long problem names leave only one space before the MO in lga
            p, mo = m.group(1), m.group(2)
        if clr or p in now or not PRE_RE.search(p) or re.search(r"Power", p) or not re.search(r"(?:FieldReplaceableUnit|AuxPlugInUnit)=" + re.escape(fu) + r"\b", mo):
            continue
        det = re.search(r"\[\s*([^\]]+?)\s*\]", full)
        k = (p, det.group(1) if det else "")
        x = g.setdefault(k, {"p": p, "x": k[1], "n": 0, "first": ts})
        x["n"] += 1
    return [dict(v, first=_th_time(v["first"], True)) for v in g.values() if v["n"] >= 2][:3]


def diagnose(row):
    alt = row.get("AMOS alt Output")
    al = parse_alarms(alt)
    local = _alt_local(alt)
    node, site = row.get("Node", ""), str(row.get("Site", "")).strip().upper()
    lga = AX.lga_summary(row.get("AMOS lga Output"), node, site.split(" ")[0], alt)
    sdi = AX.sdi_summary(row.get("AMOS sdi Output"), node, site.split(" ")[0], alt)
    cats = OrderedDict()
    locked = set(sdi.get("locked") or [])
    for a in al:
        k = cat_of(a)
        m = re.match(r"RiLink=(\w+)", a["x"])
        if k == "cpri" and m and m.group(1) in locked:
            continue          # Link Failure to a radio whose cells are locked: not a fault
        if k:
            cats.setdefault(k, []).append(a)
    ks = sorted(cats, key=lambda k: CAT[k][2])
    prim = ks[0] if ks else None
    rat_cells = {a["x"].split(" ")[0] for a in al if a["p"] == "Resource Activation Timeout" and CELL_MO_RE.match(a["x"])}
    cells = sorted({a["x"].split(" ")[0] for a in al if a["p"].startswith("Service ")} | rat_cells)
    bbr = _bb_restart(row.get("AMOS lga Output"), al) if lga.get("ok") and prim in ("cfg", "oth", None) else []
    if bbr:
        cats = OrderedDict([("hw", [])] + [(k, v) for k, v in cats.items() if k != "hw"])
        ks = ["hw"] + [k for k in ks if k != "hw"]
        prim = "hw"
    rc = _rat_cause(row.get("AMOS lga Output"), al, sdi) if not bbr and rat_cells and lga.get("ok") and prim in ("cfg", "oth", "x2", None) else None
    if rc:
        cats = OrderedDict([(rc["cat"], [])] + [(k, v) for k, v in cats.items() if k != rc["cat"]])
        ks = [rc["cat"]] + [k for k in ks if k != rc["cat"]]
        prim = rc["cat"]
    pct, why = _conf(prim, ks, al, row.get("Node"))
    conf = _level(pct)
    steps, parts = PLAYBOOK.get(prim or "oth", ([], []))
    steps = [list(x) for x in steps]
    pa = (cats.get(prim) or [None])[0] if prim else None
    tech = (pa["p"] + " · " + re.split(r" \(", pa["x"], 1)[0][:60]) if pa else ""
    parts = [list(p) for p in parts]
    units = _hw_units(al) if prim == "hw" else []
    for u in units:
        parts.insert(0, ["r", (u["unit"] + " · " if u["unit"] else "") + u["pn"], "PNR " + u["pnr"] + " · ตัวเดิม SN " + u["sn"]])
    # fingerprint = what decides the cause: alarms other than X2/Xn (no times, no neighbour ids) + the cells hit.
    # A new X2 alarm or a re-run of AMOS with the same faults does not make Claude read the ticket again.
    sig = sorted({a["p"] + "|" + re.sub(r"\s*AI:.*$", "", a["x"])[:90] for a in al if cat_of(a) != "x2" and not a["p"].startswith("Service ")})
    shared = _shared_vswr(al) if prim == "vswr" else []
    base_key = PROMPT_VER + "|" + "|".join(sig) + "|" + ",".join(cells) + ("|shared" if shared else "") + ("|bbrestart" if bbr else "") + ("|ratcause:" + rc["p"] if rc else "")
    # lga only by which root-cause alarms happened, not how often: a flapping alarm counting up does not re-read the ticket
    alarms_key = base_key + "|lga:" + str(lga.get("sig2", lga.get("sig"))) + "|sdi:" + str(sdi.get("sig"))
    old_key = base_key + "|lga:" + str(lga.get("sig")) + "|sdi:" + str(sdi.get("sig"))     # 08/12 formula, to reuse paid results
    warn = [x for x in (("lga: " + lga["warn"]) if lga.get("warn") else "", ("sdi: " + sdi["warn"]) if sdi.get("warn") else "") if x]
    if sdi.get("coli"):
        warn.append("sdi: บัญชี AMOS ไม่มีสิทธิ์ COLI ค่าแสง SFP / VSWR สด เป็น NA")
    # "since" = the first root-cause alarm; X2 / XnC to neighbour sites and cell alarms only when nothing else exists
    first_t = min((a["t"] for a in al if cat_of(a) not in (None, "x2")),
                  default=min((a["t"] for a in al if not a["p"].startswith("Service ")), default=min((a["t"] for a in al), default="")))
    d = {
        "inc": str(row.get("INC Number", "")).strip(), "sev": row.get("Severity", ""), "status": row.get("Status", ""),
        "owner": row.get("Owner", ""), "site": str(row.get("Site", "")).strip().upper(), "node": row.get("Node", ""),
        "open": row.get("Open Date", ""), "checked": row.get("Timestamp", ""),
        "prim": prim, "cats": ks, "det": {k: _detail(k, al) for k in ks},
        "cells": len(cells), "cell_names": cells, "unav": any(a["p"] == "Service Unavailable" for a in al) or bool(rat_cells),
        "conf": conf, "pct": pct, "why": why, "tech": tech, "title": TITLE[prim or "oth"], "where": "", "where_sub": "",
        "steps": steps, "parts": parts, "units": units,
        "evidence": _evidence(prim, al, local) if prim else [{"t": _th_time(a["t"], local), "s": a["s"], "p": a["p"], "x": a["x"][:260]} for a in al[:8]],
        "tz": "Local" if local else "UTC", "since": _th_time(first_t, local) if first_t else "",
        "lga": {k: lga.get(k) for k in ("ok", "warn", "n", "groups", "more", "first", "span")},
        "sdi": {k: sdi.get(k) for k in ("ok", "warn", "total", "nok", "rf_bad", "alarms", "coli", "errors", "rets", "dots", "locked", "links")},
        "sdi_ai": AX.sdi_for_ai(sdi), "lga_ai": AX.lga_for_ai(lga),
        "units_sdi": _unit_info(al, sdi, _fault(al, sdi)[0]) if prim in RADIO_CATS else [],
        # alarms on a link or an indoor port (the evidence list keeps only the root-cause ones)
        "port_alarms": [{"p": a["p"], "x": a["x"][:120]} for a in al if re.match(r"(RiLink=|FieldReplaceableUnit=IRU-[\w-]+,RdiPort=)", a["x"])][:48],
        "units_all": [{k: u.get(k) for k in ("fru", "board", "pn", "sn", "fault")} for u in (sdi.get("units") or [])][:24],
        "ports_all": sdi.get("ports") or {}, "data_warn": warn, "noc": [], "normal": _normal_from_sdi(al, sdi) if prim in RADIO_CATS else [],
        "fault_ports": (sdi.get("ports") or {}).get(_fault(al, sdi)[0], []) if prim in RADIO_CATS else [],
        "fault_unit": _fault(al, sdi)[0] if prim in RADIO_CATS else "", "fault_port": _fault(al, sdi)[1] if prim in RADIO_CATS else "",
        "n_alarms": len(al), "hash": hashlib.sha1(alarms_key.encode("utf-8")).hexdigest()[:12],
        "hash_old": hashlib.sha1(old_key.encode("utf-8")).hexdigest()[:12],
        "root": any(cat_of(a) not in (None, "x2") for a in al),
        "source": "rules",
        "shared": shared,
    }
    if shared:
        _apply_shared(d)
    if bbr:
        _apply_bb_restart(d, bbr, _bb_board(row.get("AMOS sdi Output"), sdi), al, local)
    elif rc:
        _apply_rat_cause(d, rc, sorted(rat_cells), al, local)
    elif prim == "hw" and d["fault_unit"]:
        d["precursor"] = _precursor(row.get("AMOS lga Output"), d["fault_unit"], al)
        if d["precursor"]:
            pc = d["precursor"][0]
            model = (d["units_sdi"][0].get("model") if d["units_sdi"] else "") or "RRU"
            d["steps"].insert(1, ["เตรียม " + model + " สำรองไปด้วยตั้งแต่รอบแรก",
                                  "ก่อนเสียมี %s ขึ้น %d ครั้ง ตั้งแต่ %s = ตัวเครื่องเริ่มเสื่อม" % (pc["p"], pc["n"], pc["first"])])
    return d


def _apply_rat_cause(d, rc, cells, al, local):
    """The cell did not come back after a link / radio alarm that has since cleared (rule result; Claude may refine)."""
    cell = re.sub(r"^[A-Za-z]+=", "", cells[0]) if cells else "เซลล์"
    k, ril, rru = rc["cat"], rc["ril"], rc["rru"]
    link_txt = ("RiLink %s (%s → %s%s)" % (ril, rc["near"] or "DU", rru or "?", (" · " + rc["len"]) if rc["len"] else "")) if ril else ""
    if k in ("ber", "cpri") and ril:
        title = "Fiber (CPRI) %s → %s มีปัญหา · เซลล์เปิดไม่ขึ้น" % ((rc["near"].split(" ")[0] if rc["near"] else "DU"), rru or "RRU")
    else:
        title = TITLE[k] + " · เซลล์เปิดไม่ขึ้น"
    steps = [["NOC สั่ง Lock/Unlock " + cell + " ให้เซลล์กลับมา", "%s หายแล้ว แต่เซลล์ค้าง Resource Activation Timeout" % rc["p"]]]
    steps += [list(x) for x in PLAYBOOK[k][0]][:3]
    if k in ("ber", "cpri") and rc["near"]:
        ends = "%s และ %s" % (rc["near"], rru or "RRU ปลายทาง")
        steps = [[x[0].replace("ทั้ง 2 ฝั่ง (BB และ RRU)", "ทั้ง 2 ฝั่ง (" + ends + ")").replace("ที่ RiPort ที่ระบุ", "ที่ " + ends), x[1]] for x in steps]
    d.update({
        "title": title[:60], "tech": (rc["p"] + " · " + link_txt)[:80] if link_txt else rc["p"],
        "pct": 75, "conf": _level(75),
        "why": "%s ขึ้นก่อนเซลล์ Resource Activation Timeout %d นาที (+) · alarm หายแล้วตอนรัน alt ยืนยันจาก lga อย่างเดียว (−)" % (rc["p"], rc["mins"]),
        "fault_unit": rru or d.get("fault_unit", ""), "fault_port": "",
        "where_sub": link_txt[:45],
        "steps": steps,
        "rat_cause": {"t": _th_time(rc["t"], True), "p": rc["p"], "ril": ril, "mins": rc["mins"], "link": link_txt},
        "since": _th_time(rc["t"], True),
        "evidence": [{"t": _th_time(rc["t"], True), "s": "m", "p": rc["p"], "x": rc["x"] + " · lga (หายแล้ว)"}]
                    + [{"t": _th_time(a["t"], local), "s": a["s"], "p": a["p"], "x": a["x"][:260]} for a in al if a["p"] == "Resource Activation Timeout"][:5],
        "normal": [x for x in d.get("normal") or [] if not (k in ("ber", "cpri") and "Fiber" in x)],
        "port_alarms": ([{"p": rc["p"], "x": (rc["x"] if rc["x"].startswith("RiLink=") else "RiLink=" + ril + " " + rc["x"])[:120]}] if ril else []) + (d.get("port_alarms") or []),
    })


def _apply_bb_restart(d, bbr, bb, al, local):
    """Resource Activation Timeout on the cells because the DU keeps restarting (rule result; Claude may refine)."""
    n = len(bbr)
    model = bb.get("model") or "Baseband"
    d.update({
        "title": "Baseband %s รีสตาร์ทวน · เซลล์เปิดไม่ขึ้น" % model,
        "tech": "Plug-In Unit General Problem · Too many restarts. PIU fault-marked",
        "pct": 85, "conf": _level(85),
        "why": "DU fault-marked %d รอบ แล้วเซลล์ Resource Activation Timeout ตามภายในไม่กี่นาที (+) · alarm DU หายแล้วตอนรัน alt (−)" % n,
        "fault_unit": "BB", "fault_port": "", "fault_ports": [], "where_sub": "Baseband " + model,
        "units_sdi": [{"fru": "BB", "model": model, "pn": bb.get("pn", ""), "sn": bb.get("sn", ""), "fault": ""}],
        "steps": [["NOC สั่ง Restart DU ระยะไกล แล้วดูเซลล์ภายใน 10 นาที", "Resource Activation Timeout = DU บูตไม่สำเร็จ"],
                  ["ถ้า fault-mark ซ้ำเป็นรอบที่ %d ส่งทีมเปลี่ยน %s" % (n + 1, model), "PIU fault-marked = DU รีสตาร์ทเกินที่ระบบยอม"],
                  ["ขึ้นไซต์เช็คไฟ DC เข้า DU และอุณหภูมิตู้ก่อนเปลี่ยน", "ไฟ DC ไม่นิ่งทำให้ DU รีสตาร์ทวนได้"],
                  ["ให้ NOC ยืนยันทุกเซลล์ Enabled หลังเปลี่ยน", ""]],
        "parts": [["r", model + (" · " + bb["pn"] if bb.get("pn") else ""), ("ตัวเดิม SN " + bb["sn"] if bb.get("sn") else "") + (" · ผลิต " + bb["date"][:4] if bb.get("date") else "")],
                  ["c", "สาย DC + ขั้วต่อสำรอง", ""], ["t", "มัลติมิเตอร์ DC", ""]],
        "bb_restart": [{"t": _th_time(e["t"], True), "x": e["x"]} for e in bbr],
        "since": _th_time(bbr[-1]["t"], True),
        "evidence": [{"t": _th_time(e["t"], True), "s": "M", "p": e["p"], "x": "Subrack=1,Slot=1,PlugInUnit=1 (" + e["x"] + ") · lga"} for e in bbr[-3:]]
                    + [{"t": _th_time(a["t"], local), "s": a["s"], "p": a["p"], "x": a["x"][:260]} for a in al if a["p"] == "Resource Activation Timeout"][:5],
        "normal": [x for x in ("ไฟ", "RRU ทุกตัว") if x],
    })


def _apply_shared(d):
    """Card fields for VSWR on several radios of one sector: the shared combiner / diplexer, not one radio's jumper."""
    sh = d["shared"]
    names = " + ".join(x["fru"] + " " + x["port"] for x in sh)
    sec = sh[0].get("sector")
    d.update({"title": SHARED_TITLE, "fault_unit": "Combiner", "fault_port": "",
              "where_sub": ("Sector " + sec + " · " if sec else "") + names,
              "tech": "VSWR Over Threshold · " + " / ".join(x["fru"] + " " + x["port"] + " VSWR " + x["vswr"] for x in sh)[:90],
              "steps": [list(x) for x in SHARED_PLAY[0]], "parts": [list(x) for x in SHARED_PLAY[1]],
              "normal": [x["fru"] + " ตัวเครื่อง" for x in sh][:3]})
    units = {u.get("fru"): u for u in d.get("units_all") or []}
    d["units_sdi"] = [{"fru": x["fru"], "model": re.sub(r"\*$", "", units.get(x["fru"], {}).get("board", "")), "pn": units.get(x["fru"], {}).get("pn", ""),
                       "sn": units.get(x["fru"], {}).get("sn", ""), "fault": units.get(x["fru"], {}).get("fault", "")} for x in sh]
    d["why"] = "VSWR สูง " + str(len(sh)) + " RRU ต่างตัว เซกเตอร์เดียวกัน เกิดในไม่กี่นาที (+) · RRU ตัวเครื่อง FAULT OFF (+) · ต้องวัดแยกช่วงก่อนเปลี่ยน (−)"
    d["pct"] = 85
    d["conf"] = _level(d["pct"])


_ws_cache = {}      # worksheet handles: opening a sheet + finding a tab costs 2 read requests each time


def _ws(gs_client, key, tab, maker=None):
    """Cached worksheet handle (30 min). Google allows 60 read requests a minute for the whole dashboard."""
    k = (key, tab)
    hit = _ws_cache.get(k)
    if hit and time.time() - hit[1] < 1800:
        return hit[0]
    sh = _retry_429(lambda: gs_client.open_by_key(key))
    try:
        ws = _retry_429(lambda: sh.worksheet(tab))
    except Exception:
        if not maker:
            raise
        ws = maker(sh)
    _ws_cache[k] = (ws, time.time())
    return ws


def _retry_429(fn, tries=3):
    """Run a Sheets call; on a quota error (429) wait and try again instead of failing the whole page."""
    for i in range(tries):
        try:
            return fn()
        except Exception as e:
            if "429" not in str(e) or i == tries - 1:
                raise
            time.sleep(20 * (i + 1))


def _read(gs_client):
    ws = _ws(gs_client, AMOS_SHEET_ID, AMOS_TAB)
    vals = _retry_429(ws.get_all_values)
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
            _raw.update(rows=latest, ts=time.time())     # the alarm text Claude gets: same read, no second request
    try:
        ai = _ai_rows(gs_client)
    except Exception:
        ai = {}            # page still shows the rule results; automatic rounds stop on their own read of the tab
    out = {}
    for inc, d in data.items():
        a = _ai_for(d, ai)
        out[inc] = _merge(d, a) if a else d
    return out


# ---------------------------------------------------------------------------
# Claude layer
# ---------------------------------------------------------------------------
PROMPT = """คุณคือวิศวกร NOC ของ BBTEC ที่สรุป Alarm Ericsson จาก AMOS ให้ทีมภาคสนาม NOR1/NOR2 อ่านจบใน 10 วินาที

อินพุต: JSON ของ 1 Ticket
- alarms = alarm ที่ค้างอยู่ตอนนี้ (AMOS alt) {time_th (เวลาไทย = เวลาที่ alarm เริ่ม), sev(M=Major m=minor w=warning), problem, text}
- lga_3days = ประวัติ alarm 3 วัน ย่อเป็นกลุ่ม "problem | MO | ขึ้น n หาย n | ครั้งแรก→ล่าสุด | ยังค้าง/หายแล้ว · FLAP" และ first_events (ลำดับที่เกิดก่อน)
- sdi = ผลตรวจเจาะลึก ณ ตอนนี้: cpri_total, nok_links (ค่าแสง/loss/ระยะ), rf_branches_not_ok (พอร์ต RF ที่ไม่ทำงาน), radios (รุ่น/PN/SN/FAULT), alarms_tied_to_links
- available=false หรือมี note = ไม่มีข้อมูลส่วนนั้น ห้ามเดา · ค่า NA เพราะไม่มีสิทธิ์ COLI ไม่ได้แปลว่าเสีย

ใช้ 3 แหล่งร่วมกัน:
- alarms บอกว่าตอนนี้เสียอะไร
- lga บอกว่าอะไรเกิดก่อน และเสียถาวร (ค้างตลอด) หรือเป็นๆ หายๆ (FLAP) · alarm ที่เกิดก่อนและทำให้อย่างอื่นล่มตามคือต้นเหตุ
- sdi บอกว่าอะไร "ปกติ" (เช่น CPRI Up BER 0, Radio FAULT=OFF) ใช้ตัดตัวเลือกผิดออก และบอกจุดเสียที่วัดได้ (NOK link, RF port)

วิธีอ่าน:
1. อ่านโค้ด P:x->y / S:y->x ใน text ก่อน: Ericsson ยืนยันเองว่า alarm x เป็นต้นเหตุของ y
2. ต้นเหตุหลัก 1 ข้อ ตามลำดับ: ไฟฟ้า > แบต/Rectifier > RiLink/CPRI ขาด > Link Degraded(BER/SFP) > Radio/RRU HW Fault > VSWR > RX Imbalance > RET/ANU > Sync > Door/Smoke > Fan > Config > X2/Xn
3. Service Degraded/Unavailable ที่เป็น secondary คือผลกระทบ ไม่ใช่ต้นเหตุ
4. External Alarm อ่านข้อความในวงเล็บ ถ้าขึ้นพร้อมกันหลายพอร์ตในวินาทีเดียว = สงสัยกล่อง Alarm/Controller
5. มีแต่ X2/Xn = ปัญหาอยู่ที่ Transmission หรือไซต์ข้างเคียง
6. เซลล์ที่ล่มเป็นชื่อไซต์อื่น = ต้องไปไซต์นั้น (บอกใน where)
7. VSWR inf / ReturnLoss 0 dB = สายหลุดหรือขาด · VSWR > 3 = เสีย
8. ห้ามเดาสิ่งที่ไม่มีใน alarm · PN/SN/PNR ของ Radio ใส่ใน note ของอะไหล่เมื่อมีเท่านั้น

9. รหัสไซต์จริงอยู่ในช่อง site ของอินพุต (เช่น CMIA011) · ชื่ออย่าง CMIA011T_2NB01 / CMIA011E_2NB01_S01 คือชื่อ Node/เซลล์ ไม่ใช่ไซต์ ห้ามเขียนเป็นไซต์
10. ถ้ามีโค้ด P/S ต้องเลือกต้นเหตุตาม alarm ที่เป็น P เท่านั้น ห้ามเลือกต้นเหตุที่ขัดกับโค้ดนี้

ตัวอย่างใบยากที่ NOC ตรวจแล้ว:
- External Alarm ขึ้นพร้อมกันทุกพอร์ตในวินาทีเดียว (Main AC + Smoke + Battery Stolen + Controller Failure) → ไม่ใช่ไฟดับจริง สงสัยกล่อง Alarm/Controller หรือสาย Alarm หลุด · cause_key=pwr · confidence 30 · ให้ NOC โทรถามหน้างานก่อน
- Input Power Failure ที่ RRU-3 และ RRU-4 พร้อมกัน แต่เซลล์ที่ล่มชื่อไซต์อื่น (เช่น MHS6221 บน Node MHS6217) → RRU อยู่ที่ไซต์ MHS6221 · where ต้องเป็นไซต์ MHS6221 · ต้นเหตุคือแหล่งจ่ายไฟร่วม ไม่ใช่ RRU เสียทั้ง 2 ตัว
- HW Partial Fault ที่ RRU-5 และ VSWR inf ที่ RRU-5 พอร์ต A พร้อมกัน → เช็คสาย Jumper ก่อนเปลี่ยน RRU (สายหลุดทำให้ Radio ทำงานไม่ครบได้) · confidence 60–70
- VSWR Over Threshold ที่ RRU 2 ตัวขึ้นไป (คนละย่าน เช่น 900 กับ 700) เซกเตอร์เดียวกัน เกิดห่างกันไม่กี่นาที (อินพุตมี vswr_shared) → ต้นเหตุคืออุปกรณ์ที่ใช้ร่วมหลัง RRU: Combiner/Diplexer หรือสายหลัก/Antenna ไม่ใช่ Jumper ของ RRU ตัวเดียว · cause_key=vswr · fault_unit="Combiner" fault_port="" · title บอก Combiner/Diplexer · confidence 75–85 · ให้วัด VSWR/DTF แยกช่วงก่อนเปลี่ยน
- alt มีแค่ Resource Activation Timeout ที่เซลล์ แต่ lga มี Plug-In Unit General Problem "Too many restarts. PIU fault-marked" (หรือ SW Download Failure "Loading was rejected") ที่ Slot=1,PlugInUnit=1 ก่อนหน้าไม่กี่นาที → DU/Baseband รีสตาร์ทวน เซลล์จึงเปิดไม่ขึ้น (เซลล์ล่มจริง) · ไม่ใช่ Config · cause_key=hw · fault_unit="BB" · ให้ Restart DU ระยะไกลก่อน ถ้า fault-mark ซ้ำให้เปลี่ยน DU · confidence 80–88
- alt มีแค่ Resource Activation Timeout ที่เซลล์ และ lga มี Link Degraded / Link Failure / HW alarm ที่ RiLink หรือ Radio ของเซลล์นั้นก่อนหน้าไม่เกิน 30 นาที (แม้หายแล้ว) → เซลล์เปิดไม่ขึ้นหลังลิงก์/Radio มีปัญหา · ไม่ใช่ Config · cause_key ตาม alarm นั้น (Link Degraded=ber) · fault_unit = RRU ปลายลิงก์ · ให้ NOC Lock/Unlock เซลล์ก่อน ถ้า BER กลับมาให้ทีมเช็ค SFP/Fiber ของลิงก์นั้น · confidence 70–80
- Radio มี SW Error / HW Fault ตอนนี้ และ lga มี Linearization Disturbance หรือ alarm HW อื่นที่ Radio ตัวเดียวกันขึ้นซ้ำก่อนหน้า → ตัวเครื่องเริ่มเสื่อม ให้ parts ใส่ Radio สำรอง kind "c" ตั้งแต่รอบแรก
- alarm ที่เลือกเป็นต้นเหตุเกิดหลังเปิด Ticket หลายชั่วโมง/หลายวัน และเซลล์ที่ล่มเกิดก่อนนั้น → อาจไม่ใช่ต้นเหตุของ Ticket นี้ · confidence < 50

วิธีเขียน (สำคัญมาก):
- ชื่อ alarm ให้คงภาษาอังกฤษตามต้นฉบับ (เช่น VSWR Over Threshold, Link Failure) ห้ามแปล
- ใช้คำว่า Normal แทนคำว่า "ปกติ"
- title: ภาษาคนที่ช่างอ่านเข้าใจทันที ไม่เกิน 45 ตัวอักษร ใช้ศัพท์หน้างานได้ เช่น "สาย Fiber (CPRI) จาก DU ไป RRU ขาด", "Radio RRU-4 เสีย ส่งสัญญาณไม่ได้", "ไฟ AC ไซต์ดับ" ห้ามใส่ชื่อ MO เช่น FieldReplaceableUnit=, RiLink=
- tech: บรรทัดศัพท์เทคนิค ไม่เกิน 60 ตัวอักษร รูปแบบ "Specific Problem · MO/พอร์ต · รายละเอียดสั้น" เช่น "Link Failure · RiLink=A Not in operation · Near end RiPort A"
- where: ไม่เกิน 30 ตัวอักษร เช่น "ไซต์ CMIA011"
- where_sub: ไม่เกิน 45 ตัวอักษร จุดในไซต์ เช่น "Baseband RiPort A → RRU Sector 1"
- noc: งานที่ NOC ทำได้จากระยะไกลก่อนส่งทีม สูงสุด 1 ข้อ ไม่เกิน 60 ตัวอักษร หรือ [] (เช่น "ยังไม่ต้องรอ RRU สำรอง · ให้ทีมทดสอบสายก่อน")
- normal: สิ่งที่หลักฐานยืนยันว่า Normal สูงสุด 3 ข้อ ข้อละไม่เกิน 25 ตัวอักษร เช่น "ไฟเข้า RRU", "สาย Fiber (CPRI)", "RRU-5" (ใส่เฉพาะที่มีหลักฐานจาก sdi/lga)
- fault_unit: อุปกรณ์ที่เสีย เช่น "RRU-5" หรือ "" · fault_port: พอร์ตที่เสีย เช่น "A" หรือ ""
- steps = รายการตรวจสอบของทีมหน้างาน (งานหน้างานเท่านั้น ห้ามใส่งาน OSS/Lock/Unlock/License) สูงสุด 4 ข้อ เรียงเช็คก่อนแล้วค่อยเปลี่ยน ข้อสุดท้ายคือถ่ายรูป/แจ้ง NOC เช็ค alarm หาย แต่ละข้อ {"do": คำสั่งสั้น ขึ้นต้นด้วยกริยา ไม่เกิน 55 ตัวอักษร ใช้ศัพท์หน้างานได้ เช่น -48 V, Tx/Rx power, RiPort, OTDR, Site Master, "why": เหตุผล/เกณฑ์ตัดสิน ไม่เกิน 45 ตัวอักษร หรือว่าง}
- parts: สูงสุด 4 รายการ {"kind": "r"=ต้องเปลี่ยน | "c"=เอาไปเผื่อ | "t"=เครื่องมือ, "name": ไม่เกิน 35 ตัวอักษร, "note": PN/SN/เงื่อนไข หรือว่าง} · ถ้าอาจต้องเปลี่ยน Radio ให้ใส่รุ่นจาก sdi (เช่น "RRU4432 B28") kind "c" และ note เงื่อนไข
- confidence_pct: 0-100 ตามเกณฑ์
    90-100 = Ericsson ผูกต้นเหตุ→เซลล์ด้วย P/S + ระบุอุปกรณ์/พอร์ต + ไม่มี alarm อื่นแย่ง
    75-89  = ต้นเหตุชัด แต่ยังต้องแยกชิ้นส่วนที่หน้างาน หรือไม่มีโค้ดผูก
    50-74  = มีหลาย alarm ที่อาจเป็นต้นเหตุ ต้องเช็คก่อนเปลี่ยนอุปกรณ์
    0-49   = ข้อมูลไม่พอ/ผิดปกติ เช่น X2 อย่างเดียว, External Alarm ขึ้นทุกพอร์ต, alarm เกิดหลังเปิด Ticket หลายชั่วโมง
- reason: ทำไมได้ % นี้ ไม่เกิน 120 ตัวอักษร เขียนเป็นข้อสั้นคั่นด้วย " · " ใส่ (+) หรือ (−n) ท้ายแต่ละข้อ

ตอบเป็น JSON เท่านั้น ไม่มีข้อความอื่น:
ตอบเป็น JSON ก้อนเดียวเท่านั้น ห้ามมีข้อความก่อนหรือหลัง ห้ามขึ้นบรรทัดใหม่ภายใน JSON · ทุกช่องให้สั้นที่สุดตามเกณฑ์ (ทั้งก้อนไม่เกิน 1,200 ตัวอักษร)
{"cause_key":"pwr|bat|cpri|ber|hw|vswr|rx|ret|sync|env|fan|cfg|x2|oth","title":"","tech":"","where":"","where_sub":"",
 "fault_unit":"","fault_port":"","normal":[""],"noc":[""],
 "steps":[{"do":"","why":""}],"parts":[{"kind":"r","name":"","note":""}],"confidence_pct":0,"reason":""}"""


def ai_enabled():
    return bool(os.environ.get("ANTHROPIC_API_KEY", "").strip())


def _ai_ws(gs_client):
    from realtime_monitor import REALTIME_SHEET_ID

    def make(sh):
        ws = sh.add_worksheet(title=AI_TAB, rows=500, cols=5)
        ws.update(range_name="A1", values=[["inc", "hash", "json", "analyzed_at", "usd"]], value_input_option="RAW")
        return ws
    return _ws(gs_client, REALTIME_SHEET_ID, AI_TAB, make)


def _ai_rows(gs_client):
    """{inc: ai result} from the AMOS_Diagnosis tab (read at most every 5 min)."""
    if not ai_enabled():
        return {}
    with _ai_lock:
        if _ai["rows"] is not None and time.time() - _ai["ts"] < CACHE_TTL:
            return _ai["rows"]
        rows, by_hash = {}, {}
        try:
            for r in _retry_429(_ai_ws(gs_client).get_all_values)[1:]:
                if len(r) >= 3 and r[0] and r[2]:
                    try:
                        j = json.loads(r[2])
                        j["hash"], j["at"] = r[1], r[3] if len(r) > 3 else ""
                        if not j.get("cause_key"):
                            continue          # a cut-off reply saved before 10/12: read that ticket again once
                        rows[r[0].upper()] = j
                        by_hash[r[1]] = j
                    except ValueError:
                        pass
        except Exception:
            log.exception("AMOS AI cache read failed")
            if _ai["rows"] is not None:
                return _ai["rows"]
            # never treat an unreadable tab as "nothing read yet": that would send every ticket to Claude again
            raise
        _ai["rows"], _ai["by_hash"], _ai["ts"] = rows, by_hash, time.time()
        return rows


def _ai_for(d, rows=None):
    """Claude's answer for this ticket's current alarms: its own, or one already paid for with the same alarm set
    (same node + cells, another ticket or an earlier time). None when Claude has not read this alarm set."""
    rows = _ai["rows"] if rows is None else rows
    a = (rows or {}).get(str(d.get("inc", "")).upper())
    if a and a.get("hash") == d["hash"]:
        return a
    bh = _ai.get("by_hash") or {}
    return bh.get(d["hash"]) or bh.get(d.get("hash_old"))


def _remember(inc_hash_res, at):
    """Keep new answers in memory at once (progress + popup) without re-reading the sheet."""
    with _ai_lock:
        rows, bh = dict(_ai["rows"] or {}), dict(_ai.get("by_hash") or {})
        for inc, h, res in inc_hash_res:
            j = dict(res, hash=h, at=at)
            rows[inc.upper()] = j
            bh[h] = j
        _ai["rows"], _ai["by_hash"] = rows, bh


def _ai_fu(rule, ai, key):
    return str((rule.get("fault_unit") if key == "ret" and rule.get("fault_unit") else ai.get("fault_unit")) or rule.get("fault_unit") or "")


def _units_for(rule, ai, key):
    """Model / PN / SN of the unit Claude points at (it may differ from the rules' choice)."""
    fu = _ai_fu(rule, ai, key)
    have = list(rule.get("units_sdi") or [])
    if key not in RADIO_CATS or not fu or any(u.get("fru") == fu for u in have):
        return have
    bb = re.match(r"^(BB|Baseband|DU[SL])", fu, re.I)
    for u in rule.get("units_all") or []:
        if u.get("fru") == fu or (bb and BB_BOARD.match(u.get("board", ""))):
            return [{"fru": "BB" if bb else fu, "model": re.sub(r"\*$", "", u.get("board", "")), "pn": u.get("pn", ""),
                     "sn": u.get("sn", ""), "fault": u.get("fault", "")}] + have
    return have


def _ports_for(rule, ai, key):
    fu = _ai_fu(rule, ai, key)
    return (rule.get("ports_all") or {}).get(fu) or rule.get("fault_ports") or []


def _merge(rule, ai):
    d = dict(rule)
    key = ai.get("cause_key") if ai.get("cause_key") in CAT else rule["prim"]
    if rule.get("rat_cause") and key in ("cfg", "oth", "x2"):
        return dict(rule, source="rules", ai_at=ai.get("at", ""))      # lga shows the link/radio alarm just before the timeout
    if rule.get("bb_restart") and key != "hw":
        return dict(rule, source="rules", ai_at=ai.get("at", ""))      # lga shows the DU restart loop: Claude reading only alt as Config is wrong
    try:
        pct = max(0, min(100, int(round(float(ai.get("confidence_pct")))))) 
    except (TypeError, ValueError):
        pct = rule["pct"]
    agree = key == rule["prim"]
    why = str(ai.get("reason") or rule["why"])
    if not agree and pct > 70:
        pct = 70
        why += " · กฎอ่านเป็น " + CAT[rule["prim"] or "oth"][1] + " (−) รอ NOC ดู"
    steps = []
    for x in (ai.get("steps") or [])[:5]:
        if isinstance(x, dict) and x.get("do"):
            steps.append([str(x["do"]), str(x.get("why") or "")])
        elif isinstance(x, str):
            steps.append([x, ""])
    parts = [[p.get("kind", "c"), p.get("name", ""), p.get("note", "")] for p in (ai.get("parts") or []) if isinstance(p, dict) and p.get("name")]
    d.update({
        "source": "ai", "ai_at": ai.get("at", ""), "prim": key, "pct": pct, "conf": _level(pct), "agree": agree, "rule_prim": rule["prim"],
        "title": str(ai.get("title") or ai.get("cause_th") or rule["title"]), "tech": str(ai.get("tech") or rule["tech"]),
        "where": str(ai.get("where") or ""), "where_sub": str(ai.get("where_sub") or ""), "why": why,
        "steps": steps or rule["steps"], "parts": parts[:6] or rule["parts"],
        "noc": [str(x)[:90] for x in (ai.get("noc") or []) if x][:2],
        "normal": [str(x)[:30] for x in (ai.get("normal") or []) if x][:3] or rule.get("normal") or [],
        # RET: the driving radio comes from the sdi RET table (the alarm does not name it); trust that over Claude's guess
        "fault_unit": str((rule.get("fault_unit") if key == "ret" and rule.get("fault_unit") else ai.get("fault_unit")) or rule.get("fault_unit") or "")[:20],
        "fault_port": str((rule.get("fault_port") if key == "ret" and rule.get("fault_unit") else ai.get("fault_port")) or rule.get("fault_port") or "")[:6],
        "units_sdi": _units_for(rule, ai, key),
        "fault_ports": _ports_for(rule, ai, key),
    })
    if rule.get("shared") and key == "vswr":
        keep = {k: rule[k] for k in ("fault_unit", "fault_port", "units_sdi", "where_sub")}
        if not re.search(r"Combiner|Diplexer|คอมไบ|ร่วม", d["title"], re.I):
            keep["title"] = rule["title"]
        d.update(keep)
    if rule.get("bb_restart"):
        d.update({k: rule[k] for k in ("fault_unit", "fault_port", "units_sdi", "fault_ports")})
    if key not in d["cats"]:
        d["cats"] = [key] + d["cats"]
        d["det"] = dict(d["det"], **{key: []})
    return d


def _payload(gs_client, d):
    def th_open(s):
        m = re.match(r"(\d{1,2})/(\d{1,2})/(\d{4}) (\d{1,2}:\d{2})", str(s or ""))
        return "%s/%s %s" % (m.group(1).zfill(2), m.group(2).zfill(2), m.group(4)) if m else str(s or "")
    local = d.get("tz") == "Local"
    return {"inc": d["inc"], "severity": d["sev"], "site": d.get("site") or site_of(d["node"]), "node": d["node"], "open_date_th": th_open(d["open"]),
            "alarms": [{"time_th": _th_time(a["t"], local), "sev": a["s"], "problem": a["p"], "text": a["x"]}
                       for a in parse_alarms(_raw_text(gs_client, d["inc"]))],
            "lga_3days": d.get("lga_ai") or {"available": False},
            "sdi": d.get("sdi_ai") or {"available": False},
            **({"vswr_shared": d["shared"]} if d.get("shared") else {})}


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
        "max_tokens": int(os.environ.get("AMOS_AI_MAX_TOKENS", "3000") or 3000),
        "system": [{"type": "text", "text": PROMPT, "cache_control": {"type": "ephemeral"}}],   # same for every ticket -> cached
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
    usd = (u.get("input_tokens", 0) * AI_PRICE_IN + u.get("output_tokens", 0) * AI_PRICE_OUT
           + (u.get("cache_creation_input_tokens") or 0) * AI_PRICE_IN * 1.25 + (u.get("cache_read_input_tokens") or 0) * AI_PRICE_IN * 0.1) / 1e6
    text = "".join(b.get("text", "") for b in res.get("content", []) if b.get("type") == "text")
    if res.get("stop_reason") == "max_tokens":
        # cut-off reply: the first complete {...} would be one step, not the answer (seen on 09/12) -> never save it
        raise AIError("คำตอบยาวเกิน max_tokens (out=%s) · ไม่บันทึก" % u.get("output_tokens"), usd)
    j = _parse_json(text)
    if not isinstance(j, dict) or not j.get("cause_key"):
        raise AIError("Claude ไม่ได้ตอบเป็น JSON (stop_reason=%s, blocks=%s, text=%r)" % (
            res.get("stop_reason"), [b.get("type") for b in res.get("content", [])], text[:200]), usd)
    # tokens [input, output, cache write, cache read]: kept in the answer so the AMOS_Diagnosis tab shows whether the
    # prompt cache is used (it only starts when the fixed instructions reach the model's minimum length)
    j["_u"] = [u.get("input_tokens", 0), u.get("output_tokens", 0), u.get("cache_creation_input_tokens") or 0, u.get("cache_read_input_tokens") or 0]
    log.info("AMOS AI tokens in=%s out=%s cache_write=%s cache_read=%s usd=%.5f", *j["_u"], usd)
    return j, usd


def _budget():
    return float(os.environ.get("AMOS_AI_DAILY_USD", "0.30") or 0.30)


def start_background(gs_client):
    """Starts a round now in its own thread (button "▶ เริ่มอ่านตอนนี้"); returns at once."""
    if not ai_enabled():
        return {"started": False, "reason": "ยังไม่ได้ตั้ง ANTHROPIC_API_KEY"}
    if _ai["running"]:
        return {"started": False, "reason": "กำลังอ่านอยู่แล้ว"}
    def go():
        try:
            log.info("AMOS AI batch (manual): %s", run_ai_batch(gs_client, manual=True))
        except Exception:
            log.exception("AMOS AI manual batch failed")
        finally:
            _ai["running"] = False
    _ai["running"] = True
    threading.Thread(target=go, daemon=True).start()
    return {"started": True}


def run_ai_batch(gs_client, max_items=150, manual=False):
    """Background job: send new/changed tickets to Claude until the daily budget is used. Safe to call often."""
    if not ai_enabled():
        return {"enabled": False}
    today = bangkok_now().strftime("%Y-%m-%d")
    if _ai["day"] != today:
        _ai.update(day=today, usd=0.0, calls=0)
    with _lock:
        _cache["ts"] = 0.0          # read the newest AMOS run
    rules = {}
    try:
        load(gs_client)
    except Exception:
        _ai["running"] = False
        raise
    with _lock:
        rules = dict(_cache["data"] or {})
    if not manual and _night():
        return {"enabled": True, "skipped": "night", "sent": 0}
    done = _ai_rows(gs_client)
    todo, alias, young = [], [], 0
    for inc, d in rules.items():
        a = _ai_for(d, done)
        if a:
            if a.get("hash") != d["hash"]:
                alias.append((d, a))      # answer paid for under the old fingerprint / another ticket: file it, no new call
            continue
        if d.get("root", True) and not _failed_today(d["hash"]):   # only X2 / Service alarms stay on the rules
            if _old_enough(d):
                todo.append(d)
            else:
                young += 1
    _write_alias(gs_client, alias)
    _ai["young"] = young
    todo.sort(key=lambda d: (0 if str(d["sev"]).startswith("SA") else 1, not d["unav"]))
    # one Claude call per node + alarm set: other tickets on the same node get the same answer
    by_node = {}
    for d in [dict(x) for x in todo]:      # copies: the cached rule results must not hold the group list
        k = (str(d.get("node", "")).upper(), d["hash"])
        if k in by_node:
            by_node[k]["_same"].append(d)
        else:
            d["_same"] = [d]
            by_node[k] = d
    todo = list(by_node.values())
    ws = None
    sent = fails = 0
    _ai.update(running=True, run_at=time.time(), next_at=time.time() + AI_EVERY_MIN * 60, run_sent=0, run_todo=min(len(todo), max_items))
    try:
        return _batch_loop(gs_client, todo, max_items, ws)
    finally:
        _ai["running"] = False


AI_NIGHT = (22, 7)       # Bangkok hours with no automatic rounds (a card opened at night is still read on demand)


def _night():
    h = bangkok_now().hour
    return h >= AI_NIGHT[0] or h < AI_NIGHT[1]


def _write_alias(gs_client, alias):
    """Re-file answers already paid for under the ticket's current fingerprint (usd 0) so later rounds find them."""
    if not alias:
        return
    at = bangkok_now().strftime("%Y-%m-%d %H:%M")
    out = [[d["inc"], d["hash"], json.dumps({k: v for k, v in a.items() if k not in ("hash", "at")}, ensure_ascii=False), at, 0] for d, a in alias]
    try:
        with _ws_lock:
            _ai_ws(gs_client).append_rows(out, value_input_option="RAW")
    except Exception:
        log.exception("AMOS AI alias write failed")
    _remember([(d["inc"], d["hash"], {k: v for k, v in a.items() if k not in ("hash", "at")}) for d, a in alias], at)


AI_MIN_AGE_H = float(os.environ.get("AMOS_AI_MIN_AGE_H", "2") or 2)   # automatic rounds skip tickets younger than this


def _age_h(d):
    """Hours since the ticket opened ('04/12/2026 17:44:07', Bangkok time); None when the date cannot be read."""
    from datetime import datetime
    m = re.match(r"(\d{1,2})/(\d{1,2})/(\d{4}) (\d{1,2}):(\d{2})", str(d.get("open") or ""))
    if not m:
        return None
    day, mon, yr, hh, mm = (int(x) for x in m.groups())
    try:
        opened = datetime(yr, mon, day, hh, mm)
    except ValueError:
        return None
    return (bangkok_now().replace(tzinfo=None) - opened).total_seconds() / 3600


def _old_enough(d):
    """Tickets that clear by themselves within a couple of hours (flaps, short power dips) are never paid for;
    the card still asks Claude at once when someone opens it."""
    a = _age_h(d)
    return a is None or a >= AI_MIN_AGE_H


_failed = {"day": "", "hash": set()}     # fingerprints whose reply failed today: no second payment the same day


def _failed_today(h):
    return _failed["day"] == bangkok_now().strftime("%Y-%m-%d") and h in _failed["hash"]


def _mark_failed(h):
    today = bangkok_now().strftime("%Y-%m-%d")
    if _failed["day"] != today:
        _failed.update(day=today, hash=set())
    _failed["hash"].add(h)


_busy_hash = set()        # alarm sets Claude is reading right now (round or popup): never pay twice for one
_busy_lock = threading.Lock()


def _claim(h):
    with _busy_lock:
        if h in _busy_hash or (_ai.get("by_hash") or {}).get(h):
            return False
        _busy_hash.add(h)
        return True


def _release(h):
    with _busy_lock:
        _busy_hash.discard(h)


AI_WORKERS = int(os.environ.get("AMOS_AI_WORKERS", "2") or 2)   # Claude calls in parallel (one call takes ~5-30 s)


def _one(gs_client, d):
    """Claude reads one node once; the result is written for every ticket on that node with the same alarms."""
    group = d.get("_same") or [d]
    if not _claim(d["hash"]):
        return False
    try:
        res, usd = _call_claude(_payload(gs_client, d))
    finally:
        _release(d["hash"])
    _ai["usd"] += usd
    _ai["calls"] += 1
    at = bangkok_now().strftime("%Y-%m-%d %H:%M")
    with _ws_lock:
        _ai_ws(gs_client).append_rows([[x["inc"], x["hash"], json.dumps(res, ensure_ascii=False), at, round(usd / len(group), 6)] for x in group],
                                      value_input_option="RAW")
    _remember([(x["inc"], x["hash"], res) for x in group], at)
    return True


_ws_lock = threading.Lock()


def _batch_loop(gs_client, todo, max_items, ws):
    from concurrent.futures import ThreadPoolExecutor
    state = {"sent": 0, "fails": 0, "stop": False}
    st_lock = threading.Lock()
    _raw_text(gs_client, "")          # warm the raw-text cache once, not in every thread

    def work(d):
        if state["stop"] or _ai["usd"] >= _budget():
            return
        try:
            if not _one(gs_client, d):
                return
            with st_lock:
                state["sent"] += 1
                state["fails"] = 0
                _ai["run_sent"] = state["sent"]
        except Exception as e:
            _ai["usd"] += getattr(e, "usd", 0.0)       # a failed reply is still billed
            if getattr(e, "usd", 0.0):
                _mark_failed(d["hash"])
            _ai["calls"] += 1 if getattr(e, "usd", 0.0) else 0
            _ai["last_error"] = str(e)[:300]
            log.warning("AMOS AI failed for %s: %s", d["inc"], str(e)[:400])
            with st_lock:
                state["fails"] += 1
                # stop the round: repeated failures mean the next ones will fail the same way
                if state["fails"] >= 3 or "credit" in str(e).lower() or any(c in str(e) for c in ("HTTP 401", "HTTP 403", "HTTP 404")):
                    state["stop"] = True

    with ThreadPoolExecutor(max_workers=max(1, AI_WORKERS)) as ex:
        list(ex.map(work, todo[:max_items]))
    return {"enabled": True, "sent": state["sent"], "todo": len(todo), "usd_today": round(_ai["usd"], 4), "budget": _budget()}


_raw = {"rows": None, "ts": 0.0}


def _raw_text(gs_client, inc):
    if _raw["rows"] is None or time.time() - _raw["ts"] > CACHE_TTL:
        latest = {}
        for r in _read(gs_client):
            k = str(r.get("INC Number", "")).strip().upper()
            if k and (k not in latest or _ts_key(r.get("Timestamp")) >= _ts_key(latest[k].get("Timestamp"))):
                latest[k] = r
        _raw.update(rows=latest, ts=time.time())
    r = _raw["rows"].get(str(inc).upper())
    return r.get("AMOS alt Output", "") if r else ""


AI_EVERY_MIN = 10


def ai_status():
    st = {"enabled": ai_enabled(), "usd_today": round(_ai["usd"], 4), "calls_today": _ai["calls"], "budget": _budget(),
          "model": os.environ.get("AMOS_AI_MODEL", "claude-haiku-5-5"), "last_error": _ai["last_error"],
          "running": _ai["running"], "run_sent": _ai["run_sent"], "run_todo": _ai["run_todo"],
          "over_budget": _ai["usd"] >= _budget()}
    # progress: how many of the tickets AMOS has read already have a Claude result for their current alarms
    with _lock:
        data = _cache["data"] or {}
    rows = _ai["rows"] or {}
    st["total"] = len(data)
    st["done"] = sum(1 for inc, d in data.items() if _ai_for(d, rows) or not d.get("root", True) or not _old_enough(d))
    st["young"] = sum(1 for d in data.values() if d.get("root", True) and not _ai_for(d, rows) and not _old_enough(d))
    st["min_age_h"] = AI_MIN_AGE_H
    if _ai.get("next_at"):
        from datetime import timedelta
        st["next_run"] = (bangkok_now() + timedelta(seconds=max(0, _ai["next_at"] - time.time()))).strftime("%H:%M")
    return st


# ---------------------------------------------------------------------------
# API helpers
# ---------------------------------------------------------------------------
def ticket(gs_client, inc):
    d = load(gs_client).get(str(inc or "").strip().upper())
    if d:
        d = dict(d, line=line_text(d), unit=unit_of(d))
        d.pop("sdi_ai", None)
        d.pop("lga_ai", None)
    return {"found": bool(d), "diag": d, "cat": CAT, "chain": CHAIN, "ai": ai_status()}


def summary(gs_client, incs=None):
    """Counts per Severity group (SA / NSA) and a compact list. incs limits it to those tickets (e.g. the P0 list)."""
    allx = load(gs_client)
    if incs:
        want = {str(i).strip().upper() for i in incs}
        allx = {k: v for k, v in allx.items() if k in want}
    rows = [{k: d.get(k) for k in ("inc", "sev", "owner", "node", "site", "prim", "conf", "pct", "title", "cells", "unav", "source")}
            for d in allx.values()]
    for r, d in zip(rows, allx.values()):
        r["det"] = (d["det"].get(d["prim"]) or [])[:2]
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
    if not d.get("root", True):
        out["ai_note"] = "มีแค่ alarm X2 / Service · ใช้ผลจากกฎ ไม่ส่ง Claude"
        return out
    if _failed_today(d["hash"]):
        out["ai_note"] = "Claude อ่านใบนี้ไม่สำเร็จไปแล้ววันนี้ · ใช้ผลจากกฎ (ไม่จ่ายซ้ำ)"
        return out
    if not _claim(d["hash"]):
        out["ai_note"] = "Claude กำลังวิเคราะห์ alarm ชุดนี้อยู่"
        return out
    try:
        payload = _payload(gs_client, d)
        try:
            res, usd = _call_claude(payload)
        except Exception as e:
            _ai["usd"] += getattr(e, "usd", 0.0)
            _ai["calls"] += 1 if getattr(e, "usd", 0.0) else 0
            if getattr(e, "usd", 0.0):
                _mark_failed(d["hash"])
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
        _remember([(inc, d["hash"], res)], at)
        out = ticket(gs_client, inc)
        return out
    finally:
        _release(d["hash"])


def _unit_txt(u):
    return " · ".join(x for x in (u.get("fru", ""), u.get("model", ""), ("PN " + u["pn"]) if u.get("pn") else "", ("SN " + u["sn"]) if u.get("sn") else "") if x)


def line_text(d):
    """Same text as the AMOS tab's "Copy ส่ง LINE" (also the AMOS Analysis column and export column AB)."""
    if not d:
        return ""
    pct = d.get("pct") or 0
    impact = ("%d เซลล์ %s" % (d["cells"], "Service Unavailable" if d.get("unav") else "Degraded")) if d.get("cells") else "ไม่กระทบเซลล์"
    parts = [p[1] + ((" (" + p[2] + ")") if p[2] else "") for p in (d.get("parts") or []) if p and p[0] != "t"]
    steps = [(x[0] if isinstance(x, (list, tuple)) else str(x)) for x in (d.get("steps") or [])]
    cells = [re.sub(r"^[A-Za-z]+=", "", c) for c in (d.get("cell_names") or [])]
    alarms = []
    nbr = re.compile(r"^(External Link|XnC|X2|Xn |Inter Node)", re.I)      # neighbour-site links: listed last, only if nothing else
    for a in sorted(d.get("evidence") or [], key=lambda a: bool(nbr.match(a.get("p", "")))):
        if not a.get("p", "").startswith("Service ") and a["p"] not in alarms and not (alarms and nbr.match(a["p"])):
            alarms.append(a["p"])
    lines = []
    if pct < 50:
        lines += ["⏸ ความเชื่อมั่น %d%% · รอ NOC ยืนยันก่อนสั่งงาน" % pct, ""]
    lines.append("🩺 %s · %s" % (d.get("inc", ""), d.get("sev", "")))
    lines.append("❗ %s (%d%%)" % (d.get("title") or CAT[d.get("prim") or "oth"][1], pct))
    where = d.get("where") or ("ไซต์ " + (d.get("site") or "-"))
    fu = " · ".join(x for x in (d.get("fault_unit"), ("พอร์ต " + d["fault_port"]) if d.get("fault_port") else "") if x)
    lines.append("📍 " + where + ((" · " + fu) if fu else (" · " + d["where_sub"]) if d.get("where_sub") else "") +
                 ((" · ตั้งแต่ " + d["since"]) if d.get("since") else ""))
    for u in (d.get("units_sdi") or [])[:2]:
        lines.append("📟 " + _unit_txt(u))
    if alarms:
        lines.append("🚨 " + " / ".join(alarms[:3]))
    lines.append("⚠️ " + impact)
    if d.get("rat_cause"):
        x = d["rat_cause"]
        lines.append("⏱ %s %s%s ขึ้นก่อนเซลล์ timeout %d นาที (หายแล้ว)" % (x["t"], x["p"], (" · " + x["link"]) if x.get("link") else "", x["mins"]))
    if d.get("bb_restart"):
        lines.append("⏱ DU รีสตาร์ทวน (PIU fault-marked) %d รอบ: %s" % (len(d["bb_restart"]), " · ".join(x["t"] for x in d["bb_restart"])))
    for x in (d.get("precursor") or [])[:1]:
        lines.append("⏱ สัญญาณเตือนก่อนเสีย: %s%s ขึ้น %d ครั้ง ตั้งแต่ %s → เตรียมตัวสำรองไปด้วย" % (x["p"], (" " + x["x"]) if x.get("x") else "", x["n"], x["first"]))
    if cells:
        lines.append("📶 Cell ที่กระทบ: " + ", ".join(cells[:8]) + (" +%d" % (len(cells) - 8) if len(cells) > 8 else ""))
    bad_names = [x for x in [d.get("fault_unit")] + [l.get("rru") for l in (d.get("sdi") or {}).get("nok") or []] if x]
    normal = [x for x in d.get("normal") or [] if not re.fullmatch(r"\s*\d+\s*", x)
              and not any(re.search(r"\b" + re.escape(b) + r"\b", x) for b in bad_names)]
    if normal:
        lines.append("✅ Normal: " + " / ".join(normal))
    if steps:
        lines.append("🛠 ตรวจสอบตามรายการ:")
        lines += ["  %d. %s" % (i + 1, x) for i, x in enumerate(steps)]
    if parts:
        lines.append("📦 เตรียมของไป: " + " / ".join(parts))
    if d.get("data_warn") and any("ไม่ตรง" in w or "Node อื่น" in w or "IP" in w or "ไซต์" in w for w in d["data_warn"]):
        lines.append("⚠ ข้อมูล lga/sdi ไม่ตรง Node · ใช้เฉพาะ alarm ปัจจุบัน")
    lines.append("🔎 ความเชื่อมั่น %d%% (%s)" % (pct, "Claude" if d.get("source") == "ai" else "กฎ"))
    return "\n".join(lines)


def unit_of(d):
    """The radio / baseband the analysis points at, for the "🔧 อุปกรณ์ (AMOS)" column and GGS column AMOS_Unit.
    {} when the cause is not in a radio or baseband (power, battery, door, sync, X2 ...)."""
    if not d or d.get("prim") not in RADIO_CATS:
        return {}
    rets = (d.get("sdi") or {}).get("rets") or []
    if d.get("prim") == "ret" and any(r.get("sector") for r in rets):      # older RBS: one ARETU per sector
        secs = sorted({m.group(1) for a in d.get("evidence") or [] for m in [re.search(r"(?:SectorAntenna|ExternalAntenna)=(\d+)-", a.get("x", ""))] if m})
        return {"name": "ARETU Sector " + (", ".join(secs) or "?"), "model": "", "port": "", "link": "", "sn": "", "pn": "",
                "low": (d.get("pct") or 0) < 50, "mism": False}
    dots = (d.get("sdi") or {}).get("dots") or []
    if dots and any(a.get("p", "").startswith("Indoor RAP") for a in (d.get("evidence") or []) + (d.get("port_alarms") or [])):
        down = [x for x in dots if x.get("st") == "0"]
        if down:      # indoor system: the field team goes to the Radio Dots, not to one radio
            irus = sorted({x["iru"] for x in down})
            return {"name": "Radio Dot ไม่ตอบ %d/%d" % (len(down), len(dots)), "model": down[0].get("type", ""), "port": "",
                    "link": ", ".join(irus), "sn": "", "pn": "", "low": (d.get("pct") or 0) < 50, "mism": False}
    if d.get("shared") and d.get("fault_unit") == "Combiner":
        sh = d["shared"]
        return {"name": "Combiner/Diplexer", "model": "", "port": "", "sn": "", "pn": "",
                "link": ("Sector " + sh[0]["sector"] + " · " if sh[0].get("sector") else "") + " + ".join(x["fru"] + " " + x["port"] for x in sh),
                "low": (d.get("pct") or 0) < 50, "mism": False}
    al = d.get("evidence") or []
    sdi = d.get("sdi") or {}
    units = {u.get("fru"): u for u in (d.get("units_all") or [])}
    name, port, link = d.get("fault_unit") or "", d.get("fault_port") or "", ""
    bb = None
    for a in al:      # a root-cause alarm on the baseband (FieldReplaceableUnit=1 / BBxxxx board)
        m = re.search(r"FieldReplaceableUnit=(\d+)\b", a.get("x", ""))
        if m and not a.get("p", "").startswith("Service ") and not re.search(r"Link|SFP|Ethernet|Clock|Sync|Time|SoCC|External|Door|Power|Battery|Fan|Temperature", a.get("p", ""), re.I):
            u = units.get(m.group(1))
            if u and re.match(r"BB|Baseband|DU|RANP", u.get("board", ""), re.I):
                bb = (m.group(1), u)
                break
    nok = (sdi.get("nok") or [])
    if d.get("prim") in ("cpri", "ber") and nok:
        l = nok[0]
        name = name or l.get("rru", "")
        link = "RiLink " + l.get("ril", "") if l.get("ril") else ""
        if not name and bb:
            name = "BB"
    elif bb and not name:
        name = "BB"
    if re.match(r"^(BB|Baseband|DU[SL])", name, re.I) or name.isdigit():
        name = "BB"
        if not bb:
            for a in al:
                bu = _bb_unit(a.get("x", ""), {"units": d.get("units_all") or []})
                if bu:
                    bb = ("", bu)
                    break
    if not name:
        return {}
    u = bb[1] if name == "BB" and bb else units.get(name, {})
    model = re.sub(r"\*$", "", u.get("board", ""))
    mism = any(("Node อื่น" in w or "IP ไม่ตรง" in w or "ไซต์" in w) and w.startswith("sdi") for w in d.get("data_warn") or [])
    return {"name": name, "model": model if not mism else "", "port": port, "link": link, "sn": "" if mism else u.get("sn", ""),
            "pn": "" if mism else u.get("pn", ""), "low": (d.get("pct") or 0) < 50, "mism": mism}


def unit_text(u, sn=True):
    """'RRU-5 · RRU4432B28 · พอร์ต A · SN EA8B909644' (GGS AMOS_Unit) · '-' when there is no radio / baseband."""
    if not u:
        return "-"
    t = " · ".join(x for x in (u["name"], u.get("model"), ("พอร์ต " + u["port"]) if u.get("port") else "", u.get("link"),
                                ("SN " + u["sn"]) if sn and u.get("sn") else "") if x)
    if u.get("low"):
        t += " (?) รอ NOC ยืนยัน"
    return t


def unit_map(gs_client):
    """{TICKETID: unit dict} for every ticket AMOS has read; {} when the sheet cannot be read."""
    try:
        return {inc: unit_of(d) for inc, d in load(gs_client).items()}
    except Exception:
        log.exception("AMOS unit map unavailable")
        return {}


def analysis_map(gs_client):
    """{TICKETID: AMOS Analysis text} for every ticket AMOS has read; {} when the sheet cannot be read."""
    try:
        return {inc: line_text(d) for inc, d in load(gs_client).items()}
    except Exception:
        log.exception("AMOS analysis map unavailable")
        return {}


def column_text(amos_text, kasem_comment):
    """Export column AB / Excel: the AMOS analysis, plus P'Kasem's manual comment when there is one."""
    parts = [x for x in (amos_text, ("💬 P'Kasem: " + kasem_comment) if kasem_comment else "") if x]
    return "\n\n".join(parts)


SITE_RE = re.compile(r"^([A-Z]{3}[A-Z0-9]\d{3})")


def site_of(text):
    m = SITE_RE.match(str(text or "").strip().upper())
    return m.group(1) if m else ""
