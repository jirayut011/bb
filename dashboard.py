import json
import os
from datetime import datetime, timedelta, timezone

import psycopg
from psycopg.rows import dict_row
from flask import Flask, jsonify, request, Response

DB_CONFIG = {
    "host": os.environ.get("DB_HOST", "localhost"),
    "port": int(os.environ.get("DB_PORT", "5432")),
    "dbname": os.environ.get("DB_NAME", "Dam"),
    "user": os.environ.get("DB_USER", "postgres"),
    "password": os.environ.get("DB_PASSWORD", "020548"),
}
DEVICE_ID = "2668"
OFFLINE_AFTER_SEC = 30      # ไม่มี last_seen ใหม่เกินนี้ ถือว่าหลุด (poller รอบละ ~10 วินาที)
EVENT_LIMIT = 30
ROW_LIMIT = 20000           # จำนวนแถวย้อนหลังสูงสุดที่ใช้หา pulse
DB_TABLES = {"machine_logs", "device_status"}   # ตารางที่เปิดให้ดูในหน้าเว็บ

app = Flask(__name__)


def get_conn():
    return psycopg.connect(**DB_CONFIG, row_factory=dict_row)


def find_ts_column(conn):
    """หาคอลัมน์เวลาของ machine_logs (ไม่รู้ชื่อแน่ชัด จึงหาจาก schema)"""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT column_name FROM information_schema.columns
            WHERE table_name = 'machine_logs' AND data_type LIKE 'timestamp%%'
            ORDER BY ordinal_position LIMIT 1;
        """)
        row = cur.fetchone()
    return row["column_name"] if row else None


def iso(v):
    if isinstance(v, datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        return v.isoformat()
    return v


def to_dt(v):
    if isinstance(v, datetime):
        d = v
    else:
        try:
            d = datetime.fromisoformat(str(v))
        except ValueError:
            return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d


@app.route("/api/status")
def api_status():
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT is_online, last_seen, last_error FROM device_status WHERE device_id = %s;",
                    (DEVICE_ID,),
                )
                st = cur.fetchone()

            ts_col = find_ts_column(conn)
            order = f'"{ts_col}"' if ts_col else "ctid"
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT to_jsonb(m) AS r FROM machine_logs m "
                    f"WHERE device_id = %s ORDER BY {order} DESC LIMIT %s;",
                    (DEVICE_ID, EVENT_LIMIT),
                )
                rows = [x["r"] for x in cur.fetchall()]
    except Exception as e:
        return jsonify({"db_error": str(e)}), 500

    device = {"id": DEVICE_ID, "connected": False, "last_seen": None,
              "age_sec": None, "last_error": None}
    if st:
        last_seen = st["last_seen"]
        if last_seen is not None and last_seen.tzinfo is None:
            last_seen = last_seen.replace(tzinfo=timezone.utc)
        age = (datetime.now(timezone.utc) - last_seen).total_seconds() if last_seen else None
        device.update({
            "connected": bool(st["is_online"]) and age is not None and age < OFFLINE_AFTER_SEC,
            "last_seen": iso(last_seen),
            "age_sec": age,
            "last_error": st["last_error"],
        })

    events = []
    for r in rows:
        payload = r.get("raw_payload") or {}
        events.append({
            "ts": r.get(ts_col) if ts_col else None,
            "event": payload.get("event"),
            "payload": payload,
        })

    return jsonify({
        "device": device,
        "latest": events[0]["payload"] if events else None,
        "latest_ts": events[0]["ts"] if events else None,
        "events": events,
    })


@app.route("/api/pulses")
def api_pulses():
    """คืนเวลาที่ DI ช่องที่เลือกเปลี่ยนจาก 0 เป็น 1 (1 ครั้ง = 1 ไซเคิล)
    ให้หน้าเว็บคำนวณจำนวนรอบ, Cycle Time, สถานะ เดิน/หยุด เอง"""
    ch = request.args.get("ch", default=1, type=int)
    hours = request.args.get("hours", default=24.0, type=float)
    key = f"di{ch}"
    try:
        with get_conn() as conn:
            ts_col = find_ts_column(conn)
            if not ts_col:
                return jsonify({"db_error": "ไม่พบคอลัมน์เวลาใน machine_logs"}), 500
            with conn.cursor() as cur:
                cur.execute(
                    f'SELECT "{ts_col}" AS ts, raw_payload FROM machine_logs '
                    f'WHERE device_id = %s ORDER BY "{ts_col}" DESC LIMIT %s;',
                    (DEVICE_ID, ROW_LIMIT),
                )
                rows = cur.fetchall()
    except Exception as e:
        return jsonify({"db_error": str(e)}), 500

    rows.reverse()  # เก่า -> ใหม่
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=hours)
    prev = None
    pulses = []
    for r in rows:
        ts = to_dt(r["ts"])
        payload = r["raw_payload"]
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except ValueError:
                payload = None
        di = (payload or {}).get("di") or {}
        raw = di.get(key)
        if ts is None or raw is None:
            continue
        try:
            v = 1 if int(raw) == 1 else 0
        except (TypeError, ValueError):
            continue
        if prev == 0 and v == 1 and ts >= cutoff:
            pulses.append(ts.isoformat())
        prev = v

    return jsonify({
        "pulses": pulses,
        "server_now": now.isoformat(),
        "rows_scanned": len(rows),
        "truncated": len(rows) >= ROW_LIMIT,
    })


@app.route("/api/db")
def api_db():
    """ดูข้อมูลดิบในฐานข้อมูล (อ่านอย่างเดียว) ใช้กับตาราง machine_logs และ device_status"""
    table = request.args.get("table", "machine_logs")
    if table not in DB_TABLES:
        return jsonify({"db_error": "ไม่อนุญาตให้ดูตารางนี้"}), 400
    limit = min(max(request.args.get("limit", default=50, type=int), 1), 500)
    offset = max(request.args.get("offset", default=0, type=int), 0)
    event = request.args.get("event", "")
    only_dev = request.args.get("device", "1") == "1"
    try:
        with get_conn() as conn:
            where, params = [], []
            if only_dev:
                where.append("t.device_id = %s")
                params.append(DEVICE_ID)
            if table == "machine_logs" and event:
                where.append("t.raw_payload->>'event' = %s")
                params.append(event)
            where_sql = (" WHERE " + " AND ".join(where)) if where else ""

            if table == "machine_logs":
                ts_col = find_ts_column(conn)
                order = f'ORDER BY t."{ts_col}" DESC' if ts_col else "ORDER BY t.ctid DESC"
            else:
                order = "ORDER BY t.ctid"

            with conn.cursor() as cur:
                cur.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_name = %s ORDER BY ordinal_position;", (table,))
                columns = [c["column_name"] for c in cur.fetchall()]
                cur.execute(f"SELECT count(*) AS n FROM {table} t{where_sql};", params)
                total = cur.fetchone()["n"]
                cur.execute(
                    f"SELECT to_jsonb(t) AS r FROM {table} t{where_sql} {order} LIMIT %s OFFSET %s;",
                    params + [limit, offset])
                rows = [x["r"] for x in cur.fetchall()]
    except Exception as e:
        return jsonify({"db_error": str(e)}), 500

    return jsonify({"table": table, "columns": columns, "rows": rows,
                    "total": total, "limit": limit, "offset": offset})


@app.route("/")
def index():
    return Response(PAGE, mimetype="text/html")


PAGE = r"""<!DOCTYPE html>
<html lang="th">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>Dashboard เครื่องอัดยาง · AXON</title>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=IBM+Plex+Sans+Thai:wght@400;500;600;700&display=swap">
<style>
:root{--bg:#eef0f2;--panel:#fff;--ink:#1c2329;--muted:#66727c;--line:#d5dade;--run:#14825a;--runbg:#dff3ea;--stop:#8a6a12;--stopbg:#f6ecc9;--alarm:#c0302b;--alarmbg:#f9dedc;--wait:#55616b;--waitbg:#e3e7ea;--bar:#3d6f94;--warn:#d98a1c;
box-sizing:border-box;padding-top:env(safe-area-inset-top,0px);padding-bottom:env(safe-area-inset-bottom,0px);color-scheme:light}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){--bg:#14181c;--panel:#1d2329;--ink:#e8ecef;--muted:#92a0aa;--line:#323b43;--run:#4cc795;--runbg:#16372b;--stop:#e6c35c;--stopbg:#3a3213;--alarm:#ff7b72;--alarmbg:#451f1d;--wait:#aab6bf;--waitbg:#2a3238;--bar:#6fa5cc;--warn:#f0a63a;color-scheme:dark}}
:root[data-theme="dark"]{--bg:#14181c;--panel:#1d2329;--ink:#e8ecef;--muted:#92a0aa;--line:#323b43;--run:#4cc795;--runbg:#16372b;--stop:#e6c35c;--stopbg:#3a3213;--alarm:#ff7b72;--alarmbg:#451f1d;--wait:#aab6bf;--waitbg:#2a3238;--bar:#6fa5cc;--warn:#f0a63a;color-scheme:dark}
html{scroll-padding-top:env(safe-area-inset-top,0px)}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);font-family:"IBM Plex Sans Thai","Noto Sans Thai",system-ui,sans-serif;line-height:1.5}
.wrap{max-width:1100px;margin:0 auto;padding:16px}
header{display:flex;flex-wrap:wrap;gap:12px;align-items:center;justify-content:space-between;margin-bottom:14px}
h1{font-size:20px;margin:0;font-weight:700}
.sub{color:var(--muted);font-size:13px}
.clock{font-variant-numeric:tabular-nums;font-weight:600}
.grid{display:grid;grid-template-columns:1fr 330px;gap:14px}
@media(max-width:860px){.grid{grid-template-columns:1fr}}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:14px}
.status{display:flex;align-items:center;gap:16px;flex-wrap:wrap}
.pill{font-size:22px;font-weight:700;padding:8px 20px;border-radius:8px}
.pill.RUN{background:var(--runbg);color:var(--run)}.pill.STOP{background:var(--stopbg);color:var(--stop)}.pill.ALARM,.pill.OFF{background:var(--alarmbg);color:var(--alarm)}.pill.WAIT{background:var(--waitbg);color:var(--wait)}
.led{display:flex;align-items:center;gap:8px;font-size:13px;color:var(--muted)}
.led i{width:14px;height:14px;border-radius:50%;background:var(--line);display:block;transition:background .1s}
.led i.on{background:var(--run);box-shadow:0 0 8px var(--run)}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin-top:14px}
.kpi{border:1px solid var(--line);border-radius:8px;padding:10px 12px}
.kpi b{display:block;font-size:28px;font-variant-numeric:tabular-nums;line-height:1.2}
.kpi span{font-size:13px;color:var(--muted)}
.bar{height:10px;background:var(--waitbg);border-radius:5px;overflow:hidden;margin-top:6px}
.bar div{height:100%;background:var(--bar);width:0;transition:width .2s}
.row{margin-top:14px}
.row h2,.ctl h2{font-size:15px;margin:0 0 6px}
svg{width:100%;height:auto;display:block}
.log{list-style:none;margin:0;padding:0;max-height:200px;overflow:auto;font-size:13px}
.log li{padding:4px 0;border-bottom:1px solid var(--line);display:flex;gap:10px}
.log time{color:var(--muted);font-variant-numeric:tabular-nums;flex:none}
.log .w{color:var(--warn)}.log .a{color:var(--alarm)}.log .g{color:var(--run)}
.ctl{display:flex;flex-direction:column;gap:8px}
button,select,input{font:inherit;color:var(--ink)}
button{padding:10px 12px;border-radius:8px;border:1px solid var(--line);background:var(--panel);cursor:pointer;text-align:left;font-weight:500}
button:hover{border-color:var(--bar)}
button:disabled{opacity:.45;cursor:not-allowed}
button:disabled:hover{border-color:var(--line)}
button:focus-visible,select:focus-visible,input:focus-visible{outline:2px solid var(--bar);outline-offset:2px}
button.main{background:var(--bar);color:#fff;border-color:var(--bar);font-weight:600}
button.on,button.active{background:var(--runbg);color:var(--run);border-color:var(--run)}
button.alm.on{background:var(--alarmbg);color:var(--alarm);border-color:var(--alarm)}
.seg{display:flex;gap:6px}.seg button{flex:1;text-align:center}
label{display:flex;justify-content:space-between;align-items:center;gap:8px;font-size:13px;color:var(--muted)}
input,select{width:110px;padding:6px 8px;border:1px solid var(--line);border-radius:6px;background:var(--panel)}
input[type=checkbox]{width:auto}
hr{border:0;border-top:1px solid var(--line);width:100%;margin:4px 0}
.note{font-size:12px;color:var(--muted)}
.err{color:var(--alarm);word-break:break-word}
.banner{margin-bottom:12px;padding:10px 14px;border-radius:10px;font-size:13px;display:none;background:var(--stopbg);color:var(--stop)}
.dbbar{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:8px}
.dbbar select{width:auto}
.scroll{overflow:auto;max-height:420px;border:1px solid var(--line);border-radius:8px}
table{width:100%;border-collapse:collapse;font-size:12px}
th,td{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line);vertical-align:top;white-space:nowrap}
th{position:sticky;top:0;background:var(--panel);color:var(--muted);font-weight:600}
td pre{margin:4px 0 0;white-space:pre-wrap;font-size:11px;max-width:420px}
summary{cursor:pointer;color:var(--bar)}
</style>
</head>
<body>
<div class="wrap">
<header>
 <div><h1>เครื่องอัดยาง #1</h1><div class="sub" id="subTxt">สัญญาณจาก AXON อินพุต 1 · 1 pulse = 1 ไซเคิล</div></div>
 <div class="clock" id="clock">--:--:--</div>
</header>
<div class="banner" id="warnBanner"></div>
<div class="grid">
<main>
 <section class="panel">
  <div class="status">
   <div class="pill WAIT" id="pill">รอเริ่ม</div>
   <div class="led"><i id="led"></i><span id="ledTxt">อินพุต 1 (24V)</span></div>
   <div class="sub" id="since">ยังไม่มี pulse</div>
  </div>
  <div class="bar"><div id="tbar"></div></div>
  <div class="note">แถบนี้คือเวลาตั้งแต่ pulse ล่าสุด เทียบกับเวลา timeout ถ้าเต็มจะถือว่าเครื่องหยุด</div>
  <div class="note" id="conn">กำลังโหลด...</div>
  <div class="kpis">
   <div class="kpi"><b id="kCycles">0</b><span>จำนวนไซเคิล</span></div>
   <div class="kpi"><b id="kPcs">0</b><span>ชิ้นงานที่ผลิตได้</span></div>
   <div class="kpi"><b id="kLast">–</b><span>Cycle Time ล่าสุด (วินาที)</span></div>
   <div class="kpi"><b id="kAvg">–</b><span>Cycle Time เฉลี่ย (วินาที)</span></div>
   <div class="kpi"><b id="kAvail">–</b><span>Availability</span></div>
   <div class="kpi"><b id="kHour">–</b><span>ชิ้นต่อชั่วโมง (จากค่าเฉลี่ย)</span></div>
  </div>
  <div class="row">
   <h2>ความคืบหน้าเทียบเป้าหมาย</h2>
   <div class="sub" id="prog">0 / 100 ชิ้น</div>
   <div class="bar"><div id="pbar"></div></div>
   <div class="note" id="eta"></div>
  </div>
 </section>
 <section class="panel row">
  <h2>Cycle Time แต่ละรอบ (20 รอบล่าสุด)</h2>
  <svg id="chart" viewBox="0 0 600 170" role="img" aria-label="กราฟ Cycle Time"></svg>
  <div class="note">เส้นประคือค่ามาตรฐาน แท่งสีส้มคือช้ากว่ามาตรฐานเกิน 10% สีเหลืองเข้มคือช่วงที่เครื่องหยุดคั่นระหว่างรอบ</div>
 </section>
 <section class="panel row">
  <h2>เหตุการณ์</h2>
  <ul class="log" id="log"></ul>
 </section>
 <section class="panel row">
  <h2>ฐานข้อมูล (อ่านอย่างเดียว)</h2>
  <div class="dbbar">
   <div class="seg" id="dbTabs"><button data-t="machine_logs" class="active">machine_logs</button><button data-t="device_status">device_status</button></div>
   <select id="dbEvent"><option value="">ทุก event</option><option>STATE_CHANGE</option><option>PERIODIC</option></select>
   <select id="dbLimit"><option>20</option><option selected>50</option><option>100</option><option>200</option></select>
   <label><input type="checkbox" id="dbOnly" checked> เฉพาะอุปกรณ์นี้</label>
   <button id="dbPrev">ก่อนหน้า</button><button id="dbNext">ถัดไป</button>
   <button id="dbCsv">ดาวน์โหลด CSV</button>
  </div>
  <div class="note" id="dbInfo" style="margin-bottom:8px">-</div>
  <div class="scroll"><table><thead id="dbHead"></thead><tbody id="dbBody"></tbody></table></div>
 </section>
</main>
<aside class="panel ctl">
 <h2>แหล่งข้อมูล</h2>
 <div class="seg"><button id="btnLive" class="active">ข้อมูลจริง</button><button id="btnDemo">โหมดจำลอง</button></div>
 <hr>
 <h2>ตัวนับ</h2>
 <button id="bCount">รีเซ็ตตัวนับ: เริ่มนับใหม่จาก 0 ตั้งแต่ตอนนี้</button>
 <button id="bCountAll">ยกเลิก: นับทุกไซเคิลในช่วงเวลาที่เลือก</button>
 <div class="note" id="countNote"></div>
 <hr>
 <h2>ปุ่มจำลอง</h2>
 <button class="main" id="bPulse" disabled>ส่ง pulse 1 ครั้ง (ทำเสร็จ 1 ไซเคิล)</button>
 <button id="bAuto" disabled>เครื่องเดินอัตโนมัติ: ปิด</button>
 <button id="bSlow" disabled>ไซเคิลถัดไปช้ากว่าปกติ 30%</button>
 <button class="alm" id="bAlarm" disabled>Alarm: ปิด</button>
 <button id="bReset" disabled>รีเซ็ตข้อมูล</button>
 <div class="note" id="simNote">ปุ่มจำลองใช้ได้เฉพาะในโหมดจำลอง ตอนนี้แสดงข้อมูลจริงจากฐานข้อมูล</div>
 <hr>
 <h2>ตั้งค่า</h2>
 <label>ช่อง DI ที่เป็น pulse<select id="ch"><option>1</option><option>2</option><option>3</option><option>4</option><option>5</option><option>6</option><option>7</option><option>8</option></select></label>
 <label>ช่วงเวลาที่นับ<select id="hours"><option value="1">1 ชั่วโมง</option><option value="8">8 ชั่วโมง</option><option value="24">24 ชั่วโมง</option><option value="72">3 วัน</option><option value="168">7 วัน</option></select></label>
 <label>ความเร็วเวลาจำลอง
  <select id="speed"><option value="1">1x (จริง)</option><option value="30">30x</option><option value="60" selected>60x</option><option value="240">240x</option></select></label>
 <label>Cycle Time มาตรฐาน (วินาที)<input id="std" type="number" min="5" value="258"></label>
 <label>ชิ้นต่อแม่พิมพ์<input id="pcs" type="number" min="1" value="4"></label>
 <label>เป้าหมาย (ชิ้น)<input id="target" type="number" min="1" value="100"></label>
 <label>Timeout (เท่าของ Cycle Time)<input id="mult" type="number" min="1" step="0.1" value="1.5"></label>
 <div class="note">ถ้าไม่มี pulse นานเกิน Cycle Time × Timeout จะถือว่าเครื่องหยุด ในโหมดข้อมูลจริงจำนวนไซเคิลและเป้าหมายนับเฉพาะในช่วงเวลาที่เลือก ส่วน "ความเร็วเวลาจำลอง" ใช้เฉพาะโหมดจำลอง</div>
</aside>
</div>
</div>
<script>
const $=id=>document.getElementById(id);
const esc=s=>String(s).replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
const KEYS=["ch","hours","std","pcs","target","mult"];
const DEF={ch:1,hours:24,std:258,pcs:4,target:100,mult:1.5};
let cfg=Object.assign({},DEF);
try{Object.assign(cfg,JSON.parse(localStorage.getItem("axon_cfg")||"{}"))}catch(e){}
KEYS.forEach(k=>{$(k).value=cfg[k]});
let demo=false,live=null,lastCount=null,flashUntil=0;
const D={v:Date.now(),pulses:[],auto:false,next:null,slow:false,alarm:false,extra:[]};
let startTs=0;
try{startTs=+localStorage.getItem("axon_start")||0}catch(e){}
$("bCount").onclick=()=>{
  if(demo||!live)return;
  if(!confirm("เริ่มนับใหม่จาก 0 ตั้งแต่ตอนนี้ ใช่ไหม?"))return;
  startTs=Math.floor(live.serverNow+(Date.now()-live.t0));
  try{localStorage.setItem("axon_start",String(startTs))}catch(e){}
  lastCount=null;draw();
};
$("bCountAll").onclick=()=>{
  startTs=0;try{localStorage.removeItem("axon_start")}catch(e){}
  lastCount=null;draw();
};

function readCfg(){
  KEYS.forEach(k=>{cfg[k]=+$(k).value||DEF[k]});
  try{localStorage.setItem("axon_cfg",JSON.stringify(cfg))}catch(e){}
  $("ledTxt").textContent="อินพุต "+cfg.ch+" (24V)";
  $("subTxt").textContent=(demo?"จำลองสัญญาณจาก AXON":"สัญญาณจาก AXON")+" อินพุต "+cfg.ch+" · 1 pulse = 1 ไซเคิล";
}
KEYS.forEach(k=>$(k).addEventListener("change",()=>{readCfg();lastCount=null;if(!demo)load();else draw()}));
readCfg();

const fmt=t=>t?new Date(t).toLocaleString("th-TH"):"-";
const tm=t=>new Date(t).toLocaleTimeString("th-TH");
function ago(sec){if(sec==null)return "-";if(sec<60)return Math.round(sec)+" วินาทีที่แล้ว";if(sec<3600)return Math.round(sec/60)+" นาทีที่แล้ว";return (sec/3600).toFixed(1)+" ชั่วโมงที่แล้ว"}

// คำนวณทุกอย่างจากเวลา pulse (ms) ใช้ร่วมกันทั้งโหมดจริงและโหมดจำลอง
function compute(p,now,c){
  const timeout=c.std*c.mult*1000,cycles=[],gaps=[],ev=[];
  for(let i=1;i<p.length;i++){cycles.push((p[i]-p[i-1])/1000);gaps.push(p[i]-p[i-1])}
  if(p.length)gaps.push(now-p[p.length-1]);
  let run=0,stop=0;gaps.forEach(g=>{run+=Math.min(g,timeout);stop+=Math.max(0,g-timeout)});
  const valid=cycles.filter(x=>x*1000<=timeout);
  const avg=valid.length?valid.reduce((a,b)=>a+b,0)/valid.length:null;
  const since=p.length?(now-p[p.length-1])/1000:null;
  const state=!p.length?"WAIT":(since*1000>timeout?"STOP":"RUN");
  p.forEach((t,i)=>{
    const ct=i>0?(t-p[i-1])/1000:null;
    if(i>0&&ct*1000>timeout){ev.push({t:p[i-1]+timeout,m:"เครื่องหยุด: ไม่มี pulse เกิน timeout",c:"w"});ev.push({t,m:"เครื่องกลับมาเดิน",c:"g"})}
    ev.push({t,m:"pulse ไซเคิลที่ "+(i+1)+(ct!==null?" ("+ct.toFixed(0)+" วินาที)":""),c:"g"});
    if(ct!==null&&ct*1000<=timeout&&ct>c.std*1.1)ev.push({t,m:"Cycle Time "+ct.toFixed(0)+" วินาที ช้ากว่ามาตรฐานเกิน 10%",c:"w"});
  });
  if(state==="STOP")ev.push({t:p[p.length-1]+timeout,m:"เครื่องหยุด: ไม่มี pulse เกิน timeout",c:"w"});
  return {count:p.length,cycles,avg,since,state,timeout,ev,
    avail:(run+stop)>0?run/(run+stop):null,last:p.length?p[p.length-1]:null};
}

function drawChart(cycles,std,timeoutSec){
  const d=cycles.slice(-20),W=600,H=170,pad=24;
  const max=Math.max(std*1.5,...d.map(x=>Math.min(x,std*3)),10);
  const bw=(W-pad*2)/20,y=v=>H-pad-(Math.min(v,max)/max)*(H-pad*2);
  let s='<line x1="'+pad+'" y1="'+(H-pad)+'" x2="'+(W-pad)+'" y2="'+(H-pad)+'" stroke="var(--line)"/>';
  d.forEach((v,i)=>{const x=pad+i*bw+2,top=y(v),col=v>timeoutSec?"var(--stop)":(v>std*1.1?"var(--warn)":"var(--bar)");
    s+='<rect x="'+x+'" y="'+top+'" width="'+(bw-4)+'" height="'+(H-pad-top)+'" rx="2" fill="'+col+'"/>'});
  s+='<line x1="'+pad+'" y1="'+y(std)+'" x2="'+(W-pad)+'" y2="'+y(std)+'" stroke="var(--ink)" stroke-dasharray="5 4" stroke-width="1.2"/>';
  s+='<text x="'+(W-pad)+'" y="'+(y(std)-5)+'" text-anchor="end" font-size="11" fill="var(--muted)">มาตรฐาน '+std+' วินาที</text>';
  if(!d.length)s+='<text x="'+(W/2)+'" y="'+(H/2)+'" text-anchor="middle" font-size="13" fill="var(--muted)">ต้องมีอย่างน้อย 2 pulse จึงจะวัด Cycle Time ได้</text>';
  $("chart").innerHTML=s;
}

function draw(){
  let dev,pulses,now,extra=[];
  if(demo){dev={id:"DEMO",connected:true,last_seen:new Date(D.v).toISOString(),age_sec:0,last_error:null};pulses=D.pulses;now=D.v;extra=D.extra}
  else{if(!live)return;dev=live.status.device;pulses=startTs?live.pulses.filter(t=>t>=startTs):live.pulses;now=live.serverNow+(Date.now()-live.t0)}
  $("countNote").textContent=demo?"ในโหมดจำลองใช้ปุ่ม รีเซ็ตข้อมูล ด้านล่างแทน":(startTs?"กำลังนับตั้งแต่ "+fmt(startTs)+" (เหมือนกดรีเซ็ตบนหน้าจอ HMI)":"นับทุกไซเคิลในช่วงเวลาที่เลือก");
  const m=compute(pulses,now,cfg);
  if(lastCount!==null&&m.count>lastCount)flashUntil=performance.now()+1200;
  lastCount=m.count;
  $("clock").textContent=tm(now);
  $("conn").innerHTML=demo?"โหมดจำลอง: ข้อมูลทั้งหมดเป็นข้อมูลสมมติ ไม่ได้เชื่อมกับเครื่องจริง":
    '<span style="color:var(--'+(dev.connected?"run":"alarm")+')">●</span> อุปกรณ์ '+esc(dev.id)+(dev.connected?" เชื่อมต่ออยู่":" ไม่ได้เชื่อมต่อ")+" · เห็นล่าสุด "+fmt(dev.last_seen)+" ("+ago(dev.age_sec)+")"+(dev.last_error?' <span class="err">· ข้อผิดพลาด: '+esc(dev.last_error)+"</span>":"");
  let key=m.state;
  if(!demo&&!dev.connected)key="OFF";
  if(demo&&D.alarm)key="ALARM";
  $("pill").className="pill "+key;
  $("pill").textContent={RUN:"กำลังเดิน",STOP:"หยุด",ALARM:"Alarm",OFF:"ข้อมูลไม่อัปเดต",WAIT:"รอเริ่ม"}[key];
  $("led").classList.toggle("on",performance.now()<flashUntil);
  $("since").textContent=m.since==null?"ยังไม่มี pulse":"pulse ล่าสุดเมื่อ "+ago(m.since);
  $("tbar").style.width=m.since==null?"0%":Math.min(100,m.since*1000/m.timeout*100)+"%";
  const pcs=m.count*cfg.pcs;
  $("kCycles").textContent=m.count;$("kPcs").textContent=pcs;
  $("kLast").textContent=m.cycles.length?m.cycles[m.cycles.length-1].toFixed(0):"–";
  $("kAvg").textContent=m.avg?m.avg.toFixed(0):"–";
  $("kAvail").textContent=m.avail==null?"–":(m.avail*100).toFixed(0)+"%";
  $("kHour").textContent=m.avg?Math.round(3600/m.avg*cfg.pcs):"–";
  $("prog").textContent=pcs+" / "+cfg.target+" ชิ้น ("+Math.min(100,pcs/cfg.target*100).toFixed(0)+"%)";
  $("pbar").style.width=Math.min(100,pcs/cfg.target*100)+"%";
  if(pcs>=cfg.target)$("eta").textContent="ครบเป้าหมายแล้ว";
  else if(m.avg&&key==="RUN"){const left=Math.ceil((cfg.target-pcs)/cfg.pcs);$("eta").textContent="คาดว่าครบเป้าหมายเวลา "+tm(now+left*m.avg*1000)}
  else $("eta").textContent="";
  drawChart(m.cycles,cfg.std,cfg.std*cfg.mult);
  const evs=m.ev.concat(extra).sort((a,b)=>b.t-a.t).slice(0,40);
  $("log").innerHTML=evs.map(e=>'<li><time>'+tm(e.t)+'</time><span class="'+e.c+'">'+esc(e.m)+'</span></li>').join("")||'<li><span class="sub">ยังไม่มีเหตุการณ์ในช่วงเวลาที่เลือก</span></li>';
}

async function load(){
  if(demo)return;
  try{
    const [a,b]=await Promise.all([fetch("/api/status").then(r=>r.json()),fetch("/api/pulses?ch="+cfg.ch+"&hours="+cfg.hours).then(r=>r.json())]);
    if(a.db_error)throw new Error(a.db_error);if(b.db_error)throw new Error(b.db_error);
    live={status:a,pulses:b.pulses.map(Date.parse),serverNow:Date.parse(b.server_now),t0:Date.now()};
    const w=$("warnBanner");
    if(b.truncated){w.style.display="block";w.textContent="ข้อมูลเยอะเกินที่ดึงได้ ("+b.rows_scanned+" แถวล่าสุด) ตัวเลขช่วงเวลายาวอาจไม่ครบ"}else w.style.display="none";
    draw();
  }catch(e){
    $("conn").innerHTML='<span class="err">เชื่อมต่อฐานข้อมูลไม่ได้: '+esc(e.message)+"</span>";
  }
}

// ---------- ฐานข้อมูล ----------
const DB={table:"machine_logs",page:0,data:null,sig:""};
async function loadDb(){
  if(demo){$("dbInfo").textContent="โหมดจำลองไม่มีข้อมูลจากฐานข้อมูล สลับเป็น ข้อมูลจริง เพื่อดู";return}
  const lim=+$("dbLimit").value;
  const q="table="+DB.table+"&limit="+lim+"&offset="+(DB.page*lim)+"&event="+encodeURIComponent($("dbEvent").value)+"&device="+($("dbOnly").checked?1:0);
  try{
    const d=await fetch("/api/db?"+q).then(r=>r.json());
    if(d.db_error)throw new Error(d.db_error);
    DB.data=d;
    const sig=JSON.stringify([d.total,d.rows,DB.table,DB.page]);
    $("dbInfo").textContent="ตาราง "+d.table+" · ทั้งหมด "+d.total+" แถว · แสดงแถว "+(d.rows.length?d.offset+1:0)+"-"+(d.offset+d.rows.length);
    if(sig===DB.sig)return;DB.sig=sig;renderDb(d);
  }catch(e){$("dbInfo").innerHTML='<span class="err">'+esc(e.message)+'</span>'}
}
function dbCell(v){
  if(v===null||v===undefined)return '<span class="sub">null</span>';
  if(typeof v==="object"){const j=JSON.stringify(v);return "<details><summary>"+esc(j.slice(0,50))+(j.length>50?"…":"")+"</summary><pre>"+esc(JSON.stringify(v,null,2))+"</pre></details>"}
  if(typeof v==="string"&&/^\d{4}-\d\d-\d\dT/.test(v))return '<span title="'+esc(v)+'">'+esc(fmt(v))+"</span>";
  return esc(v);
}
function renderDb(d){
  $("dbHead").innerHTML="<tr>"+d.columns.map(c=>"<th>"+esc(c)+"</th>").join("")+"</tr>";
  $("dbBody").innerHTML=d.rows.map(r=>"<tr>"+d.columns.map(c=>"<td>"+dbCell(r[c])+"</td>").join("")+"</tr>").join("")||'<tr><td colspan="'+Math.max(1,d.columns.length)+'">ไม่มีข้อมูล</td></tr>';
}
function resetDb(){DB.page=0;DB.sig="";loadDb()}
$("dbTabs").onclick=e=>{const t=e.target.dataset&&e.target.dataset.t;if(!t)return;DB.table=t;[...$("dbTabs").children].forEach(b=>b.classList.toggle("active",b.dataset.t===t));$("dbEvent").style.display=t==="machine_logs"?"":"none";resetDb()};
["dbEvent","dbLimit","dbOnly"].forEach(id=>$(id).addEventListener("change",resetDb));
$("dbPrev").onclick=()=>{if(DB.page>0){DB.page--;DB.sig="";loadDb()}};
$("dbNext").onclick=()=>{if(DB.data&&(DB.page+1)*DB.data.limit<DB.data.total){DB.page++;DB.sig="";loadDb()}};
$("dbCsv").onclick=()=>{
  if(!DB.data)return;const d=DB.data;
  const q=v=>{if(v===null||v===undefined)return "";const s=typeof v==="object"?JSON.stringify(v):String(v);return '"'+s.replace(/"/g,'""')+'"'};
  const csv=[d.columns.map(q).join(",")].concat(d.rows.map(r=>d.columns.map(c=>q(r[c])).join(","))).join("\n");
  const a=document.createElement("a");a.href=URL.createObjectURL(new Blob(["\ufeff"+csv],{type:"text/csv;charset=utf-8"}));a.download=d.table+".csv";a.click();
};

// ---------- โหมดจำลอง ----------
function dLog(m,c){D.extra.push({t:D.v,m,c:c||""});if(D.extra.length>40)D.extra.shift()}
function dPulse(){
  if(D.alarm){dLog("มี Alarm อยู่ เครื่องไม่ส่ง pulse","a");draw();return}
  if(D.pulses.length&&D.v-D.pulses[D.pulses.length-1]<1000)return;
  D.pulses.push(D.v);draw();
}
function dTick(){
  const speed=+$("speed").value||60;D.v+=200*speed;
  if(D.auto&&!D.alarm){
    if(D.next===null)D.next=D.v+1000;
    if(D.v>=D.next){dPulse();let f=1+(Math.random()*0.1-0.05);if(D.slow){f=1.3;D.slow=false;$("bSlow").classList.remove("on")}D.next=D.v+cfg.std*1000*f}
  }
  draw();
}
$("bPulse").onclick=dPulse;
$("bAuto").onclick=()=>{D.auto=!D.auto;D.next=null;$("bAuto").textContent="เครื่องเดินอัตโนมัติ: "+(D.auto?"เปิด":"ปิด");$("bAuto").classList.toggle("on",D.auto);dLog(D.auto?"เริ่มจำลองเครื่องเดิน":"หยุดจำลอง (เครื่องไม่ส่ง pulse)")};
$("bSlow").onclick=()=>{D.slow=!D.slow;$("bSlow").classList.toggle("on",D.slow);if(D.slow)dLog("ตั้งให้ไซเคิลถัดไปช้า (ใช้ได้กับโหมดอัตโนมัติ)")};
$("bAlarm").onclick=()=>{D.alarm=!D.alarm;D.next=null;$("bAlarm").textContent="Alarm: "+(D.alarm?"เปิด":"ปิด");$("bAlarm").classList.toggle("on",D.alarm);dLog(D.alarm?"Alarm เกิดขึ้น":"Alarm หยุดแล้ว",D.alarm?"a":"g")};
$("bReset").onclick=()=>{D.v=Date.now();D.pulses=[];D.extra=[];D.next=null;D.slow=false;D.alarm=false;lastCount=null;$("bSlow").classList.remove("on");$("bAlarm").classList.remove("on");$("bAlarm").textContent="Alarm: ปิด";draw()};

function setMode(x){
  demo=x;lastCount=null;
  $("btnDemo").classList.toggle("active",demo);$("btnLive").classList.toggle("active",!demo);
  ["bPulse","bAuto","bSlow","bAlarm","bReset"].forEach(id=>$(id).disabled=!demo);
  ["bCount","bCountAll"].forEach(id=>$(id).disabled=demo);
  $("simNote").textContent=demo?"โหมดจำลอง: ค่าทั้งหมดเป็นข้อมูลสมมติ ใช้ความเร็วเวลาจำลอง 60x เพื่อดูไซเคิลยาว 4 นาทีใน 4 วินาที":"ปุ่มจำลองใช้ได้เฉพาะในโหมดจำลอง ตอนนี้แสดงข้อมูลจริงจากฐานข้อมูล";
  readCfg();
  if(demo){$("warnBanner").style.display="none";draw()}else load();
  DB.sig="";loadDb();
}
$("btnLive").onclick=()=>setMode(false);$("btnDemo").onclick=()=>setMode(true);

load();loadDb();
setInterval(()=>{load();loadDb()},3000);
setInterval(()=>{if(demo)dTick()},200);
setInterval(()=>{if(!demo)draw()},1000);
</script>
</body>
</html>
"""


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=False)