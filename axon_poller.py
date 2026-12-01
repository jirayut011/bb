import time
import json
from datetime import datetime, timezone

import psycopg
import requests
from requests.auth import HTTPDigestAuth

# ---------- AXON ----------
AXON_URL = "http://172.16.3.37/cmd"
AXON_USER = "admin"      # username/password เดียวกับที่ล็อกอินหน้าเว็บ AXON
AXON_PASS = "admin"
DEVICE_ID = "2668"

# ---------- Database ----------
DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "Dam",
    "user": "postgres",
    "password": "020548"
}

POLL_INTERVAL = 2.0     # /cmd ช้า ~8 วินาที จึงไม่ต้องถี่
HEARTBEAT_SEC = 60
HTTP_TIMEOUT = 20

session = requests.Session()
session.auth = HTTPDigestAuth(AXON_USER, AXON_PASS)


def read_axon():
    r = session.post(
        AXON_URL,
        data='{"path":"get-monitoring"}',
        headers={"Content-Type": "text/plain"},
        timeout=HTTP_TIMEOUT,
    )
    r.raise_for_status()
    return r.json()


def update_device_status(conn, is_online, error_msg=None):
    now = datetime.now(timezone.utc)
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO device_status (device_id, is_online, last_seen, last_error)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (device_id) DO UPDATE SET
                is_online = EXCLUDED.is_online,
                last_seen = CASE WHEN EXCLUDED.is_online THEN EXCLUDED.last_seen ELSE device_status.last_seen END,
                last_error = EXCLUDED.last_error;
        """, (DEVICE_ID, is_online, now, error_msg))
    conn.commit()


def insert_machine_log(conn, di_list, relay_list, ai_list, ai_raw, event_type):
    payload = {
        "event": event_type,
        "di": {f"di{i+1}": di_list[i] for i in range(len(di_list))},
        "relay": {f"relay{i+1}": relay_list[i] for i in range(len(relay_list))},
        "analog": {f"ai{i+1}": ai_list[i] for i in range(len(ai_list))},
        "analog_raw": {f"ai{i+1}": ai_raw[i] for i in range(len(ai_raw))},
    }
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO machine_logs (device_id, di1, raw_payload)
            VALUES (%s, %s, %s::jsonb);
        """, (DEVICE_ID, di_list[0], json.dumps(payload)))
    conn.commit()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] บันทึก ({event_type}) -> di1={di_list[0]} | payload={payload}")


def to_int_list(values, n):
    return [int(v) for v in values[:n]]


def run_poller():
    last_digital_state = None
    last_heartbeat = 0
    first_read = True

    print(f"กำลังเชื่อมต่อ PostgreSQL (Dam) และดึงค่าจาก {AXON_URL}...")
    conn = psycopg.connect(**DB_CONFIG)

    while True:
        try:
            data = read_axon()

            if first_read:
                print("ข้อมูลดิบจาก AXON (ครั้งแรก):", data)
                first_read = False

            di_list = to_int_list(data["di"], 8)
            relay_list = to_int_list(data["relay"], 2)
            ai_list = [float(v) for v in data.get("ai", [])[:4]]
            ai_raw = [float(v) for v in data.get("aiRaw", [])[:4]]

            update_device_status(conn, is_online=True, error_msg=None)

            current_digital = tuple(di_list + relay_list)
            now_ts = time.time()

            if current_digital != last_digital_state:
                insert_machine_log(conn, di_list, relay_list, ai_list, ai_raw, "STATE_CHANGE")
                last_digital_state = current_digital
                last_heartbeat = now_ts
            elif (now_ts - last_heartbeat) >= HEARTBEAT_SEC:
                insert_machine_log(conn, di_list, relay_list, ai_list, ai_raw, "PERIODIC")
                last_heartbeat = now_ts

        except psycopg.OperationalError as db_err:
            print(f"การเชื่อมต่อ Database ขาดหาย กำลังเชื่อมต่อใหม่: {db_err}")
            time.sleep(3)
            conn = psycopg.connect(**DB_CONFIG)
        except Exception as e:
            print(f"แจ้งเตือนอุปกรณ์: {e}")
            try:
                update_device_status(conn, is_online=False, error_msg=str(e))
            except Exception as db_e:
                print(f"อัปเดตสถานะ offline ไม่สำเร็จ: {db_e}")
            time.sleep(3)

        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    run_poller()