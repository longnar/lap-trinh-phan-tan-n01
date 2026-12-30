import json
import sqlite3
import socket
import sys
import threading
from xmlrpc.server import SimpleXMLRPCServer

from common import TCP_HOST, TCP_PORT, UDP_PORT, RPC_PORT, send_json, recv_json


DB_PATH = "vehicle_messages.db"
vehicle_state = {}
vehicle_history = {}
subscribers = {}
state_lock = threading.Lock()
subscriber_lock = threading.Lock()


def db_connect():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS queued_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            recipient TEXT NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    conn.commit()
    return conn


db = db_connect()


def publish_alert(payload):
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    dead = []
    with subscriber_lock:
        for name, sock in subscribers.items():
            try:
                sock.sendall(len(data).to_bytes(4, "big") + data)
            except OSError:
                dead.append(name)
        for name in dead:
            subscribers.pop(name, None)
    if subscribers:
        print(f"[PUB/SUB] Da gui canh bao den {len(subscribers)} subscriber")


def check_alerts(vehicle_id, sensor):
    alerts = []
    if sensor["temperature"] >= 105:
        alerts.append("NHIET DO DONG CO BAT THUONG")
    if sensor["fuel"] <= 15:
        alerts.append("NHIEU LIEU THAP")
    if any(float(value) < 180 or float(value) > 250 for value in sensor["tire_pressure"]):
        alerts.append("AP SUAT LOP BAT THUONG")
    for alert in alerts:
        publish_alert({
            "type": "warning",
            "vehicle_id": vehicle_id,
            "alert": alert,
            "sensor": sensor,
        })


def get_history(vehicle_id):
    with state_lock:
        return list(vehicle_history.get(vehicle_id, []))


def average_speed(vehicle_id):
    history = get_history(vehicle_id)
    speeds = [float(item["speed"]) for item in history]
    return round(sum(speeds) / len(speeds), 2) if speeds else 0.0


def fuel_consumption(vehicle_id, distance_km):
    history = get_history(vehicle_id)
    if not history:
        return 0.0
    average_fuel_use = sum(
        float(item["fuel_consumption"])
        for item in history
    ) / len(history)
    return round(average_fuel_use * float(distance_km), 3)


def estimated_time(vehicle_id, distance_km):
    speed = average_speed(vehicle_id)
    if speed <= 0:
        return 0.0
    return round(float(distance_km) / speed, 3)


def register_rpc_methods():
    rpc = SimpleXMLRPCServer((TCP_HOST, RPC_PORT), allow_none=True)
    rpc.register_function(average_speed, "average_speed")
    rpc.register_function(fuel_consumption, "fuel_consumption")
    rpc.register_function(estimated_time, "estimated_time")
    rpc.register_function(lambda: "RPC Server dang hoat dong", "ping")
    print(f"[RPC] Dang lang nghe tai {TCP_HOST}:{RPC_PORT}")
    rpc.serve_forever()


def udp_sensor_server():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((TCP_HOST, UDP_PORT))
    print(f"[UDP] Nhận cảm biến tai {TCP_HOST}:{UDP_PORT}")
    while True:
        data, address = sock.recvfrom(65535)
        try:
            sensor = json.loads(data.decode("utf-8"))
            vehicle_id = sensor["vehicle_id"]
            with state_lock:
                vehicle_state[vehicle_id] = sensor
                vehicle_history.setdefault(vehicle_id, []).append(sensor)
                if len(vehicle_history[vehicle_id]) > 100:
                    vehicle_history[vehicle_id].pop(0)
            print(
                f"[UDP] {vehicle_id}: toc do={sensor['speed']} km/h, "
                f"nhiet={sensor['temperature']} C, nhien lieu={sensor['fuel']}%"
            )
            check_alerts(vehicle_id, sensor)
        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            print(f"[UDP] Du lieu khong hop le tu {address}: {exc}")


def handle_tcp_client(conn, address):
    try:
        while True:
            request = recv_json(conn)
            if request is None:
                break
            kind = request.get("type")
            vehicle_id = request.get("vehicle_id", "unknown")

            if kind == "maintenance":
                print(f"[TCP] Yeu cau bao duong tu {vehicle_id}: {request}")
                send_json(conn, {
                    "type": "maintenance_ack",
                    "vehicle_id": vehicle_id,
                    "status": "accepted",
                    "message": "Trung tam da nhan yeu cau bao duong.",
                })

            elif kind == "stream":
                sensor = request.get("sensor", {})
                with state_lock:
                    vehicle_state[vehicle_id] = sensor
                    vehicle_history.setdefault(vehicle_id, []).append(sensor)
                print(
                    f"[STREAM] {vehicle_id}: toc do={sensor.get('speed')} km/h "
                    f"nhiet={sensor.get('temperature')} C"
                )
                check_alerts(vehicle_id, sensor)

            elif kind == "subscribe":
                name = request.get("subscriber", f"subscriber-{address[1]}")
                with subscriber_lock:
                    subscribers[name] = conn
                send_json(conn, {
                    "type": "subscribed",
                    "subscriber": name,
                    "message": "Da dang ky nhan canh bao.",
                })

            elif kind == "queue_message":
                recipient = request.get("recipient", "all")
                with db:
                    cursor = db.execute(
                        "INSERT INTO queued_messages(recipient, payload, created_at) "
                        "VALUES (?, ?, datetime('now'))",
                        (recipient, json.dumps(request.get("payload", {}), ensure_ascii=False)),
                    )
                send_json(conn, {
                    "type": "queued_ack",
                    "message_id": cursor.lastrowid,
                    "status": "stored",
                })

            elif kind == "pull_messages":
                recipient = request.get("recipient", "all")
                rows = db.execute(
                    "SELECT id, payload, created_at FROM queued_messages "
                    "WHERE recipient=? ORDER BY id",
                    (recipient,),
                ).fetchall()
                send_json(conn, {
                    "type": "messages",
                    "messages": [
                        {"id": row[0], "payload": json.loads(row[1]), "created_at": row[2]}
                        for row in rows
                    ],
                })

            elif kind == "ack_messages":
                ids = request.get("ids", [])
                if ids:
                    placeholders = ",".join("?" for _ in ids)
                    with db:
                        db.execute(
                            f"DELETE FROM queued_messages WHERE id IN ({placeholders})",
                            ids,
                        )
                send_json(conn, {"type": "messages_ack", "deleted": len(ids)})

            else:
                send_json(conn, {"type": "error", "message": "Loai yeu cau khong ho tro"})
    except (ConnectionResetError, BrokenPipeError, json.JSONDecodeError):
        pass
    finally:
        with subscriber_lock:
            subscribers.pop(next((k for k, v in subscribers.items() if v is conn), ""), None)
        conn.close()


def tcp_server():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((TCP_HOST, TCP_PORT))
    sock.listen()
    print(f"[TCP] Dang lang nghe tai {TCP_HOST}:{TCP_PORT}")
    while True:
        conn, address = sock.accept()
        threading.Thread(
            target=handle_tcp_client,
            args=(conn, address),
            daemon=True,
        ).start()


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    threads = [
        threading.Thread(target=tcp_server, daemon=True),
        threading.Thread(target=udp_sensor_server, daemon=True),
        threading.Thread(target=register_rpc_methods, daemon=True),
    ]
    for thread in threads:
        thread.start()

    print("=== TRUNG TAM GIAM SAT XE ===")
    print("TCP: 9000 | UDP: 9001 | RPC: 8010")
    print("Nhan Ctrl+C de dung server.")
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        print("\nDang dung server...")


if __name__ == "__main__":
    main()
