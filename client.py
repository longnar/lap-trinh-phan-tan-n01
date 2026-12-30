import argparse
import random
import socket
import sys
import threading
import time
import xmlrpc.client

from common import (
    TCP_HOST,
    TCP_PORT,
    UDP_PORT,
    RPC_PORT,
    DIRECT_UDP_PORT,
    recv_json,
    send_json,
    send_udp,
)


def tcp_request(payload):
    with socket.create_connection((TCP_HOST, TCP_PORT), timeout=3) as sock:
        send_json(sock, payload)
        return recv_json(sock)


def make_sensor(vehicle_id, fuel=70.0):
    return {
        "vehicle_id": vehicle_id,
        "speed": round(random.uniform(30, 100), 1),
        "temperature": round(random.uniform(85, 115), 1),
        "fuel": round(random.uniform(max(5, fuel - 2), fuel), 1),
        "tire_pressure": [
            round(random.uniform(175, 255), 1),
            round(random.uniform(175, 255), 1),
            round(random.uniform(175, 255), 1),
            round(random.uniform(175, 255), 1),
        ],
        "fuel_consumption": round(random.uniform(0.05, 0.12), 3),
        "timestamp": time.time(),
    }


def direct_listener(port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((TCP_HOST, port))
    sock.settimeout(0.5)
    print(f"[Direct UDP] Dang lang nghe tai port {port}")
    while True:
        try:
            data, address = sock.recvfrom(65535)
            print(f"\n[Direct UDP] Tin tu {address}: {data.decode('utf-8')}")
            print("Chon muc> ", end="", flush=True)
        except socket.timeout:
            continue
        except KeyboardInterrupt:
            break


def rpc_demo(vehicle_id, distance):
    with xmlrpc.client.ServerProxy(f"http://{TCP_HOST}:{RPC_PORT}", allow_none=True) as rpc:
        print("[RPC] ping:", rpc.ping())
        print("[RPC] toc do trung binh:", rpc.average_speed(vehicle_id), "km/h")
        print("[RPC] muc tieu thu nhien lieu:", rpc.fuel_consumption(vehicle_id, distance), "lit")
        print("[RPC] thoi gian du kien:", rpc.estimated_time(vehicle_id, distance), "gio")


def stream_demo(vehicle_id, seconds, interval):
    with socket.create_connection((TCP_HOST, TCP_PORT), timeout=3) as sock:
        start = time.monotonic()
        count = 0
        fuel = 70.0
        while time.monotonic() - start < seconds:
            sensor = make_sensor(vehicle_id, fuel)
            fuel = sensor["fuel"]
            send_json(sock, {"type": "stream", "vehicle_id": vehicle_id, "sensor": sensor})
            count += 1
            print(
                f"[STREAM] gui lan {count}: speed={sensor['speed']} km/h, "
                f"temp={sensor['temperature']} C"
            )
            time.sleep(interval)
        print(f"[STREAM] Da gui {count} ban tin")


def print_menu():
    print("\n=== CHUONG TRINH O TO CLIENT ===")
    print("1. Gui yeu cau bao duong qua TCP")
    print("2. Gui du lieu cam bien qua UDP")
    print("3. Goi RPC tinh toan")
    print("4. Truyen lien tuc qua TCP Stream")
    print("5. Gui tin nhan truc tiep (UDP tam thoi)")
    print("6. Gui tin nhan vao hang doi ben vung")
    print("7. Lay tin nhan tu hang doi")
    print("8. Gui canh bao thu cong")
    print("0. Thoat")


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Vehicle client demo")
    parser.add_argument("--vehicle-id", default="XE-001")
    parser.add_argument("--listen-port", type=int, default=DIRECT_UDP_PORT)
    args = parser.parse_args()

    listener = threading.Thread(
        target=direct_listener,
        args=(args.listen_port,),
        daemon=True,
    )
    listener.start()

    while True:
        print_menu()
        choice = input("Chon muc> ").strip()
        try:
            if choice == "0":
                break
            if choice == "1":
                response = tcp_request({
                    "type": "maintenance",
                    "vehicle_id": args.vehicle_id,
                    "issue": "Kiem tra tang ap va phanh",
                })
                print("[TCP]", response)
            elif choice == "2":
                sensor = make_sensor(args.vehicle_id)
                send_udp(TCP_HOST, UDP_PORT, sensor)
                print("[UDP] Da gui sensor:", sensor)
            elif choice == "3":
                rpc_demo(args.vehicle_id, float(input("Nhap quang duong (km): ").strip() or "50"))
            elif choice == "4":
                stream_demo(
                    args.vehicle_id,
                    int(input("So giay truyen (mac dinh 10): ").strip() or "10"),
                    float(input("Khoang cach gui (giay, mac dinh 1): ").strip() or "1"),
                )
            elif choice == "5":
                message = input("Noi dung tin nhan: ").strip()
                port = int(input(f"UDP port nguoi nhan (mac dinh {DIRECT_UDP_PORT + 1}): ").strip() or str(DIRECT_UDP_PORT + 1))
                send_udp(TCP_HOST, port, {"from": args.vehicle_id, "message": message})
                print("[Direct UDP] Da gui tin nhan tam thoi")
            elif choice == "6":
                message = input("Noi dung tin nhan can luu: ").strip()
                recipient = input("Ten nguoi nhan (vi du SERVER-01): ").strip() or "SERVER-01"
                response = tcp_request({
                    "type": "queue_message",
                    "vehicle_id": args.vehicle_id,
                    "recipient": recipient,
                    "payload": {
                        "from": args.vehicle_id,
                        "message": message,
                        "timestamp": time.time(),
                    },
                })
                print("[Queue]", response)
            elif choice == "7":
                recipient = input("Ten nguoi nhan: ").strip() or "SERVER-01"
                response = tcp_request({
                    "type": "pull_messages",
                    "vehicle_id": args.vehicle_id,
                    "recipient": recipient,
                })
                print("[Queue]", response)
                if response["messages"]:
                    tcp_request({
                        "type": "ack_messages",
                        "vehicle_id": args.vehicle_id,
                        "ids": [item["id"] for item in response["messages"]],
                    })
            elif choice == "8":
                sensor = make_sensor(args.vehicle_id)
                sensor["temperature"] = 115.0
                sensor["fuel"] = 10.0
                sensor["tire_pressure"] = [170.0, 230.0, 230.0, 230.0]
                send_udp(TCP_HOST, UDP_PORT, sensor)
                print("[UDP] Da gui sensor canh bao:", sensor)
            else:
                print("Lua chon khong hop le.")
        except (OSError, ConnectionError, TimeoutError, ValueError, xmlrpc.client.Error) as exc:
            print("[LOI]", exc)


if __name__ == "__main__":
    main()
