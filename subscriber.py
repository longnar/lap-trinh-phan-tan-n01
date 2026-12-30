import argparse
import socket
import sys

from common import TCP_HOST, TCP_PORT, recv_json, send_json


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Subscriber nhan canh bao")
    parser.add_argument("--name", default="DISPLAY-01")
    args = parser.parse_args()

    with socket.create_connection((TCP_HOST, TCP_PORT), timeout=3) as sock:
        send_json(sock, {"type": "subscribe", "subscriber": args.name})
        response = recv_json(sock)
        print("[SUB]", response)
        print("Dang cho canh bao. Nhan Ctrl+C de thoat.")
        try:
            while True:
                message = recv_json(sock)
                if message is None:
                    print("[SUB] Mat ket noi toi server.")
                    break
                print(
                    f"[CANH BAO] {message['vehicle_id']} - "
                    f"{message['alert']} - sensor={message['sensor']}"
                )
        except KeyboardInterrupt:
            print("\n[SUB] Da ngat dang ky.")


if __name__ == "__main__":
    main()
