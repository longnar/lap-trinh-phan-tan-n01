import json
import socket
import struct


TCP_HOST = "127.0.0.1"
TCP_PORT = 9000
UDP_PORT = 9001
RPC_PORT = 8010
DIRECT_UDP_PORT = 9100


def recv_exact(sock, size):
    chunks = []
    remaining = size
    while remaining:
        chunk = sock.recv(remaining)
        if not chunk:
            return None
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def send_json(sock, payload):
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    sock.sendall(struct.pack("!I", len(data)) + data)


def recv_json(sock):
    header = recv_exact(sock, 4)
    if header is None:
        return None
    size = struct.unpack("!I", header)[0]
    data = recv_exact(sock, size)
    if data is None:
        return None
    return json.loads(data.decode("utf-8"))


def send_udp(host, port, payload):
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.sendto(data, (host, port))
