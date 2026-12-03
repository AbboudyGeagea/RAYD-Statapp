"""Send one HL7 message over MLLP and print the ACK code (AA, AE, AR or NO-ACK).
Usage: python3 hl7_send.py HOST PORT FILE"""
import socket
import sys

host, port, path = sys.argv[1], int(sys.argv[2]), sys.argv[3]
with open(path, encoding="utf-8", errors="replace") as fh:
    msg = fh.read().replace("\r\n", "\r").replace("\n", "\r").strip() + "\r"

try:
    with socket.create_connection((host, port), timeout=15) as s:
        s.sendall(b"\x0b" + msg.encode("utf-8") + b"\x1c\r")
        data = b""
        while b"\x1c" not in data:
            chunk = s.recv(4096)
            if not chunk:
                break
            data += chunk
except OSError as e:
    print(f"NO-ACK ({e})")
    sys.exit(0)

ack = data.decode("utf-8", errors="replace").replace("\n", "\r")
msa = next((line for line in ack.split("\r") if line.startswith("MSA")), "")
print(msa.split("|")[1] if "|" in msa else "NO-ACK")
