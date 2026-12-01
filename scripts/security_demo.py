import _path  # noqa: F401
import json
import os
import socket
import struct
import time

from _cluster import LocalCluster
from client.api import SwarmClient
from common import config
from common.protocol import AuthError, ConnectionClosed, ProtocolError, recv_msg, send_msg


def step(title: str) -> None:
    print(f"\n== {title}")


if __name__ == "__main__":
    with LocalCluster(1, env={"SWARM_BAN_SECONDS": "8", "SWARM_AUTH_MAX_FAILURES": "5"}) as c:
        step("1. client with the WRONG secret")
        try:
            with SwarmClient("127.0.0.1", c.tcp, secret=b"wrong-secret"):
                pass
        except (AuthError, ConnectionClosed, ProtocolError) as exc:
            print("   refused:", exc)

        step("2. oversized frame before authentication (declares 1 GB)")
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(5)
        s.connect(("127.0.0.1", c.tcp))
        recv_msg(s)
        s.sendall(struct.pack(">I", 1_000_000_000))
        try:
            print("   server reply:", recv_msg(s))
            print("   connection closed by server:", s.recv(1) == b"")
        except (ConnectionClosed, OSError):
            print("   connection dropped by server")
        s.close()

        step("3. role 'client' tries a worker-only message")
        time.sleep(1)
        try:
            with SwarmClient("127.0.0.1", c.tcp) as cli:
                cli.request({"type": "get_task"})
        except ProtocolError as exc:
            print("   refused:", exc)

        step("4. path traversal in the file name")
        try:
            with SwarmClient("127.0.0.1", c.tcp) as cli:
                cli.submit("wordcount", "../../etc/passwd")
        except ProtocolError as exc:
            print("   refused:", exc)

        step("5. brute force: repeated bad logins => the IP gets banned")
        for i in range(6):
            try:
                with SwarmClient("127.0.0.1", c.tcp, secret=b"guess-%d" % i):
                    pass
            except Exception as exc:
                print(f"   attempt {i + 1}: {type(exc).__name__}")
        try:
            with SwarmClient("127.0.0.1", c.tcp):
                print("   (not banned?)")
        except Exception as exc:
            print("   even the right secret is now refused:", type(exc).__name__)
        print("   audit log:", os.path.join(config.LOG_DIR, "audit.log"))
    print("\nTLS check: run the coordinator with --tls and connect without it => the handshake fails.")
