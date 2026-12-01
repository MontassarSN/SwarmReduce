"""Open a TCP connection and run the HMAC login (used by workers and clients)."""
import socket

from common import config
from common.protocol import AuthError, ProtocolError, recv_msg, send_msg
from common.security import client_ssl_context, compute_mac, verify_mac


def connect_authenticated(host, port, role, name, secret=None, tls=False,
                          cert_dir=config.CERT_DIR, timeout=30.0):
    """TCP connect + mutual HMAC. The secret itself is never sent."""
    secret = secret or config.role_secret(role)
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect((host, port))
        if tls:
            # ssl: optional TLS wrapper around the same TCP socket.
            sock = client_ssl_context(cert_dir).wrap_socket(sock, server_hostname=host)
        challenge = recv_msg(sock)
        if challenge.get("type") != "challenge" or not isinstance(challenge.get("nonce"), str):
            raise ProtocolError("expected a challenge from the server")
        nonce = challenge["nonce"]
        send_msg(sock, {"type": "auth", "role": role, "name": name,
                        "mac": compute_mac(secret, nonce, role, name)})
        reply = recv_msg(sock)
        if reply.get("type") != "auth_ok":
            raise AuthError(reply.get("reason", "authentication refused"))
        if not verify_mac(secret, str(reply.get("proof", "")), "server", nonce, role, name):
            raise AuthError("server failed to prove it knows the secret")
        return sock, reply
    except BaseException:
        sock.close()
        raise
