"""TCP messages: 4-byte length + UTF-8 JSON.
JSON is used instead of pickle on the network: pickle.loads on untrusted bytes
can run arbitrary code. JSON only produces dict/list/str/number data.
"""
import json
import socket

from common import config


class ProtocolError(Exception):
    """Malformed, oversized, unknown or unauthorised message."""


class ConnectionClosed(Exception):
    """The peer closed the connection."""


class AuthError(Exception):
    """Authentication failed (wrong secret, banned, bad server proof)."""


# Expected fields for each request the coordinator accepts.
REQUEST_SCHEMAS = {
    "auth": {"role": str, "name": str, "mac": str},
    "get_task": {},
    "result": {"job_id": str, "task_id": str, "attempt": int, "output": dict, "duration": (int, float)},
    "task_error": {"job_id": str, "task_id": str, "attempt": int, "error": str},
    "submit_job": {"job": str, "file": str, "params": dict},
    "job_status": {"job_id": str},
    "get_result": {"job_id": str},
    "list_jobs": {},
    "stats": {},
}

PERMISSIONS = {
    "worker": {"get_task", "result", "task_error"},
    "client": {"submit_job", "job_status", "get_result", "list_jobs"},
    "admin": {"submit_job", "job_status", "get_result", "list_jobs", "stats"},
}


def send_all(sock, data):
    """Send every byte. TCP send() may write only part of the buffer."""
    already = 0
    while already < len(data):
        n = sock.send(data[already:])
        if n == 0:
            raise ConnectionClosed("socket connection broken")
        already += n


def recv_exact(sock, size):
    """Receive exactly size bytes. TCP recv() may return fewer bytes than asked."""
    buf = b""
    while len(buf) < size:
        chunk = sock.recv(min(65536, size - len(buf)))
        if not chunk:
            raise ConnectionClosed("peer closed the connection")
        buf += chunk
    return buf


def send_msg(sock, message):
    """Send one JSON object as a framed message (never send None)."""
    body = json.dumps(message).encode("utf-8")
    if len(body) > config.MAX_FRAME_BYTES:
        raise ProtocolError("frame too large (%d bytes)" % len(body))
    header = len(body).to_bytes(4, "big")
    send_all(sock, header + body)


def recv_msg(sock, max_bytes=None):
    """Receive one framed JSON object."""
    limit = max_bytes if max_bytes is not None else config.MAX_FRAME_BYTES
    length = int.from_bytes(recv_exact(sock, 4), "big")
    if length == 0 or length > limit:
        raise ProtocolError("invalid frame length %d" % length)
    body = recv_exact(sock, length)
    try:
        message = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise ProtocolError("frame is not valid JSON")
    if not isinstance(message, dict) or not isinstance(message.get("type"), str):
        raise ProtocolError("frame must be a JSON object with a string 'type'")
    return message


def validate_request(message):
    schema = REQUEST_SCHEMAS.get(message.get("type"))
    if schema is None:
        raise ProtocolError("unknown message type %r" % message.get("type"))
    for field, kind in schema.items():
        value = message.get(field)
        if not isinstance(value, kind) or isinstance(value, bool):
            raise ProtocolError("field %r missing or of the wrong type" % field)
        if isinstance(value, str) and len(value) > 2000:
            raise ProtocolError("field %r too long" % field)


def check_permission(role, message_type):
    if message_type not in PERMISSIONS.get(role, set()):
        raise ProtocolError("role %r may not send %r" % (role, message_type))
