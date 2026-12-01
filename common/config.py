import hashlib
import hmac
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _int(name, default):
    return int(os.environ.get(name, default))


def _float(name, default):
    return float(os.environ.get(name, default))


HOST = os.environ.get("SWARM_HOST", "127.0.0.1")
TCP_PORT = _int("SWARM_TCP_PORT", 9000)      # tasks, results, client commands
UDP_PORT = _int("SWARM_UDP_PORT", 9001)      # heartbeats (loss is acceptable)
DASH_PORT = _int("SWARM_DASH_PORT", 8080)    # read-only HTTP status page

DATA_DIR = os.environ.get("SWARM_DATA_DIR", os.path.join(ROOT, "data"))
RESULTS_DIR = os.environ.get("SWARM_RESULTS_DIR", os.path.join(ROOT, "results"))
LOG_DIR = os.environ.get("SWARM_LOG_DIR", os.path.join(ROOT, "logs"))
CERT_DIR = os.environ.get("SWARM_CERT_DIR", os.path.join(ROOT, "certs"))

MAX_FRAME_BYTES = _int("SWARM_MAX_FRAME", 16 * 1024 * 1024)
CHUNK_BYTES = _int("SWARM_CHUNK_KB", 2048) * 1024
NUM_PARTITIONS = _int("SWARM_PARTITIONS", 4)

HEARTBEAT_INTERVAL = _float("SWARM_HEARTBEAT_INTERVAL", 2.0)
HEARTBEAT_MISSED = _int("SWARM_HEARTBEAT_MISSED", 3)
TASK_TIMEOUT = _float("SWARM_TASK_TIMEOUT", 60.0)
MAX_ATTEMPTS = _int("SWARM_MAX_ATTEMPTS", 3)
MAX_CONCURRENT_JOBS = _int("SWARM_MAX_JOBS", 2)

MAX_CONNECTIONS = _int("SWARM_MAX_CONNECTIONS", 64)
MAX_CONN_PER_IP = _int("SWARM_MAX_CONN_PER_IP", 32)
AUTH_MAX_FAILURES = _int("SWARM_AUTH_MAX_FAILURES", 5)
AUTH_WINDOW = _float("SWARM_AUTH_WINDOW", 60.0)
BAN_SECONDS = _float("SWARM_BAN_SECONDS", 60.0)
HANDSHAKE_TIMEOUT = 10.0
IDLE_TIMEOUT = 120.0
ROLES = ("worker", "client", "admin")


def role_secret(role):
    """Per-role secret derived from SWARM_SECRET (the secret never travels on the wire)."""
    override = os.environ.get("SWARM_SECRET_%s" % role.upper())
    if override:
        return override.encode()
    master = os.environ.get("SWARM_SECRET", "swarm-demo-secret").encode()
    return hmac.new(master, role.encode(), hashlib.sha256).digest()
