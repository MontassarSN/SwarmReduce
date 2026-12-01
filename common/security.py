import hashlib
import hmac
import os
import ssl
import threading
import time


def valid_name(name):
    """Worker/client names: letters, digits, '_' and '-', length 1..32."""
    if not name or len(name) > 32:
        return False
    for c in name:
        if not (c.isalnum() or c in "_-"):
            return False
    return True


def valid_filename(name):
    """File names inside data/: no path separators, no leading '.'."""
    if not name or len(name) > 100 or name.startswith("."):
        return False
    for c in name:
        if not (c.isalnum() or c in "_.-"):
            return False
    return True


def make_nonce():
    """Fresh random challenge so an old HMAC cannot be replayed."""
    return os.urandom(16).hex()


def compute_mac(secret, *parts):
    """HMAC-SHA256 over the parts joined with '|'."""
    return hmac.new(secret, "|".join(parts).encode("utf-8"), hashlib.sha256).hexdigest()


def verify_mac(secret, mac, *parts):
    """Compare HMACs in constant time."""
    return hmac.compare_digest(compute_mac(secret, *parts), mac)


def server_ssl_context(cert_dir):
    """TLS for the coordinator (certificate from scripts/gen_certs.py)."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(os.path.join(cert_dir, "server.crt"),
                        os.path.join(cert_dir, "server.key"))
    return ctx


def client_ssl_context(cert_dir):
    """TLS for workers/clients: trust only our own certificate."""
    ctx = ssl.create_default_context(ssl.Purpose.SERVER_AUTH,
                                     cafile=os.path.join(cert_dir, "server.crt"))
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    return ctx


def safe_data_path(filename, data_dir):
    """Stay inside data_dir (blocks '../' and missing files)."""
    if not valid_filename(filename):
        raise ValueError("invalid file name (only letters, digits, '_', '-', '.' are allowed)")
    path = os.path.realpath(os.path.join(data_dir, filename))
    if os.path.dirname(path) != os.path.realpath(data_dir) or not os.path.isfile(path):
        raise ValueError("file %r not found in the data directory" % filename)
    return path


class RateLimiter:
    """Ban an IP after too many failed logins in a time window (protected by a Lock)."""

    def __init__(self, max_failures, window, ban_seconds):
        self._lock = threading.Lock()
        self._failures = {}   # ip -> list of timestamps
        self._banned = {}     # ip -> ban-until timestamp
        self.max_failures = max_failures
        self.window = window
        self.ban_seconds = ban_seconds

    def is_banned(self, ip):
        with self._lock:
            until = self._banned.get(ip)
            if until is None:
                return False
            if until > time.time():
                return True
            del self._banned[ip]
            return False

    def record_failure(self, ip):
        """Return True if this failure triggered a new ban."""
        now = time.time()
        with self._lock:
            times = self._failures.setdefault(ip, [])
            times.append(now)
            self._failures[ip] = [t for t in times if t >= now - self.window]
            if len(self._failures[ip]) >= self.max_failures:
                self._banned[ip] = now + self.ban_seconds
                self._failures[ip] = []
                return True
            return False

    def record_success(self, ip):
        with self._lock:
            self._failures.pop(ip, None)

    def banned_list(self):
        now = time.time()
        with self._lock:
            out = []
            for ip, t in self._banned.items():
                if t > now:
                    out.append({"ip": ip, "seconds_left": round(t - now, 1)})
            return out


class ConnectionLimiter:
    """Cap total connections with a Semaphore, and cap per IP with a Lock + dict."""

    def __init__(self, max_total, max_per_ip):
        self._slots = threading.Semaphore(max_total)
        self._lock = threading.Lock()
        self._per_ip = {}
        self.max_per_ip = max_per_ip

    def try_acquire(self, ip):
        if not self._slots.acquire(False):
            return False
        with self._lock:
            if self._per_ip.get(ip, 0) >= self.max_per_ip:
                self._slots.release()
                return False
            self._per_ip[ip] = self._per_ip.get(ip, 0) + 1
        return True

    def release(self, ip):
        with self._lock:
            self._per_ip[ip] = max(0, self._per_ip.get(ip, 1) - 1)
        self._slots.release()
