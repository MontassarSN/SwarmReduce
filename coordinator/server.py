import argparse
import json
import logging
import socket
import ssl
import threading
import time

from common import config
from common.protocol import (ConnectionClosed, ProtocolError, check_permission, recv_msg, send_msg,
                             validate_request)
from common.security import (ConnectionLimiter, RateLimiter, compute_mac, make_nonce,
                             safe_data_path, server_ssl_context, valid_name, verify_mac)
from coordinator.dashboard import start_dashboard
from coordinator.events import AuditLog, EventBus, Metrics, console_notifier
from coordinator.registry import WorkerRegistry
from coordinator.scheduler import Scheduler
from jobs import JOBS

log = logging.getLogger("coordinator")


class Coordinator:
    def __init__(self, host=config.HOST, tcp_port=config.TCP_PORT,
                 udp_port=config.UDP_PORT, dash_port=config.DASH_PORT,
                 tls=False, cert_dir=config.CERT_DIR,
                 dash_token=None, scheduler=None):
        self.host = host
        self.tcp_port = tcp_port
        self.udp_port = udp_port
        self.dash_port = dash_port
        self.tls = tls
        self.dash_token = dash_token
        self.events = EventBus()
        self.metrics = Metrics()
        self.audit = AuditLog()
        self.scheduler = scheduler or Scheduler(self.events, self.metrics)
        self.scheduler.events = self.events
        self.scheduler.metrics = self.metrics
        self.registry = WorkerRegistry(config.HEARTBEAT_INTERVAL, config.HEARTBEAT_MISSED)
        self.rate_limiter = RateLimiter(config.AUTH_MAX_FAILURES, config.AUTH_WINDOW,
                                        config.BAN_SECONDS)
        self.conn_limiter = ConnectionLimiter(config.MAX_CONNECTIONS, config.MAX_CONN_PER_IP)
        self.ssl_ctx = server_ssl_context(cert_dir) if tls else None
        self.stop_event = threading.Event()  # stop flag shared by the server threads
        self.started_at = time.time()
        self._tcp_sock = None
        self._udp_sock = None
        self._http = None

    def start(self):
        self.events.add_notifier(console_notifier)
        self.events.start()

        self._tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._tcp_sock.bind((self.host, self.tcp_port))
        self._tcp_sock.listen(50)
        self.tcp_port = self._tcp_sock.getsockname()[1]

        self._udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._udp_sock.bind((self.host, self.udp_port))
        self.udp_port = self._udp_sock.getsockname()[1]

        threading.Thread(target=self._accept_loop, name="veilleur", daemon=True).start()
        threading.Thread(target=self._heartbeat_loop, name="udp-heartbeat", daemon=True).start()
        threading.Thread(target=self._monitor_loop, name="monitor", daemon=True).start()
        if self.dash_port is not None:
            self._http = start_dashboard(self, self.host, self.dash_port, self.dash_token)
            self.dash_port = self._http.server_address[1]
        self.events.publish(
            "coordinator_started",
            "Coordinator up: TCP%s %s, UDP %s, dashboard %s" % (
                "+TLS" if self.tls else "", self.tcp_port, self.udp_port, self.dash_port),
            "success")

    def serve_forever(self):
        self.start()
        try:
            while not self.stop_event.is_set():
                self.stop_event.wait(0.5)
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def stop(self):
        self.stop_event.set()
        for sock in (self._tcp_sock, self._udp_sock):
            if sock:
                try:
                    sock.close()
                except OSError:
                    pass
        if self._http:
            self._http.shutdown()
        self.events.stop()

    def _accept_loop(self):
        srv = self._tcp_sock
        srv.settimeout(1.0)
        while not self.stop_event.is_set():
            try:
                conn, addr = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            ip = addr[0]
            if self.rate_limiter.is_banned(ip):
                self.metrics.inc("banned_connections")
                conn.close()
                continue
            if not self.conn_limiter.try_acquire(ip):
                self.metrics.inc("connections_rejected")
                self.events.publish("conn_limit",
                                    "Connection from %s rejected (limit reached)" % ip,
                                    "warning")
                conn.close()
                continue
            threading.Thread(target=self._handle_connection, args=(conn, addr),
                             name="exec-%s" % addr[1], daemon=True).start()

    def _handle_connection(self, conn, addr):
        ip = addr[0]
        try:
            conn.settimeout(config.HANDSHAKE_TIMEOUT)
            if self.ssl_ctx is not None:
                conn = self.ssl_ctx.wrap_socket(conn, server_side=True)
            identity = self._authenticate(conn, ip)
            if identity is None:
                return
            role, name, nonce = identity
            if role == "worker":
                self._serve_worker(conn, ip, name, nonce)
            else:
                self._serve_client(conn, ip, role, name, nonce)
        except ssl.SSLError as exc:
            self._auth_failure(ip, "TLS handshake failed (%s)" % (exc.reason or exc), None)
        except (ConnectionClosed, ProtocolError, OSError) as exc:
            log.debug("connection %s closed: %s", addr, exc)
        finally:
            self.conn_limiter.release(ip)
            try:
                conn.close()
            except OSError:
                pass

    def _authenticate(self, conn, ip):
        nonce = make_nonce()
        send_msg(conn, {"type": "challenge", "nonce": nonce})
        try:
            msg = recv_msg(conn, max_bytes=4096)
            if msg["type"] != "auth":
                raise ProtocolError("first message must be 'auth'")
            validate_request(msg)
        except ProtocolError as exc:
            self._auth_failure(ip, "malformed handshake (%s)" % exc, conn)
            return None
        role, name, mac = msg["role"], msg["name"], msg["mac"]
        if role not in config.ROLES or not valid_name(name):
            self._auth_failure(ip, "invalid role or name", conn)
            return None
        if not verify_mac(config.role_secret(role), mac, nonce, role, name):
            self._auth_failure(ip, "bad credentials for role %r" % role, conn)
            return None
        self.rate_limiter.record_success(ip)
        return role, name, nonce

    def _auth_failure(self, ip, reason, conn):
        self.metrics.inc("auth_failures")
        self.audit.log(ip, "-", "auth_failure", reason)
        self.events.publish("auth_failure",
                            "Authentication failure from %s: %s" % (ip, reason), "warning")
        if conn is not None:
            try:
                send_msg(conn, {"type": "auth_fail", "reason": "authentication failed"})
            except (OSError, ProtocolError, ConnectionClosed):
                pass
        if self.rate_limiter.record_failure(ip):
            self.audit.log(ip, "-", "ip_banned", "%ss" % config.BAN_SECONDS)
            self.events.publish(
                "ip_banned",
                "%s banned for %.0fs after repeated authentication failures" % (
                    ip, config.BAN_SECONDS),
                "error")

    def _auth_ok(self, conn, role, name, nonce, extra=None):
        proof = compute_mac(config.role_secret(role), "server", nonce, role, name)
        msg = {"type": "auth_ok", "role": role, "proof": proof}
        if extra:
            msg.update(extra)
        send_msg(conn, msg)

    def _serve_worker(self, conn, ip, name, nonce):
        conn.settimeout(config.TASK_TIMEOUT + 30)
        worker_id = self.registry.register(name, ip, conn)
        self._auth_ok(conn, "worker", name, nonce, extra={"worker_id": worker_id})
        self.audit.log(ip, name, "worker_registered", worker_id)
        self.events.publish("worker_joined", "Worker %s joined from %s" % (worker_id, ip),
                            "info", worker_id=worker_id)
        try:
            while True:
                msg = recv_msg(conn)
                validate_request(msg)
                check_permission("worker", msg["type"])
                if msg["type"] == "get_task":
                    if self.stop_event.is_set():
                        send_msg(conn, {"type": "shutdown"})
                        return
                    self._dispatch(conn, worker_id)
                elif msg["type"] == "result":
                    accepted = self.scheduler.complete(
                        worker_id, msg["task_id"], msg["attempt"], msg["output"])
                    self.registry.task_done(worker_id, msg["duration"], accepted)
                    send_msg(conn, {"type": "ack", "accepted": accepted})
                elif msg["type"] == "task_error":
                    self.scheduler.fail(worker_id, msg["task_id"], msg["attempt"],
                                        msg["error"][:200])
                    self.registry.task_done(worker_id, 0.0, False)
                    send_msg(conn, {"type": "ack", "accepted": False})
        except (ConnectionClosed, ProtocolError, OSError) as exc:
            log.debug("worker %s connection ended: %s", worker_id, exc)
        finally:
            if self.registry.mark_dead(worker_id):
                self.events.publish("worker_lost", "Worker %s disconnected" % worker_id,
                                    "warning", worker_id=worker_id)
            self.scheduler.worker_lost(worker_id)

    def _dispatch(self, conn, worker_id):
        task = self.scheduler.next_task(worker_id, timeout=2.0)
        if task is None:
            send_msg(conn, {"type": "no_task"})
            return
        try:
            payload = self.scheduler.build_payload(task)
        except Exception as exc:
            self.scheduler.fail(worker_id, task.task_id, task.attempts,
                                "payload error: %s" % exc)
            send_msg(conn, {"type": "no_task"})
            return
        self.registry.assign(worker_id, task.task_id)
        try:
            send_msg(conn, payload)
        except ProtocolError as exc:
            self.scheduler.fail(worker_id, task.task_id, task.attempts,
                                "payload error: %s" % exc)
            send_msg(conn, {"type": "no_task"})

    def _serve_client(self, conn, ip, role, name, nonce):
        conn.settimeout(config.IDLE_TIMEOUT)
        self._auth_ok(conn, role, name, nonce)
        self.audit.log(ip, "%s:%s" % (role, name), "connected")
        while True:
            msg = recv_msg(conn)
            try:
                validate_request(msg)
                check_permission(role, msg["type"])
            except ProtocolError as exc:
                self.audit.log(ip, "%s:%s" % (role, name), "forbidden_request", str(exc))
                self.events.publish("forbidden_request",
                                    "%s:%s from %s: %s" % (role, name, ip, exc), "warning")
                send_msg(conn, {"type": "error", "reason": str(exc)})
                return
            send_msg(conn, self._handle_client_request(msg, ip, "%s:%s" % (role, name)))

    def _handle_client_request(self, msg, ip, actor):
        kind = msg["type"]
        try:
            if kind == "submit_job":
                path = safe_data_path(msg["file"], config.DATA_DIR)
                job_id = self.scheduler.submit_job(msg["job"], path, msg["params"], actor)
                self.audit.log(ip, actor, "submit_job",
                               "%s %s %s %s" % (job_id, msg["job"], msg["file"], msg["params"]))
                return {"type": "job_accepted", "job_id": job_id}
            if kind == "job_status":
                summary = self.scheduler.job_summary(msg["job_id"])
                if summary:
                    return {"type": "job_status", "job": summary}
                return {"type": "error", "reason": "unknown job"}
            if kind == "get_result":
                found = self.scheduler.job_result(msg["job_id"])
                if found:
                    return {"type": "job_result", "summary": found["summary"],
                            "result": found["result"]}
                return {"type": "error", "reason": "unknown job"}
            if kind == "list_jobs":
                return {"type": "jobs", "jobs": self.scheduler.list_jobs(),
                        "available": sorted(JOBS)}
            if kind == "stats":
                return {"type": "stats", "stats": self.snapshot()}
        except (ValueError, OSError) as exc:
            return {"type": "error", "reason": str(exc)}
        return {"type": "error", "reason": "unsupported request"}

    def _heartbeat_loop(self):
        sock = self._udp_sock
        sock.settimeout(1.0)
        secret = config.role_secret("worker")
        while not self.stop_event.is_set():
            try:
                data, _addr = sock.recvfrom(2048)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                msg = json.loads(data)
                worker_id = msg["worker_id"]
                seq = int(msg["seq"])
                ts = int(msg["ts"])
                mac = msg["mac"]
                if not isinstance(worker_id, str) or not isinstance(mac, str):
                    raise ValueError
            except (ValueError, KeyError, TypeError):
                self.metrics.inc("heartbeats_dropped")
                continue
            if abs(time.time() - ts) > 120 or not verify_mac(
                    secret, mac, worker_id, str(seq), str(ts)):
                self.metrics.inc("heartbeats_dropped")
                continue
            extra = msg.get("metrics") if isinstance(msg.get("metrics"), dict) else {}
            if self.registry.heartbeat(worker_id, seq, extra):
                self.metrics.inc("heartbeats_ok")

    def _monitor_loop(self):
        while not self.stop_event.wait(1.0):
            for worker_id in self.registry.check_timeouts():
                self._fence(worker_id)
            self.scheduler.check_timeouts()

    def _fence(self, worker_id):
        self.events.publish("worker_lost",
                            "Worker %s lost (missed heartbeats)" % worker_id,
                            "warning", worker_id=worker_id)
        self.scheduler.worker_lost(worker_id)
        conn = self.registry.get_conn(worker_id)
        if conn is not None:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def snapshot(self):
        return {
            "uptime": round(time.time() - self.started_at, 1),
            "tls": self.tls,
            "workers": self.registry.snapshot(),
            "scheduler": self.scheduler.snapshot(),
            "counters": self.metrics.counters(),
            "throughput": self.metrics.series(60),
            "banned": self.rate_limiter.banned_list(),
            "available_jobs": sorted(JOBS),
            "last_event_id": self.events.last_id(),
        }


def main():
    parser = argparse.ArgumentParser(description="SwarmReduce coordinator")
    parser.add_argument("--host", default=config.HOST)
    parser.add_argument("--tcp-port", type=int, default=config.TCP_PORT)
    parser.add_argument("--udp-port", type=int, default=config.UDP_PORT)
    parser.add_argument("--dash-port", type=int, default=config.DASH_PORT)
    parser.add_argument("--no-dashboard", action="store_true")
    parser.add_argument("--tls", action="store_true",
                        help="encrypt all TCP traffic (run scripts/gen_certs.py first)")
    parser.add_argument("--cert-dir", default=config.CERT_DIR)
    parser.add_argument("--dash-token", help="require ?token=... to open the dashboard")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s [%(threadName)s] %(message)s",
                        datefmt="%H:%M:%S")
    Coordinator(args.host, args.tcp_port, args.udp_port,
                None if args.no_dashboard else args.dash_port,
                args.tls, args.cert_dir, dash_token=args.dash_token).serve_forever()


if __name__ == "__main__":
    main()
