import time

from common import config
from common.net import connect_authenticated
from common.protocol import ProtocolError, recv_msg, send_msg


class SwarmClient:
    def __init__(self, host=config.HOST, port=config.TCP_PORT, role="client",
                 name="cli", tls=False, cert_dir=config.CERT_DIR, secret=None):
        self.host = host
        self.port = port
        self.role = role
        self.name = name
        self.tls = tls
        self.cert_dir = cert_dir
        self.secret = secret
        self.sock = None

    def __enter__(self):
        self.sock, _ = connect_authenticated(
            self.host, self.port, self.role, self.name, self.secret,
            self.tls, self.cert_dir)
        return self

    def __exit__(self, *exc):
        if self.sock:
            self.sock.close()

    def request(self, message):
        send_msg(self.sock, message)
        reply = recv_msg(self.sock)
        if reply["type"] == "error":
            raise ProtocolError(reply.get("reason", "request refused"))
        return reply

    def submit(self, job, file, params=None):
        return self.request({"type": "submit_job", "job": job, "file": file,
                             "params": params or {}})["job_id"]

    def status(self, job_id):
        return self.request({"type": "job_status", "job_id": job_id})["job"]

    def result(self, job_id):
        return self.request({"type": "get_result", "job_id": job_id})

    def list_jobs(self):
        return self.request({"type": "list_jobs"})

    def stats(self):
        return self.request({"type": "stats"})["stats"]

    def wait(self, job_id, poll=0.3, timeout=600.0, on_progress=None):
        deadline = time.time() + timeout
        while time.time() < deadline:
            job = self.status(job_id)
            if on_progress:
                on_progress(job)
            if job["state"] in ("done", "failed"):
                return self.result(job_id)
            time.sleep(poll)
        raise TimeoutError("job %s did not finish in %ss" % (job_id, timeout))
