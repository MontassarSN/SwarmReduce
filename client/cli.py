import argparse
import json
import sys

from client.api import SwarmClient
from common import config
from common.protocol import AuthError, ConnectionClosed, ProtocolError


def _parse_params(items):
    params = {}
    for item in items or []:
        key, _, value = item.partition("=")
        params[key] = int(value) if value.lstrip("-").isdigit() else value
    return params


def _progress(job):
    m, r = job["map"], job["reduce"]
    sys.stdout.write("\r  %-7s map %s/%s  reduce %s/%s  retries %s   " % (
        job["state"], m[0], m[1], r[0], r[1], job["retries"]))
    sys.stdout.flush()


def main():
    parser = argparse.ArgumentParser(description="SwarmReduce client")
    parser.add_argument("--host", default=config.HOST)
    parser.add_argument("--port", type=int, default=config.TCP_PORT)
    parser.add_argument("--tls", action="store_true")
    parser.add_argument("--cert-dir", default=config.CERT_DIR)
    parser.add_argument("--role", default="client", choices=("client", "admin"))
    sub = parser.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("submit", help="submit a job")
    s.add_argument("--job", required=True)
    s.add_argument("--file", required=True)
    s.add_argument("--param", action="append", default=[])
    s.add_argument("--wait", action="store_true")
    for name in ("status", "result"):
        sub.add_parser(name).add_argument("job_id")
    sub.add_parser("jobs")
    sub.add_parser("stats")
    args = parser.parse_args()

    try:
        with SwarmClient(args.host, args.port, args.role, "cli", args.tls, args.cert_dir) as c:
            if args.cmd == "submit":
                job_id = c.submit(args.job, args.file, _parse_params(args.param))
                print("job accepted: %s" % job_id)
                if args.wait:
                    reply = c.wait(job_id, on_progress=_progress)
                    print()
                    print(json.dumps({"summary": reply["summary"], "result": reply["result"]},
                                     indent=1))
                    return 0 if reply["summary"]["state"] == "done" else 1
            elif args.cmd == "status":
                print(json.dumps(c.status(args.job_id), indent=1))
            elif args.cmd == "result":
                print(json.dumps(c.result(args.job_id), indent=1))
            elif args.cmd == "jobs":
                print(json.dumps(c.list_jobs(), indent=1))
            elif args.cmd == "stats":
                print(json.dumps(c.stats(), indent=1))
    except (AuthError, ProtocolError, ConnectionClosed, OSError) as exc:
        print("error: %s" % exc, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
