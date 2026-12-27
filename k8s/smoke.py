"""Breaks a running SENTINEL through its dashboard API and checks each repair.

Usage: python k8s/smoke.py [url]   Works for the local and Kubernetes versions.
"""
import json
import sys
import time
import urllib.request

URL = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8800"
CASES = [("ledger", "bad_deploy", "rollback"), ("payments", "hang", "restart"),
         ("inventory", "overload", "scale"), ("search", "crash", "restart")]


def state():
    with urllib.request.urlopen(URL + "/api/state", timeout=10) as r:
        return json.load(r)


def post(name, **body):
    request = urllib.request.Request(URL + "/api/" + name, json.dumps(body).encode(),
                                     {"Content-Type": "application/json", "X-Sentinel": "1"})
    urllib.request.urlopen(request, timeout=120).close()


def wait(what, check, seconds=120):
    end = time.time() + seconds
    while time.time() < end:
        try:
            if check(state()):
                return
        except OSError:
            pass
        time.sleep(0.5)
    s = state()
    detail = {n: {k: v for k, v in x.items() if v not in (None, 0, {}, False)}
              for n, x in s["services"].items()}
    sys.exit(f"timed out waiting for {what}; ready={s['ready']}\n{json.dumps(s['incidents'][:3])}\n"
             + "\n".join(f"{n}: {json.dumps(x)}" for n, x in detail.items()))


def main():
    wait("startup", lambda s: s["ready"])
    failed = 0
    for service, kind, repair in CASES:
        last = max((i["id"] for i in state()["incidents"]), default=0)
        post("inject", service=service, kind=kind)
        wait(f"{kind} on {service}",
             lambda s: any(i["id"] > last and i["ended"] for i in s["incidents"]))
        first = min((i for i in state()["incidents"] if i["id"] > last), key=lambda i: i["id"])
        ok = (first["service"], first["status"], first["steps"][0]["action"]) == (service, "resolved", repair)
        failed += not ok
        print("PASS" if ok else "FAIL", kind, service, "->", first["service"],
              [(s["action"], s["result"]) for s in first["steps"]],
              f"{first['ended'] - first['started']:.1f}s", flush=True)
    post("reset")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
