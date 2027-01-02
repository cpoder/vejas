#!/usr/bin/env python3
"""Cold start: from the spawn of the runtime to the first 200 of /healthz, and to
the first answer of an `api` flow. Medians of several starts on a server of their
own, whose store is there from the second start on.
   bench/cold.py [starts]      (BIN=<path> runs another binary)"""
import http.client, os, statistics, subprocess, sys, tempfile, time

STARTS = int(sys.argv[1]) if len(sys.argv) > 1 else 11
BIN = os.environ.get("BIN", os.path.join(os.path.dirname(__file__), "../core/target/release/vejas-runtime"))
BUS, HTTP = 4225, 8687


def status(path):
    try:
        asked = http.client.HTTPConnection("127.0.0.1", HTTP, timeout=2)
        asked.request("GET", path)
        answer = asked.getresponse()
        answer.read()
        return answer.status
    except OSError:
        return None


def start(root):
    """The milliseconds to /healthz and to the flow's answer."""
    env = dict(os.environ, NATS_URL=f"nats://127.0.0.1:{BUS}", VEJAS_ROOT=root, VEJAS_HTTP_ADDR=f"127.0.0.1:{HTTP}")
    at, took = time.perf_counter(), []
    with subprocess.Popen([BIN], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as runtime:
        try:
            for path in ("/healthz", "/api/one"):
                while status(path) != 200:
                    if time.perf_counter() - at > 10:
                        sys.exit(f"{path} did not answer in 10 s")
                    time.sleep(0.0005)
                took.append((time.perf_counter() - at) * 1000)
        finally:
            runtime.terminate()
    return took


with tempfile.TemporaryDirectory() as store, tempfile.TemporaryDirectory() as root:
    os.mkdir(f"{root}/flows")
    with open(f"{root}/flows/one.vjs", "w") as flow:
        flow.write('api "GET /one"\nrespond 200, {ok: true}\n')
    nats = subprocess.Popen(["nats-server", "-js", "-sd", store, "-a", "127.0.0.1", "-p", str(BUS)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(0.5)
        healthz, flow = zip(*(start(root) for _ in range(STARTS)))
    finally:
        nats.terminate()
        nats.wait()
print(f"/healthz {statistics.median(healthz):.0f} ms, a flow's answer {statistics.median(flow):.0f} ms (medians of {STARTS} starts)")
