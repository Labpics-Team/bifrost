#!/usr/bin/env python3
"""Replay generated traffic against isolated Bifrost binaries, using only loopback.

python3 traffic.py --binary tmp/bifrost-http [--baseline tmp/previous] [--seed 17]
A window is 60 arrivals at the chosen rate. The mock grants requests by
logical window, so delayed retries cannot spend the next window's capacity.
"""

import argparse
import base64
import collections
import concurrent.futures
import contextlib
import http.client
import json
import math
import random
import runpy
import socket
import statistics
import threading
import time
from pathlib import Path
from types import SimpleNamespace

runtime = runpy.run_path(str(Path(__file__).with_name("runtime-fixture.py")))
ADMIN = "Basic " + base64.b64encode(b"adaptive-test:adaptive-test-password").decode()


def request(port, path, body=None, headers=None, method=None, *, response_headers=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        connection.request(method or ("GET" if body is None else "POST"), path,
                           None if body is None else json.dumps(body, ensure_ascii=False).encode(),
                           {"Content-Type": "application/json", **(headers or {})})
        response = connection.getresponse()
        if response_headers is not None:
            response_headers.update((key.lower(), value) for key, value in response.getheaders())
        return response.status, response.read().decode()
    finally:
        connection.close()


def admin(port, path, body=None, method=None):
    code, text = request(port, "/api/" + path, body, {"Authorization": ADMIN}, method)
    if code not in (200, 201, 204):
        raise RuntimeError(f"{path} returned {code} {text[:200]}")
    return json.loads(text or "{}")


@contextlib.contextmanager
def gateway(binary, configure, handler):
    with application(binary, configure, handler) as fixture:
        yield fixture.args.port


@contextlib.contextmanager
def application(binary, configure, handler):
    # The fixture excludes ambient credentials, uses new SQLite files and
    # supplies the model catalogue and pricing data on the same local server.
    class LocalServer(runtime["ThreadingHTTPServer"]):
        request_queue_size = 128

    with LocalServer(("127.0.0.1", 0), None) as server:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            args = SimpleNamespace(binary=binary, port=sock.getsockname()[1], upstream_port=server.server_port)
        fixture = runtime["Fixture"](args)
        try:
            path = fixture.app_dir / "config.json"
            config = json.loads(path.read_text())
            configure(config)
            path.write_text(json.dumps(config))
            server.RequestHandlerClass = handler(runtime["handler_for"](fixture))
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                fixture.start()
                yield fixture
            finally:
                fixture.stop()
                server.shutdown()
                thread.join()
        finally:
            fixture.directory.cleanup()


# Keys have independent, changing limits unless group is tighter.
# The capacity oracle knows the quotas. The gateway only sees actual outcomes.
WINDOWS = (
    [("steady", 60, 60, 60)] * 3 +
    [("lost", 0, 60, 60)] * 2 +
    [("healthy", 60, 60, 60)] * 3 +
    [("balanced", 30, 30, 60)] * 2 +
    [("shared", 60, 60, 45)] * 2 +
    [("weak", 15, 45, 60)] * 3 +
    [("swapped", 50, 10, 60)] * 3 +
    [("exhausted", 0, 0, 60)] +
    [("recovered", 60, 60, 60)] * 3
)


def history(session, tag, stream, padding):
    return {
        "model": "openai/test-model", "stream": stream, "store": False,
        "instructions": "Preserve the decisions. " + padding,
        "input": [
            {"type": "reasoning", "id": "rs_1", "status": "completed", "summary": [], "encrypted_content": "sig-" + session},
            {"type": "function_call", "name": "save", "id": "fc_1", "call_id": "call_1", "status": "completed", "arguments": '{"path": "Δ"}'},
            {"type": "function_call_output", "call_id": "call_1", "output": "saved-" + session},
            {"type": "message", "role": "user", "content": tag},
        ],
        "tools": [{"type": "clock"}], "include": ["reasoning.encrypted_content"],
        "reasoning": {"experimental": {"persistent": {"deadline": "24h"}}},
        "prompt_cache_key": session,
    }


def useful(reply, tag, stream):
    code, body = reply
    if code != 200:
        return False
    try:
        if stream:
            events = [json.loads(line[5:]) for line in body.splitlines() if line.startswith("data:") and line[5:].strip() != "[DONE]"]
            if not events or events[-1]["type"] != "response.completed" or any(
                e.get("error") or e["type"] in ("error", "response.failed", "response.incomplete", "response.completed")
                for e in events[:-1]
            ):
                return False
            if "".join(e["delta"] for e in events if e["type"] == "response.output_text.delta") != tag:
                return False
            result = events[-1]["response"]
        else:
            result = json.loads(body)
        return (not result.get("error") and result["status"] == "completed" and result["output"][0]["content"][0]["text"] == tag
                and result["usage"]["input_tokens_details"]["cached_tokens"] == 1024)
    except (ValueError, KeyError, TypeError, IndexError):
        return False


def measure(binary, args, retries, seed, adaptive):
    rng = random.Random(seed)
    lock = threading.Lock()
    calls = collections.defaultdict(list)
    lost = collections.Counter()
    expected = {}
    report = collections.Counter()
    problems = []
    latencies = []
    warm = {}
    waiting = set()
    phases = collections.Counter()
    good_latencies = []
    step = 60 / args.rpm if args.rpm else 0
    padding = "x" * args.prefix
    headers = ("x-bf-session-id", "x-claude-code-session-id", "x-session-affinity",
               "x-session-id", "session-id", "session_id", "thread-id", "conversation_id")

    def configure(config):
        config["providers"].pop("backup")
        config["providers"]["openai"]["network_config"]["max_retries"] = retries
        config["client"]["disable_content_logging"] = True
        config["client"]["compat"] = {"should_drop_params": False, "should_convert_params": False}

    def handler(base):
        class Provider(base):
            def serve_responses(self, key, body):
                tag = body["input"][-1]["content"]
                with lock:
                    want, limit = expected[tag]
                    missing = [k for k, v in want.items() if body.get(k, False if k == "stream" else None) != v]
                    lost.update(missing)
                    allowed = limit[key] > 0 and limit["group"] > 0
                    calls[tag].append((key, allowed, not missing))
                    if allowed:
                        limit[key] -= 1
                        limit["group"] -= 1
                if allowed:
                    return super().serve_responses(key, body, text=tag)
                return self.send_json({"error": {"message": "Quota window full", "type": "rate_limit_error", "code": "rate_limit_exceeded"}}, 429)
        return Provider

    def arrive(tag, session, slot, planned, limit):
        if step:
            time.sleep(max(0, planned - time.monotonic()))
        began = time.monotonic()
        if not step:  # Saturation: fixed concurrency and no arrival-rate ceiling.
            planned = began
        payload = history(session, tag, slot % 2 == 0, padding)
        with lock:
            expected[tag] = {**payload, "model": "test-model"}, limit
        path = "/openai/v1/responses" if slot % 4 < 2 else "/v1/responses"
        reply = request(port, path, payload, {headers[slot % len(headers)]: session})
        ended = time.monotonic()
        with lock:
            trace = calls.pop(tag, [])
            expected.pop(tag)
        return tag, session, useful(reply, tag, payload["stream"]), trace, planned, began, ended

    with gateway(binary, configure, handler) as port, concurrent.futures.ThreadPoolExecutor(args.clients) as pool:
        cfg = admin(port, "adaptive-routing/config")
        cfg.update(direction_selection_enabled=adaptive, route_selection_enabled=adaptive)
        admin(port, "adaptive-routing/config", cfg, "PUT")
        started = time.monotonic()
        windows = [WINDOWS[0]] * 6 if args.steady else WINDOWS
        # A late reply cannot delay the next window or spend its quota.
        schedule = []
        for index, (_, a, b, group) in enumerate(windows):
            limit = {"failure": a, "healthy": b, "group": group}
            pending = []
            for n, slot in enumerate(rng.sample(range(60), 60)):
                tag = f"result-{index}-{slot}"
                session = f"worker-{slot}" if slot < 40 else f"new-{index}-{slot}"
                planned = started + (60 * index + n) * step
                pending.append(pool.submit(arrive, tag, session, slot, planned, limit))
            schedule.append(pending)
        for index, (phase, a, b, group) in enumerate(windows):
            capacity = min(60, a + b, group)
            totals = collections.Counter(demand=60, capacity=capacity)
            refused = set()
            window_start, window_end = math.inf, 0
            pending = schedule[index]
            for future in pending:
                tag, session, delivered, trace, planned, began, ended = future.result()
                latency = ended - planned
                window_start, window_end = min(window_start, planned), max(window_end, ended)
                latencies.append(latency)
                accepted = sum(ok for _, ok, _ in trace)
                if not 1 <= len(trace) <= retries + 1 or accepted > 1 or (accepted and not trace[-1][1]):
                    problems.append((tag, "attempts", trace))
                if len({key for key, _, _ in trace}) != len(trace):
                    problems.append((tag, "same refused key before alternative", trace))
                if session.startswith("worker-"):
                    # Overlapping turns cannot rely on each other's placement.
                    previous_end, key = warm.get(session, (0, None))
                    if began >= previous_end and trace and key and trace[0][0] != key:
                        problems.append((tag, "moved warm session", trace))
                    owner = trace[-1][0] if began >= previous_end and accepted and delivered else None
                    warm[session] = max(previous_end, ended), owner
                if accepted != int(delivered):
                    problems.append((tag, "delivery", trace))
                intact = delivered and all(ok for _, _, ok in trace)
                if intact:
                    good_latencies.append(latency)
                if session.startswith("worker-") and phase == "lost":
                    if not delivered:
                        refused.add(session)
                    if session in waiting:
                        totals.update(returning=1, recovered=int(intact))
                totals.update(attempts=len(trace), delivered=int(delivered), intact=int(intact),
                              rescued=int(intact and len(trace) > 1), within_1s=int(intact and latency <= 1))
            if totals["delivered"] > capacity or (retries or a == b == 60) and totals["delivered"] != capacity:
                problems.append((phase, "available capacity missed", dict(totals)))
            if capacity and not totals["delivered"]:
                problems.append((phase, "no service despite remaining capacity", dict(totals)))
            # The second window still has one working key. Old sessions
            # that met the outage should be able to reach it on their own.
            if waiting and phase == "lost" and not totals["recovered"]:
                problems.append((phase, "no refused worker recovered", dict(totals)))
            waiting = refused
            phases[phase] += totals["intact"]
            report.update(totals)
            if args.verbose:
                seconds = max(step * 60, window_end - window_start)
                print(json.dumps({"phase": phase, "window": index, "useful_rpm": round(60 * totals["intact"] / seconds, 1),
                                  **totals}), flush=True)
        elapsed = max(time.monotonic() - started, step * report["demand"])
    row = {"binary": str(binary), "retries": retries, "adaptive": adaptive, "seed": seed,
           "rpm": args.rpm, "clients": args.clients, "prefix": args.prefix, **report,
           "phase_intact": dict(phases), "lost_fields": dict(lost), "other_errors": len(problems), "first_error": next(iter(problems), None),
           "delivery_rpm": round(60 * report["delivered"] / elapsed, 1),
           "useful_rpm": round(60 * report["intact"] / elapsed, 1),
           "attempts_per_useful": round(report["attempts"] / report["intact"], 3) if report["intact"] else None,
           "p95_ms": p95(latencies), "useful_p95_ms": p95(good_latencies)}
    print(json.dumps(row), flush=True)
    return row


def p95(latencies):
    if latencies:
        return round(sorted(latencies)[math.ceil(len(latencies) * .95) - 1] * 1000, 2)


def streams(binary, idle):
    # Span both sides of the header and idle deadlines. The provider sends
    # a real delta before any fault. Such a turn cannot be safely replayed.
    durations = {"late_headers": 1.3, "provider_error": 1.8, "truncated": 2, "stalled": 1.6, "progress": 3.3}
    attempts = collections.Counter()
    delta_sent = {}

    def configure(config):
        config["providers"].pop("backup")
        config["client"].update(disable_content_logging=True, compat={"should_drop_params": False})
        config["providers"]["openai"]["network_config"].update(
            default_request_timeout_in_seconds=math.ceil(2.5 * idle), stream_idle_timeout_in_seconds=idle, max_retries=1)

    def simulate(base):
        class Provider(base):
            def serve_responses(self, key, body):
                mode = body["prompt_cache_key"]
                attempts[mode] += 1
                expected = history(mode, mode, True, "")
                if any(body.get(k) != expected[k] for k in ("input", "reasoning", "tools")):
                    return self.send_json({"error": {"message": "lost history"}}, 400)
                if mode == "late_headers":
                    time.sleep(idle * durations[mode])
                    return super().serve_responses(key, body, text=mode)
                super().serve_responses(key, body, text=mode)

            def send_turn(self, response):
                mode = response["output"][0]["content"][0]["text"]
                if mode == "late_headers":
                    return super().send_turn(response)
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()

                def send(event):
                    self.wfile.write(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode())
                    self.wfile.flush()

                for event in runtime["response_events"](response):
                    if event["type"] == "response.output_text.delta":
                        delta_sent[mode] = time.monotonic()
                    send(event)
                    if event["type"] != "response.output_text.delta":
                        continue
                    deadline = time.monotonic() + idle * durations[mode]
                    if mode == "stalled":
                        time.sleep(idle * durations[mode])
                        return
                    while (left := deadline - time.monotonic()) > 0:
                        time.sleep(min(left, idle / 3))
                        self.wfile.write(b": heartbeat\n\n")
                        self.wfile.flush()
                    if mode == "truncated":
                        return
                    if mode == "provider_error":
                        failure = {"code": "upstream_stream_incomplete", "message": "provider interrupted this stream"}
                        send({"type": "response.failed", "sequence_number": event["sequence_number"] + 1,
                              "response": {**response, "status": "failed", "error": failure}})
                        return
        return Provider

    def consume(mode):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5 * idle + 15)
        started = time.monotonic()
        pieces = []
        first = None
        try:
            conn.request("POST", "/v1/responses", json.dumps(history(mode, mode, True, "")),
                         {"Content-Type": "application/json", "x-bf-session-id": mode})
            response = conn.getresponse()
            for chunk in response:
                pieces.append(chunk)
                if first is None and chunk.startswith(b"data:") and chunk[5:].strip() != b"[DONE]":
                    event = json.loads(chunk[5:])
                    if event.get("type") == "response.output_text.delta" and event.get("delta") == mode:
                        first = time.monotonic() - started
        finally:
            conn.close()
        end = time.monotonic()
        elapsed = end - started
        raw = b"".join(pieces).decode()
        delivered = useful((response.status, raw), mode, True)
        ok = first is not None and attempts[mode] == 1
        if mode in ("late_headers", "progress"):
            ok &= delivered
        else:
            ok &= not delivered and "response.completed" not in raw and ("error" in raw or "response.failed" in raw)
            ok &= ("upstream_stream_incomplete" in raw) == (mode == "provider_error")
        if mode == "stalled":
            quiet = end - delta_sent.get(mode, end)
            ok &= idle <= quiet < durations[mode] * idle and "stream idle timeout" in raw
        elif mode != "late_headers":
            ok &= first is not None and first < idle and elapsed >= durations[mode] * idle
        print(json.dumps({"stream": mode, "calls": attempts[mode], "seconds": round(elapsed, 2),
                          "first_delta": first, "complete": delivered, "ok": ok, "end": "" if ok else raw[-280:]}), flush=True)
        return ok

    with gateway(binary, configure, simulate) as port, concurrent.futures.ThreadPoolExecutor(len(durations)) as pool:
        return int(not all(list(pool.map(consume, durations))))


def paired_regressions(deltas):
    # One-sided paired sign test. Alternating execution order limits warm-cache
    # bias. Ignore ties and correct for all measures in this comparison.
    lower_is_worse = {"useful_rpm": True, "useful_p95_ms": False}
    if "attempts_per_useful" in deltas:
        lower_is_worse["attempts_per_useful"] = False
    lower_is_worse.update({key: True for key in deltas if key.startswith("phase/")})
    # A previous build can deliver every answer while dropping a parameter
    # on every request. On a healthy pool compare raw speed separately too.
    if "delivery_rpm" in deltas and not any(k.startswith("phase/") for k in deltas):
        lower_is_worse.update(delivery_rpm=True, p95_ms=False)
    minimum = math.ceil(math.log2(len(lower_is_worse) / .05))
    regressions, insufficient = {}, {}
    for name, lower in lower_is_worse.items():
        changes = [v for v in deltas.get(name, ()) if v]
        n = len(changes)
        if n < minimum:
            insufficient[name] = n
            continue
        worse = sum((v < 0) == lower for v in changes)
        tail = sum(math.comb(n, k) for k in range(worse, n + 1)) / (2 ** n)
        if tail * len(lower_is_worse) < .05:
            regressions[name] = {"worse": worse, "non_ties": n, "median_delta": round(statistics.median(changes), 3)}
    return {"minimum_non_ties": minimum, "insufficient_pairs": insufficient, "regressions": regressions}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    control = parser.add_mutually_exclusive_group()
    control.add_argument("--stream-idle", type=int, help="run long-stream scenarios with this idle timeout in seconds")
    control.add_argument("--baseline", type=Path)
    control.add_argument("--compare-static", action="store_true", help="compare against the same binary with adaptive routing off")
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument("--trials", type=int, default=1, help="alternate pair order and change the seed each round")
    parser.add_argument("--rpm", type=int, default=720, help="scheduled arrival rate, or 0 for saturation")
    parser.add_argument("--clients", type=int, default=32)
    parser.add_argument("--steady", action="store_true", help="both keys always healthy, no retries")
    parser.add_argument("--prefix", type=int, default=0, help="extra history bytes per turn")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    if args.rpm < 0 or args.prefix < 0 or args.trials < 1 or args.clients < 1:
        parser.error("rpm and prefix must be non-negative, trials and clients positive")
    if args.stream_idle is not None:
        if args.stream_idle < 1:
            parser.error("stream idle timeout must be positive")
        return streams(args.binary, args.stream_idle)
    failed = False
    for retries in ((0,) if args.steady else (0, 1)):
        deltas = collections.defaultdict(list)
        for i in range(args.trials):
            order = [(args.binary, True)]
            if args.baseline or args.compare_static:
                order.insert(0, (args.baseline or args.binary, not args.compare_static))
            if i % 2:
                order.reverse()
            rows = [measure(path, args, retries, args.seed + i, adaptive) for path, adaptive in order]
            if i % 2:
                rows.reverse()
            current = rows[-1]
            failed |= bool(current["lost_fields"] or current["other_errors"])
            if len(rows) == 2:
                if not args.steady:
                    for phase, value in current["phase_intact"].items():
                        deltas["phase/" + phase].append(value - rows[0]["phase_intact"][phase])
                for k in ("intact", "attempts", "useful_rpm", "delivery_rpm", "p95_ms", "useful_p95_ms", "within_1s", "attempts_per_useful"):
                    if current[k] is not None and rows[0][k] is not None:
                        deltas[k].append(current[k] - rows[0][k])
        if deltas:
            # Compare noisy timings on the same host and load. One round
            # describes a difference. Only repeated evidence can flag a drift.
            comparison = paired_regressions(deltas)
            failed |= bool(comparison["regressions"])
            print(json.dumps({"retries": retries, "trials": args.trials, **comparison,
                              "median_delta": {k: round(statistics.median(v), 3) for k, v in deltas.items()},
                              "lower_in_pairs": {k: sum(x < 0 for x in v) for k, v in deltas.items()}}))
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
