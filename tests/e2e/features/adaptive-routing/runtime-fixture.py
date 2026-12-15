#!/usr/bin/env python3
"""An isolated, real Bifrost with SQLite and a controllable OpenAI provider.

python3 runtime-fixture.py --binary /absolute/path/to/tmp/bifrost-http
ADAPTIVE_RUNTIME_FIXTURE_URL=http://127.0.0.1:18862 enables the companion spec.
No production configuration is read, and only this process's child is restarted.
"""

import argparse
import itertools
import json
import os
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class Fixture:
    def __init__(self, args):
        self.args = args
        self.binary = Path(args.binary).resolve(strict=True)
        self.directory = tempfile.TemporaryDirectory(prefix="bifrost-adaptive-")
        self.app_dir = Path(self.directory.name)
        self.process = None
        self.log = None
        self.generation = 0
        self.failure = 429
        self.requests = deque(maxlen=100)
        self.turns = itertools.count(1)
        self.outcomes = deque()
        self.lock = threading.Lock()
        upstream = f"http://127.0.0.1:{args.upstream_port}"
        config = {
            "disable_onboarding": True,
            "client": {"drop_excess_requests": False, "initial_pool_size": 50, "enable_logging": True, "enforce_auth_on_inference": False},
            "config_store": {"enabled": True, "type": "sqlite", "config": {"path": str(self.app_dir / "config.db")}},
            "logs_store": {"enabled": True, "type": "sqlite", "config": {"path": str(self.app_dir / "logs.db")}},
            "governance": {"auth_config": {"is_enabled": True, "admin_username": "adaptive-test", "admin_password": "adaptive-test-password"}},
            "framework": {"pricing": {"pricing_url": upstream + "/pricing.json", "model_parameters_url": upstream + "/model-parameters.json", "mcp_library_sync_interval": 0}},
            "providers": {
                "openai": {
                    "keys": [
                        {"id": "failure-key", "name": "Failure key", "value": "sk-adaptive-failure", "models": ["test-model", "unavailable-model"], "weight": 1},
                        {"id": "healthy-key", "name": "Healthy key", "value": "sk-adaptive-healthy", "models": ["test-model"], "weight": 1},
                    ],
                    "network_config": {"base_url": upstream, "default_request_timeout_in_seconds": 5, "max_retries": 0},
                },
                "backup": {
                    "keys": [
                        {"id": key + "-key", "name": key, "value": "sk-adaptive-" + key,
                         "models": ["test-model", "other-model"] if key == "backup" else ["future-model"], "weight": 1}
                        for key in ("backup", "temporary", "left", "right")
                    ],
                    "custom_provider_config": {"base_provider_type": "openai"},
                    "network_config": {"base_url": upstream, "default_request_timeout_in_seconds": 5, "max_retries": 1},
                },
            },
        }
        (self.app_dir / "config.json").write_text(json.dumps(config), encoding="utf-8")

    def start(self):
        self.generation += 1
        self.log = (self.app_dir / f"server-{self.generation}.log").open("w", encoding="utf-8")
        env = {"PATH": os.environ.get("PATH", os.defpath), "HOME": str(self.app_dir), "TMPDIR": str(self.app_dir)}
        self.process = subprocess.Popen([str(self.binary), "--app-dir", str(self.app_dir), "--port", str(self.args.port), "--host", "127.0.0.1", "--log-level", "info"], env=env, stdout=self.log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 90
        local = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError((self.app_dir / f"server-{self.generation}.log").read_text()[-10000:])
            try:
                with local.open(f"http://127.0.0.1:{self.args.port}/health", timeout=1) as response:
                    if response.status == 200:
                        return
            except (urllib.error.URLError, TimeoutError):
                pass
            time.sleep(0.1)
        raise RuntimeError("Local Bifrost did not become ready within 90 seconds")

    def stop(self, crash=False):
        if self.process and self.process.poll() is None:
            self.process.kill() if crash else self.process.terminate()
            try:
                self.process.wait(timeout=35)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        if self.log:
            self.log.close()

    def restart(self, crash=False):
        with self.lock:
            self.stop(crash)
            self.start()


def response_events(result):
    events = [{"type": "response.created", "response": {**result, "output": [], "status": "in_progress", "usage": None}}]
    for i, piece in enumerate(result["output"]):
        partial = {**piece, "status": "in_progress"}
        partial.pop("encrypted_content", None)
        if "arguments" in piece:
            partial["arguments"] = ""
        if "content" in piece:
            partial["content"] = []
        events.append({"type": "response.output_item.added", "output_index": i, "item": partial})
        index = {"output_index": i, "item_id": piece["id"]}
        if "arguments" in piece:
            events.append({"type": "response.function_call_arguments.delta", **index, "delta": piece["arguments"]})
            events.append({"type": "response.function_call_arguments.done", **index, "arguments": piece["arguments"]})
        for j, part in enumerate(piece.get("content", [])):
            part_index = {**index, "content_index": j}
            events.append({"type": "response.content_part.added", **part_index, "part": {**part, "text": ""}})
            events.append({"type": "response.output_text.delta", **part_index, "delta": part["text"]})
            events.append({"type": "response.output_text.done", **part_index, "text": part["text"]})
            events.append({"type": "response.content_part.done", **part_index, "part": part})
        events.append({"type": "response.output_item.done", "output_index": i, "item": piece})
    events.append({"type": "response.completed", "response": result})
    for i, event in enumerate(events):
        yield {**event, "sequence_number": i}


def handler_for(fixture):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def send_json(self, value, status=200, headers=None):
            body = json.dumps(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/_fixture/status":
                return self.send_json({"fixture": "adaptive-routing", "generation": fixture.generation, "gateway": f"http://127.0.0.1:{fixture.args.port}", "requests": list(fixture.requests)})
            if self.path.endswith("/models"):
                return self.send_json({"object": "list", "data": [{"id": "test-model", "object": "model", "created": 1, "owned_by": "fixture"}]})
            if self.path in ("/pricing.json", "/model-parameters.json"):
                return self.send_json({"test-model": {"provider": "openai", "mode": "chat", "input_cost_per_token": 0.000001, "output_cost_per_token": 0.000002, "max_input_tokens": 4096, "max_output_tokens": 256}})
            self.send_json({})

        def send_turn(self, reply):
            self.send_events(response_events(reply))

        def send_events(self, events):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            for event in events:
                if isinstance(event, dict) and "type" in event:
                    self.wfile.write(f"event: {event['type']}\n".encode())
                data = event if isinstance(event, str) else json.dumps(event)
                self.wfile.write(f"data: {data}\n\n".encode())
                self.wfile.flush()

        def serve_responses(self, key, body, text="continued safely"):
            outcome = fixture.outcomes.popleft() if fixture.outcomes else "success"
            fixture.requests.append({"key": key, "outcome": outcome, "body": body})
            error = {"code": "invalid_encrypted_content", "message": "History belongs to another project"}
            if isinstance(outcome, tuple):
                status, evidence = outcome
                return self.send_json({"error": error if status == 400 else {"code": "server_error", "message": "Controlled refusal"}, **evidence}, status)
            if outcome in (401, 429, 503):
                return self.send_json({"error": {"message": "Controlled refusal"}}, outcome)
            if outcome == "reject":
                return self.send_json({"error": error}, 400)
            if outcome == "no_access":
                return self.send_json({"error": {"type": "invalid_request_error", "message": "No response found", "param": "previous_response_id"}}, 404)
            if outcome == "invalid":
                return self.send_json({"error": {"code": "invalid_request_error", "message": "Unsupported parameter", "param": "prompt_cache_key"}}, 400)
            if outcome == "empty":
                return self.send_json({})
            if outcome == "unknown":
                return self.send_json({"result": {"id": "job_1", "status": "queued"}})
            if outcome == "error":
                return self.send_json({"error": {"code": "server_error", "message": "Overloaded"}, "request_id": "req_fixture"})
            turn = next(fixture.turns)
            reply = {"id": f"resp_{turn}", "object": "response", "model": body["model"], "created_at": int(time.time()),
                     "usage": {"input_tokens": 1200, "input_tokens_details": {"cached_tokens": 1024}, "output_tokens": 2, "total_tokens": 1202},
                     "status": "completed", "output": [{"id": f"msg_{turn}", "type": "message", "role": "assistant", "status": "completed",
                                                      "content": [{"type": "output_text", "text": text, "annotations": []}]}]}
            if outcome == "transformed":
                reply["input_transformations"] = [{"type": "reasoning", "id": "rs_1", "action": "removed", "reason": "prefix_mismatch"}]
            if outcome in ("receipt", "unreadable"):
                item = {"type": "mcp_call", "id": "mcp_17", "name": "submit", "server_label": "local",
                        "arguments": "{}", "status": "completed", "output": "receipt-17"}
                reply.update(id="resp_17", status="failed", error={"code": "server_error", "message": "Interrupted"},
                             usage={"input_tokens": "unknown"}, output=[item] if outcome == "receipt" else True)
            if not body.get("stream"):
                return self.send_json(reply)
            if outcome in ("success", "transformed"):
                return self.send_turn(reply)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()

            def send(kind, index, **fields):
                event = {"type": kind, "sequence_number": index, **fields}
                self.wfile.write(f"event: {kind}\ndata: {json.dumps(event)}\n\n".encode())
                self.wfile.flush()

            if outcome == "background":
                send("response.created", 0, response={"id": "resp_running", "object": "response", "status": "queued"})
                return
            if outcome in ("receipt", "unreadable"):
                return send("response.failed", 0, response=reply)
            if outcome == "truncated":
                send("response.created", 0, response={"id": "resp_unfinished", "status": "in_progress"})
                self.wfile.write(b"data: [DONE]\n\n")
                return
            if outcome == "missing":
                send("response.created", 0, response={"id": "resp_fail", "object": "response", "status": "in_progress", "background": False})
            else:
                send("response.output_text.delta", 0, output_index=0, content_index=0, item_id=f"msg_{turn}", delta=text)
            if outcome == "partial":
                send("response.failed", 1, response={**reply, "status": "failed", "error": error})
            elif outcome == "missing":
                send("response.failed", 1, response={"id": "resp_fail", "status": "failed", "object": "response",
                                                      "error": {"code": "previous_response_not_found", "message": "Unknown stored turn"}})

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")
            if self.path == "/_fixture/mode":
                failure = body.get("failure", 0)
                if failure not in (0, 401, 404, 429, 503):
                    return self.send_json({"error": "unsupported test response"}, 400)
                outcomes = body.get("outcomes", [])
                if not isinstance(outcomes, list) or any(outcome not in (
                    "success", "reject", "no_access", "invalid", "empty", "unknown", "error", "transformed",
                    "receipt", "unreadable", "background", "truncated", "missing", "partial", 401, 429, 503,
                ) for outcome in outcomes):
                    return self.send_json({"error": "unsupported test outcome"}, 400)
                fixture.outcomes = deque(outcomes)
                fixture.failure = failure
                return self.send_json({"failure": fixture.failure})
            if self.path == "/_fixture/restart":
                try:
                    fixture.restart(crash=body.get("crash", False))
                    return self.send_json({"generation": fixture.generation})
                except Exception as error:
                    return self.send_json({"error": str(error)}, 500)
            key = self.headers.get("Authorization", "").removeprefix("Bearer sk-adaptive-")
            if self.path.endswith("/responses"):
                return self.serve_responses(key, body)
            status = fixture.failure if key == "failure" else 0
            fixture.requests.append({"key": key, "status": status or 200, "stream": bool(body.get("stream")), "body": body})
            if status == 404:
                return self.send_json({"error": {"message": "No access to this model", "type": "invalid_request_error", "code": "model_not_found", "param": "model"}}, status)
            if status:
                return self.send_json({"error": {"message": "Controlled provider refusal", "type": "rate_limit_error" if status == 429 else "server_error", "code": "fixture_refusal"}}, status, {"Retry-After": "120"})
            response = {"id": "chatcmpl-fixture", "created": int(time.time()), "model": body.get("model", "test-model")}
            if body.get("stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                for delta, finish in [({"role": "assistant", "content": "Fixture response"}, None), ({}, "stop")]:
                    data = {**response, "object": "chat.completion.chunk", "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
                    self.wfile.write(("data: " + json.dumps(data) + "\n\n").encode())
                    self.wfile.flush()
                self.wfile.write(b"data: [DONE]\n\n")
                return
            self.send_json({**response, "object": "chat.completion", "choices": [{"index": 0, "message": {"role": "assistant", "content": "Fixture response"}, "finish_reason": "stop"}], "usage": {"prompt_tokens": 2, "completion_tokens": 2, "total_tokens": 4}})
    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--port", type=int, default=18861)
    parser.add_argument("--upstream-port", type=int, default=18862)
    args = parser.parse_args()
    for port in (args.port, args.upstream_port):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", port))
    fixture = Fixture(args)
    server = ThreadingHTTPServer(("127.0.0.1", args.upstream_port), handler_for(fixture))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    stopped = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stopped.set())
    try:
        fixture.start()
        print(json.dumps({"ready": True, "gateway": f"http://127.0.0.1:{args.port}", "fixture": f"http://127.0.0.1:{args.upstream_port}", "app_dir": str(fixture.app_dir)}), flush=True)
        stopped.wait()
    finally:
        fixture.stop()
        server.shutdown()
        server.server_close()
        fixture.directory.cleanup()


if __name__ == "__main__":
    main()
