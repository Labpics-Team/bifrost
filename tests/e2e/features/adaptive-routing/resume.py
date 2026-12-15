#!/usr/bin/env python3
"""Resume a real, disposable CLI thread after removing its serving key on loopback."""

import argparse
import json
import os
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

from traffic import admin, application


def stream(handler, body, n):
    item = {"type": "reasoning", "id": f"rs_{n}", "status": "completed", "summary": [], "encrypted_content": f"synthetic-state-{n}"}
    if n == 1:
        output = {"type": "function_call", "name": "exec_command", "call_id": "call_local", "id": "fc_1",
                  "arguments": json.dumps({"cmd": "printf RECEIPT-17", "login": False}), "status": "completed"}
    else:
        text = "RECEIPT-17 complete. Decision HARBOR." if n == 2 else "RESUME-OK after HARBOR."
        output = {"id": f"msg_{n}", "type": "message", "role": "assistant", "status": "completed",
                  "content": [{"type": "output_text", "text": text, "annotations": []}]}
    result = {"id": f"resp_{n}", "model": body["model"], "object": "response", "created_at": int(time.time()),
              "status": "completed", "output": [item, output], "usage": {"input_tokens": 1370, "output_tokens": 25,
              "total_tokens": 1395, "input_tokens_details": {"cached_tokens": 1024}}}
    handler.send_turn(result)


def check(binary, cli, model, project, previous):
    calls = []

    # File-declared keys reappear on restart by design. Use the same
    # management API as the dashboard and let SQLite own the pool.
    network = {}

    def config(data):
        network.update(data.pop("providers")["openai"]["network_config"], allow_private_network=True)
        data["client"]["disable_content_logging"] = True
        data["client"]["compat"] = {"should_drop_params": project, "should_convert_params": project}

    def upstream(base):
        class Provider(base):
            def serve_responses(self, key, body):
                calls.append((key, body))
                stream(self, body, len(calls))
        return Provider

    with tempfile.TemporaryDirectory() as home, application(previous or binary, config, upstream) as fixture:
        port = fixture.args.port
        admin(port, "providers", {"provider": "openai", "network_config": network}, "POST")
        keys = [{"name": name, "value": "sk-adaptive-" + name, "models": ["*"], "weight": 1, "enabled": True}
                for name in ("left", "right")]
        admin(port, "providers/openai/keys", {"keys": keys}, "POST")

        def pool():
            return {k["name"]: k["id"] for k in admin(port, "providers/openai/keys")["keys"]}

        remaining = pool()
        if set(remaining) != {"left", "right"}:
            raise AssertionError("The gateway did not create both local keys")
        root = Path(home)
        work = root / "project"
        work.mkdir()
        (root / "tmp").mkdir()
        (root / "config.toml").write_text(f"""
model_provider = "fixture"
model = "openai/{model}"
approval_policy = "never"
sandbox_mode = "read-only"
[model_providers.fixture]
name = "Temporary loopback fixture"
base_url = "http://127.0.0.1:{port}/v1"
wire_api = "responses"
request_max_retries = 0
stream_max_retries = 0
[analytics]
enabled = false
""")

        def invoke(*args, expect_block=False):
            env = {"HOME": home, "CODEX_HOME": home, "PATH": os.environ.get("PATH", os.defpath), "TMPDIR": str(root / "tmp")}
            result = subprocess.run([cli, "exec", *args], env=env, cwd=work, capture_output=True, timeout=60, text=True)
            events = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
            if expect_block:
                cause = "The credential that served this session is unavailable for its stored history"
                if len(calls) != 2 or not result.returncode or not any(
                    e["type"] in ("error", "turn.failed") and cause in str(e) for e in events
                ):
                    raise AssertionError("This baseline did not refuse the continuation before dispatch")
                return events
            if result.returncode:
                raise RuntimeError(f"CLI failed after {len(calls)} provider calls. {result.stderr[-340:]} {events[-1:]}")
            return events

        flags = ("--skip-git-repo-check", "--json")
        first = invoke(*flags, "Print the test receipt once and record the decision.")
        thread = next(e["thread_id"] for e in first if e["type"] == "thread.started")
        if len(calls) != 2 or calls[0][0] != calls[1][0] or "HARBOR" not in str(first):
            raise AssertionError("The initial action and receipt must use one serving key")
        removed = calls[0][0]
        admin(port, f"providers/openai/keys/{remaining.pop(removed)}", method="DELETE")
        blocked = []
        if previous:
            blocked = invoke("resume", *flags, thread, "Continue.", expect_block=True)
            fixture.binary = Path(binary).resolve(strict=True)
            fixture.restart()
        if pool() != remaining:
            raise AssertionError("The deleted key reappeared or the remaining key changed")
        resumed = invoke("resume", *flags, thread, "Continue from the test receipt. Do not repeat the action.")
        if len(calls) != 3 or calls[-1][0] not in remaining or "RESUME-OK" not in str(resumed):
            raise AssertionError("One request using the remaining key must complete the original thread")
        executions = [e for e in first + blocked + resumed if e["type"] == "item.completed" and e["item"]["type"] == "command_execution"]
        history = calls[-1][1]["input"]
        receipts = [v for v in history if v["type"] == "function_call_output" and v["call_id"] == "call_local"]
        signatures = [v["encrypted_content"] for v in history if v["type"] == "reasoning"]
        if len(executions) != 1 or len(receipts) != 1 or "RECEIPT-17" not in str(receipts[0]["output"]) or "HARBOR" not in str(history):
            raise AssertionError("The command or its receipt was lost or repeated")
        if signatures != ["synthetic-state-1", "synthetic-state-2"]:
            raise AssertionError("The replacement did not receive the original reasoning items")
        if not all(any(t.get("name") == "exec_command" for t in body.get("tools", [])) for _, body in calls):
            raise AssertionError("The provider did not receive the action declaration")
        cache_keys = [body.get("prompt_cache_key") for _, body in calls]
        if not cache_keys[0] or len(set(cache_keys)) != 1:
            raise AssertionError("The prefix key changed across the resume")
        print(f"{model} projection={project}. One command, two reasoning items, one resume on the remaining key.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--recover-from", help="start on a release that blocks the continuation before dispatch, then upgrade")
    parser.add_argument("--cli", default="codex")
    opts = parser.parse_args()
    found = shutil.which(opts.cli)
    if not found:
        parser.error("Pass --cli with a Codex CLI executable")
    for name, project in (("test-model", False), ("future-model", True)):
        check(opts.binary, str(Path(found).resolve()), name, project, opts.recover_from)
