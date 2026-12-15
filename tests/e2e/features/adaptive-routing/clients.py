# /// script
# requires-python = ">=3.11"
# dependencies = ["openai==3.69.1", "anthropic==2.21.0", "google-genai==3.9.0"]
# ///
"""Exercise provider SDKs against local gateways. No saved clients, credentials or retry defaults."""

import argparse
import base64
import concurrent.futures
import itertools
import json
import os
import socket
import statistics
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import anthropic
import httpx2 as httpx
import openai
from formats import (
    PROVIDERS,
    ROUTES,
    configure,
    destination,
    handler,
    tool_references,
    turn,
    values,
    verify_wire,
)
from google import genai
from google.genai import types
from traffic import (
    admin,
    application,
    gateway,
    history,
    p95,
    paired_regressions,
    runtime,
)
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect
from websockets.sync.server import serve


def require(condition, evidence):
    if not condition:
        raise AssertionError(evidence)


@contextmanager
def clients(port, client_retries=0):
    base = f"http://127.0.0.1:{port}"
    requests = []

    def sent(req):
        require(req.url.host == "127.0.0.1", "non-fixture endpoint")
        requests.append(req.url.path)

    def transport():
        return httpx.Client(timeout=12, trust_env=False, event_hooks={"request": [sent]})

    def headers(session):
        return {"x-bf-session-id": session}

    def responses(path):
        return openai.OpenAI(api_key="test-key", http_client=transport(), base_url=base + path,
                             default_headers=headers(path), max_retries=client_retries)

    native, compat = responses("/v1"), responses("/openai/v1")
    messages = anthropic.Anthropic(api_key="test-key", http_client=transport(), base_url=base + "/anthropic",
                                   default_headers=headers("messages"), max_retries=client_retries)
    google = genai.Client(api_key="test-key", vertexai=False, http_options=types.HttpOptions(
        base_url=base + "/genai", api_version="v1beta", headers=headers("genai"), httpx_client=transport(),
        retry_options=types.HttpRetryOptions(attempts=client_retries + 1, initial_delay=.01, max_delay=.015)))

    def dispatch(case, extra=None):
        route, provider, stream, *_ = case
        path, data = turn(*case)
        if extra:
            extra(data)
        sdk = compat if path.startswith("/openai/") else native
        if route.endswith("/responses"):
            return sdk.responses.create(**data)
        if route.endswith("/completions"):
            return sdk.chat.completions.create(**data)
        if route.endswith("/messages"):
            return messages.messages.create(**data)
        run = google.models.generate_content_stream if stream else google.models.generate_content
        return run(model=path.removeprefix(ROUTES[-1]).split(":")[0],
                   contents=[types.Content.model_validate(c) for c in data["contents"]],
                   config=types.GenerateContentConfig(cached_content=data.get("cachedContent")))

    try:
        yield dispatch, requests
    finally:
        for sdk in (native, compat, messages, google):
            sdk.close()


def result(case, response):
    route, _, stream, *_ = case
    frames = list(response) if stream else [response]
    if not frames:
        return "", None, 0
    last = frames[-1]
    if route.endswith("/responses"):
        text = "".join(e.delta for e in frames if e.type == "response.output_text.delta") if stream else last.output_text
        final = last.response if stream else last
        return text, last.type if stream else last.status, final.usage.input_tokens_details.cached_tokens
    if route.endswith("/messages"):
        if stream:
            text = "".join(e.delta.text for e in frames if e.type == "content_block_delta" and e.delta.type == "text_delta")
            done = next((e.delta.stop_reason for e in frames if e.type == "message_delta"), None)
            cached = max((getattr(e, "message", e).usage.cache_read_input_tokens or 0)
                         for e in frames if e.type in ("message_start", "message_delta"))
            return text, done if last.type == "message_stop" else None, cached
        return "".join(p.text for p in last.content if p.type == "text"), last.stop_reason, last.usage.cache_read_input_tokens
    if route.endswith("/models/"):
        return "".join(e.text or "" for e in frames), last.candidates[0].finish_reason.value, last.usage_metadata.cached_content_token_count
    choices = [c for e in frames for c in e.choices]
    text = "".join(c.delta.content or "" for c in choices) if stream else last.choices[0].message.content
    # An empty usage frame can follow the final content + finish reason.
    stops = [i for i, choice in enumerate(choices) if choice.finish_reason]
    if len(stops) != 1 or stream and any(c.delta.content or c.delta.tool_calls for c in choices[stops[0]+1:]):
        return text, None, 0
    return text, choices[stops[0]].finish_reason, last.usage.prompt_tokens_details.cached_tokens


def useful(value, expected="continued safely"):
    text, finish, cached = value
    return text == expected and finish in ("response.completed", "completed", "end_turn", "STOP", "stop") and cached == 1024


def projections(binary):
    calls, count = [], 0
    with gateway(binary, configure, lambda base: handler(base, calls)) as port, clients(port) as (dispatch, requests):
        for params in itertools.product(ROUTES, PROVIDERS, (False, True), (0, 1, 3), (False, True)):
            case = (*params, f"decision-{count}-Δ")
            count += 1
            calls.clear()
            requests.clear()
            outcome = result(case, dispatch(case))
            problem = verify_wire(case, calls)
            require(len(requests) == 1 and not problem and useful(outcome), (case, requests, problem, outcome))
    print("SDK projections", count, flush=True)


NATIVE = ((ROUTES[0], "openai"), (ROUTES[2], "relay"), (ROUTES[-2], "anthropic"), (ROUTES[-1], "gemini"))


def handovers(binary):
    calls, keys, total = [], [], 0
    signature = base64.b64encode(b"prior-signed-state").decode()

    def sign(data):
        if "input" in data:
            data["store"] = False
            data["input"].insert(1, {"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": signature})
        elif "contents" in data:
            data["contents"][1]["parts"][0]["thoughtSignature"] = signature
        elif "max_tokens" in data:
            data["messages"][1]["content"].insert(0, {"type": "thinking", "thinking": "decision", "signature": signature})

    def config(data):
        configure(data)
        providers = data["providers"] = {p: data["providers"][p] for _, p in NATIVE}
        for name, provider in providers.items():
            provider["network_config"].update(max_retries=1, retry_backoff_initial=3, retry_backoff_max=5)
            provider["keys"] = [dict(provider["keys"][0], id=name + i, value="sk-test-" + name + i, name=name + i) for i in ("1", "2")]

    def observe(base):
        class Provider(handler(base, calls, lambda: code if len(keys) == 1 else 200)):
            def do_POST(self):
                key = self.headers.get("x-api-key") or self.headers.get("x-goog-api-key") or self.headers.get("Authorization", "")
                keys.append(key.removeprefix("Bearer ").removeprefix("sk-test-"))
                super().do_POST()
        return Provider

    with gateway(binary, config, observe) as port, clients(port) as (dispatch, requests):
        handoffs = 0
        for route, provider in NATIVE:
            warm = removed = None
            for adaptive in (False, True):
                cfg = admin(port, "adaptive-routing/config")
                cfg.update(direction_selection_enabled=adaptive, route_selection_enabled=adaptive)
                admin(port, "adaptive-routing/config", cfg, "PUT")
                for i, code in enumerate([200, 200, 429, 200, 503, 200, 429, 200] + ([200] * 4 if adaptive else [])):
                    if i == 9:
                        removed, warm = warm, None
                        admin(port, f"providers/{provider}/keys/{removed}", method="DELETE")
                    calls.clear()
                    requests.clear()
                    keys.clear()
                    case = (route, provider, i % 2 == 0, 3, True, "decision-17")
                    outcome = result(case, dispatch(case, sign))
                    context = route, adaptive, i, code, requests, keys, outcome
                    require(len(requests) == 1 and useful(outcome) and len(calls) == (1 if code == 200 else 2), context)
                    require(warm is None or keys[0] == warm, context)
                    require(removed not in keys and all(k in (provider + "1", provider + "2") for k in keys), context)
                    require(code != 429 or keys[0] != keys[1], context)
                    for call in calls:
                        problem = verify_wire(case, [call])
                        require(not problem, (context, problem))
                        if provider != "relay":
                            require(signature in values(call[1]), context)
                    warm = keys[-1]
                    total += len(calls)
                    handoffs += 1
        print("SDK turns", handoffs, "provider calls", total, flush=True)


def faults(binary):
    # Client and gateway attempts are independent. In particular a client
    # retry after a refused request is a second request to the gateway.
    calls = []
    total = hops = 0

    def upstream(base):
        class Provider(handler(base, calls, lambda: mode if isinstance(mode, int) else 503 if mode == "committed" else 200)):
            def send_json(self, body, status=200, headers=None):
                if self.command == "POST" and mode == "committed":
                    body = {"error": {"message": "interrupted", "code": 503, "status": "UNAVAILABLE"}}
                    if provider == "gemini":
                        body["candidates"] = [{"content": {"role": "model", "parts": [{"text": "receipt-17"}]}}]
                    elif provider == "anthropic":
                        body.update(role="assistant", type="message", content=[{"type": "text", "text": "receipt-17"}])
                    elif provider == "relay":
                        body["choices"] = [{"message": {"role": "assistant", "content": "receipt-17"}}]
                    else:
                        body.update(id="resp_17", output=True)
                if self.command == "POST" and mode == "empty":
                    body = {}
                if self.command == "POST" and mode == "invalid":
                    self.send_response(502)
                    self.send_header("Content-Type", "text/html")
                    self.end_headers()
                    return self.wfile.write(b"<html>temporary error</html>")
                return super().send_json(body, status, headers)

            def send_events(self, events):
                frames = list(events)
                if mode == "empty":
                    frames = []
                if mode in ("truncated", "garbage", "error"):
                    if provider == "gemini":
                        frames[0]["candidates"][0].pop("finishReason")
                    frames = frames[:{"openai": 4, "relay": 1, "anthropic": 3, "gemini": 1}[provider]]
                    if mode == "garbage":
                        frames.append("{broken")
                    if mode == "error":
                        failure = {"code": "server_error", "message": "interrupted"}
                        if provider == "openai":
                            frames.append({"type": "response.failed", "sequence_number": 4,
                                           "response": {**frames[0]["response"], "status": "failed", "error": failure}})
                        elif provider == "anthropic":
                            frames.append({"type": "error", "error": {"type": "overloaded_error", "message": "interrupted"}})
                        else:
                            frames.append({"error": {**failure, "code": 503, "status": "UNAVAILABLE"}})
                super().send_events(frames)
        return Provider

    with gateway(binary, configure, upstream) as port:
        for retries in (0, 1):
            with clients(port, retries) as (dispatch, requests):
                for (route, provider), stream in itertools.product(NATIVE, (False, True)):
                    case = (route, provider, stream, 1, True, "decision-17")
                    for mode in ["success", 400, 429, 503, "empty", "committed", *(["truncated", "garbage", "error"] if stream else ["invalid"])]:
                        calls.clear()
                        requests.clear()
                        frames = []
                        failure = None
                        try:
                            reply = dispatch(case)
                            frames.extend(reply if stream else [reply])
                        except (openai.APIError, anthropic.APIError, genai.errors.APIError, httpx.HTTPError, ValueError) as exc:
                            failure = type(exc).__name__
                            status = getattr(exc, "status_code", None) or getattr(exc, "code", None)
                        detail = case[:3], mode, retries, len(requests), len(calls), failure
                        total += 1
                        hops += len(calls)
                        require(1 <= len(requests) <= retries + 1 and len(calls) == len(requests), detail)
                        for call in calls:
                            require(not verify_wire(case, [call]), detail)
                        if mode == "success":
                            require(len(requests) == 1 and not failure and useful(result(case, frames if stream else frames[0])), detail)
                        elif mode in ("truncated", "garbage", "error"):
                            require(len(requests) == 1 and "continued safely" in str(frames), detail)
                            require(failure or not clean_stop(provider, frames), detail)
                        elif mode == "committed":
                            require(len(requests) == 1 and failure and status == 424, detail)
                        elif mode == 503 and provider == "openai" and not stream:
                            require(len(requests) == retries + 1 and failure and status == 503, detail)
                        elif mode == 400:
                            require(len(requests) == 1 and failure, detail)
                        else:
                            require(failure or not frames or not clean_stop(provider, frames), detail)
    print("SDK failure matrix", total, "provider calls", hops, flush=True)


def buffered_replies(binary):
    # A provider may complete the turn in a single JSON body, including a
    # large, pretty-printed one. Keep client retries enabled to catch replays.
    calls = []

    def upstream(base):
        class Provider(handler(base, calls, buffered=True)):
            def send_json(self, body, status=200, headers=None):
                if self.command != "POST" or not large:
                    return super().send_json(body, status, headers)
                data = json.dumps(body, indent=2).replace("continued safely", expected).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(data)
        return Provider

    count = 0
    with gateway(binary, configure, upstream) as port, clients(port, 1) as (dispatch, requests):
        for (route, provider), large in itertools.product(NATIVE, (False, True)):
            count += 1
            calls.clear()
            requests.clear()
            expected = "continued safely" + ("x" * 16000 if large else "")
            case = (route, provider, True, 1, True, "decision-17")
            text, stop, cached = result(case, dispatch(case))
            problem = verify_wire(case, calls)
            require(len(requests) == 1 and not problem and useful((text, stop, cached), expected),
                    (case, len(requests), problem, len(text), stop, cached))
    print("JSON replies to streaming requests", count, flush=True)


def buffered_calls(binary):
    # Keep both calls independent, including their arguments, even if an
    # adapter has to translate whole JSON to events for a different client.
    calls = []
    tools = [(f"call_{i}", f"name_{i}", {"key": i}) for i in (3, 4)]

    def upstream(base):
        class Provider(handler(base, calls, buffered=True)):
            def send_json(self, body, status=200, headers=None):
                if self.command != "POST":
                    return super().send_json(body, status, headers)
                if self.path.endswith("/messages"):
                    body.update(content=[dict(type="tool_use", id=c, name=n, input=a) for c, n, a in tools], stop_reason="tool_use")
                elif self.path.endswith("/responses"):
                    body.update(output=[dict(type="function_call", id="fc_"+c, call_id=c, name=n, arguments=json.dumps(a),
                                             status="completed") for c, n, a in tools])
                elif "/gemini/models/" in self.path:
                    body["candidates"][0]["content"]["parts"] = [{"functionCall": dict(id=c, name=n, args=a)} for c, n, a in tools]
                else:
                    actions = [dict(id=c, type="function", function=dict(name=n, arguments=json.dumps(a))) for c, n, a in tools]
                    body["choices"] = [dict(index=0, finish_reason="tool_calls", message=dict(role="assistant", tool_calls=actions))]
                if failed:
                    body.update(error={"message": "interrupted", "code": 503 if provider == "gemini" else "server_error", "type": "api_error"})
                return super().send_json(body, status, headers)
        return Provider

    count = 0
    with gateway(binary, configure, upstream) as port, clients(port, 1) as (dispatch, requests):
        for (route, _), (_, provider), failed in itertools.product(NATIVE, NATIVE, (False, True)):
            count += 1
            calls.clear()
            requests.clear()
            frames = []
            error = None
            case = (route, provider, True, 0, False, "decision-17")
            try:
                frames.extend(dispatch(case))
            except (openai.APIError, anthropic.APIError, genai.errors.APIError) as exc:
                error = exc
            context = route, provider, failed, len(requests), len(calls)
            require(len(requests) == 1 and not verify_wire(case, calls), context)
            if route.endswith("/completions"):
                choices = [c for e in frames for c in e.choices]
                items = [t for c in choices for t in c.delta.tool_calls or []]
                require([t.index for t in items] == [0, 1], context)
                received = [(t.id, t.function.name, json.loads(t.function.arguments)) for t in items]
                finished = any(c.finish_reason == "tool_calls" for c in choices)
            elif route.endswith("/responses"):
                received = [(e.item.call_id, e.item.name, json.loads(e.item.arguments)) for e in frames if e.type == "response.output_item.done"]
                finished = clean_stop("openai", frames)
                if not error:
                    terminal = frames[-1]
                    require(terminal.type == ("response.failed" if failed else "response.completed"), context)
                    require([(t.call_id, t.name, json.loads(t.arguments)) for t in terminal.response.output] == received, context)
                    error = terminal.response.error
            elif route.endswith("/messages"):
                items = {e.index: e.content_block for e in frames if e.type == "content_block_start"}
                received = [(t.id, t.name, json.loads("".join(e.delta.partial_json for e in frames
                             if e.type == "content_block_delta" and e.index == index))) for index, t in items.items()]
                finished = any(e.type == "message_delta" and e.delta.stop_reason == "tool_use" for e in frames)
            else:
                received = [(p.function_call.id, p.function_call.name, p.function_call.args) for e in frames for c in e.candidates or []
                            if c.content for p in c.content.parts or [] if p.function_call]
                finished = clean_stop("gemini", frames)
                require(not any(e.prompt_feedback for e in frames), context)
                if failed:
                    require(isinstance(error, genai.errors.APIError) and error.code >= 500, (context, error))
            require(received == tools and finished != failed and bool(error) == failed, (context, received, finished, error))
    print("Parallel tool calls across SDKs", count, flush=True)


def interrupted_turns(binary):
    # Client retries deliberately remain enabled. A single completed
    # action must stay single across both layers.
    def pool(config):
        config["providers"].pop("backup")
        config["client"].update(disable_content_logging=True, compat={"should_drop_params": False, "should_convert_params": False})
        config["providers"]["openai"]["network_config"]["max_retries"] = 1

    item = {"type": "mcp_call", "id": "mcp_17", "name": "submit", "server_label": "local",
            "arguments": "{}", "status": "completed", "output": "receipt-17"}
    job_error = {"code": "rate_limit_exceeded", "message": "Job interrupted"}
    outputs = (
        {"id": "resp_17", "output": [item]},
        {"id": "resp_17", "output": [item], "usage": {"input_tokens": "unreadable"}},
        {"response": {"id": "resp_17", "output": [item], "error": job_error}},
        {"id": "resp_17", "background": True, "status": "queued"},
        {"id": "resp_17", "output": True},
        {"id": "resp_17", "choices": [{"message": {"role": "assistant", "content": "done"}}]},
        {"id": "resp_17", "output": [], "usage": {"output_tokens": 0}},
    )
    failed_job = {"object": "response", "id": "resp_17", "status": "failed", "output": [], "error": job_error}
    jobs = (failed_job, {"response": failed_job}, {"result": dict(failed_job, status="cancelled")})
    count = 0
    with application(binary, pool, lambda base: base) as fixture, openai.OpenAI(
        api_key="test-key", max_retries=1, http_client=httpx.Client(trust_env=False, timeout=12),
        base_url=f"http://127.0.0.1:{fixture.args.port}/v1"
    ) as client:
        for stream, status, earlier, data in itertools.product((False, True), (200, 400, 401, 429, 503), (False, True), (*outputs, *jobs)):
            count += 1
            context = stream, status, earlier, data
            fixture.requests.clear()
            fixture.outcomes.clear()
            if earlier:
                fixture.outcomes.append("reject")
            fixture.outcomes.append((status, data))
            try:
                request = history("roll", "decision", stream, "")
                if stream:
                    request.pop("stream")
                    with client.responses.stream(**request) as events:
                        terminal = list(events)[-1]
                        result = terminal.response
                else:
                    result = client.responses.create(**request)
            except openai.APIStatusError as failure:
                require(data in outputs[4:6] and failure.status_code == 424, (context, failure))
                require(failure.response.headers.get("x-should-retry") == "false" and "resp_17" in str(failure), context)
            else:
                if data in jobs or "response" in data:
                    require(result.error and result.error.code == job_error["code"] and result.error.message == job_error["message"], context)
                if data == outputs[-1]:
                    require(result.status == "completed" and result.output_text == "continued safely", context)
                elif data in jobs:
                    job = data.get("response", data.get("result", data))
                    require(result.id == job["id"] and result.status == job["status"] and not result.output, context)
                    require(not stream or terminal.type == "response.failed", context)
                else:
                    require(result.status == "failed" and result.id == "resp_17", context)
                    if data in outputs[:3]:
                        require(result.output[0].output == "receipt-17", context)
                    else:
                        require(data == outputs[3] and result.background, context)
            require(len(fixture.requests) == 1 + earlier + (data == outputs[-1]), (context, len(fixture.requests)))
    print("Interrupted turns with client retries", count, flush=True)


def clean_stop(provider, frames):
    if provider == "openai":
        return any(getattr(e, "type", None) == "response.completed" or getattr(e, "status", None) == "completed" for e in frames)
    if provider == "anthropic":
        return any(getattr(getattr(e, "delta", e), "stop_reason", None) == "end_turn" for e in frames)
    if provider == "gemini":
        return any(c.finish_reason == types.FinishReason.STOP for e in frames for c in e.candidates or [])
    return any(c.finish_reason == "stop" for e in frames for c in e.choices or [])


@contextmanager
def local_websocket(reply):
    def upstream(ws):
        while True:
            try:
                data = json.loads(ws.recv(timeout=30))
            except ConnectionClosed:
                return
            for event in reply(ws, data):
                ws.send(json.dumps(event))

    def models(connection, req):
        if req.path.endswith("/models"):
            return connection.respond(200, '{"data":[]}')

    with serve(upstream, "127.0.0.1", 0, process_request=models) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        yield f"http://127.0.0.1:{server.socket.getsockname()[1]}"
    thread.join(timeout=5)


def answer(model, index, text):
    return {"id": f"resp_{index}", "created_at": 1, "model": model, "object": "response",
            "status": "completed", "output": [{"id": f"msg_{index}", "type": "message", "role": "assistant", "status": "completed",
            "content": [{"type": "output_text", "text": text, "annotations": []}]}]}


def websocket_turns(binary):
    attempts = []
    count = 0

    def reply(ws, data):
        socket_id = ws.id
        attempts.append((socket_id, data))
        return runtime["response_events"](answer(data["model"], len(attempts), "continued safely"))

    def config(data):
        configure(data)
        data["providers"] = {name: data["providers"][name] for name in providers}
        for provider in data["providers"].values():
            provider["network_config"]["base_url"] = upstream
            if named:
                provider["keys"][0]["models"] = names

    with local_websocket(reply) as upstream:
        names = ["future-model", "gpt-4o", "nested/future", "another-model"]
        for providers, named in ((["openai"], False), (["relay"], False), (["openai", "relay"], False),
                                 (["openai", "relay"], True), (["local"], False)):
            with gateway(binary, config, lambda base: base) as port:
                for adaptive in (False, True):
                    cfg = admin(port, "adaptive-routing/config")
                    cfg.update(direction_selection_enabled=adaptive, route_selection_enabled=adaptive)
                    admin(port, "adaptive-routing/config", cfg, "PUT")
                    for path in ("/v1", "/openai/v1"):
                        url = f"http://127.0.0.1:{port}{path}"
                        with openai.OpenAI(api_key="test-key", base_url=url, max_retries=0, http_client=httpx.Client(trust_env=False)) as client:
                            for name in [*names, providers[0] + "/future-model"]:
                                opts = {"proxy": None, "open_timeout": 10, "close_timeout": 2}
                                with client.responses.connect(max_retries=0, websocket_connection_options=opts) as conn:
                                    before = len(attempts)
                                    params = {"model": name, "store": False, "input": "continue", "prompt_cache_key": "prefix-17"}
                                    for i in range(2):
                                        # recv() has no deadline and the peer can keep sending pings.
                                        deadline = threading.Timer(12, conn.close)
                                        deadline.start()
                                        try:
                                            conn.response.create(**params)
                                            for event in conn:
                                                if event.type in ("response.completed", "error", "response.failed", "response.incomplete"):
                                                    break
                                            else:
                                                raise AssertionError("WebSocket closed before a terminal event")
                                        finally:
                                            deadline.cancel()
                                        context = providers, named, adaptive, path, name, i
                                        require(event.type == "response.completed" and event.response.output_text == "continued safely", (context, event))
                                        require(len(attempts) == before + i + 1, context)
                                        socket_id, wire = attempts[-1]
                                        require(socket_id == attempts[before][0] and wire.get("store") is False, context)
                                        require(wire.get("prompt_cache_key") == "prefix-17" and wire.get("previous_response_id") == params.get("previous_response_id"), context)
                                        require(wire["model"] == (name.split("/", 1)[1] if name.split("/")[0] in providers else name), context)
                                        params["previous_response_id"] = event.response.id
                                count += 1
    print("SDK WebSocket pairs", count, flush=True)


def websocket_routes(binary):
    # A connection is not a permanent key grant. Change the pool between
    # turns and check the handshake, transport and original history together.
    calls = []

    def config(data):
        configure(data)
        providers = data["providers"]
        relay = providers["relay"]
        relay["network_config"]["base_url"] = upstream
        relay["custom_provider_config"]["request_path_overrides"] = {"websocket_responses": "/native/responses"}
        relay["keys"] = [dict(relay["keys"][0], id=k, name=k, value="sk-" + k) for k in ("first", "second", "third")]
        providers["openai"]["keys"] = []
        data["providers"] = {"relay": relay, "openai": providers["openai"], "bridge": {
            "network_config": providers["local"]["network_config"], "keys": [],
            "custom_provider_config": {"base_provider_type": "openai", "is_key_less": True,
                                       "allowed_requests": {"websocket_responses": False, "responses_stream": True, "responses": True}},
        }}

    def reply(ws, data):
        key = ws.request.headers.get("Authorization", "").removeprefix("Bearer sk-")
        calls.append((ws.id, ws.request.path, key, data))
        result = answer(data["model"], len(calls), "continued safely")
        if confirm:
            result["store"] = data["store"]
        return runtime["response_events"](result)

    count = 0
    with local_websocket(reply) as upstream:
        modes = ({"x-bf-session-id": "roll"}, {}, {"x-bf-session-id": "roll", "x-bf-session-affinity": "off"})
        for adaptive, stored, fallback, confirm, headers in itertools.product(*[(False, True)] * 4, modes):
            with application(binary, config, lambda base: base) as fixture:
                port = fixture.args.port
                cfg = admin(port, "adaptive-routing/config")
                cfg.update(direction_selection_enabled=adaptive, route_selection_enabled=adaptive)
                admin(port, "adaptive-routing/config", cfg, "PUT")
                for i, provider in enumerate(("relay", "bridge")):
                    target = {"provider": provider, "model": "chosen-model"}
                    first = {"provider": "openai", "model": "future-model"} if fallback else target
                    admin(port, "routing/rules", {
                        "name": "Route " + provider, "cel_expression": f'model == "via-{provider}"',
                        "targets": [dict(first, weight=1)], "fallbacks": [target] if fallback else [],
                        "scope": "global", "priority": i + 1, "enabled": True,
                    }, "POST")

                url = f"ws://127.0.0.1:{port}/openai/v1/responses"
                with connect(url, proxy=None, additional_headers=headers, open_timeout=10, close_timeout=2) as conn:
                    live = {k["name"]: k["id"] for k in admin(port, "providers/relay/keys")["keys"]}
                    previous = None
                    for i, provider in enumerate(("relay", "relay", "relay", "relay", "bridge")):
                        context = adaptive, stored, fallback, confirm, headers, i
                        if i in (2, 3):
                            admin(port, "providers/relay/keys/" + live.pop(calls[-1][2]), method="DELETE")
                        body = history("roll", f"step-{i}", False, "")
                        body.pop("stream")
                        body.update(type="response.create", model="via-" + provider, store=stored)
                        if previous and provider == "relay":
                            body["previous_response_id"] = previous
                        before = len(calls)
                        conn.send(json.dumps(body))
                        for _ in range(50):
                            event = json.loads(conn.recv(timeout=10))
                            if event["type"] in ("response.completed", "error", "response.failed", "response.incomplete"):
                                break
                        require(event["type"] == "response.completed", (context, event))
                        result = event["response"]
                        require(result["output"][0]["content"][0]["text"] == "continued safely", (context, result))
                        previous = result["id"]
                        if provider == "relay":
                            require(len(calls) == before + 1 and not fixture.requests, (context, len(calls), len(fixture.requests)))
                            socket_id, path, key, wire = calls[-1]
                            require(path == "/native/responses" and key in live, (context, path, key, live))
                            if i > 0:
                                require((socket_id == calls[-2][0]) == (i == 1), context)
                        else:
                            require(len(calls) == before and len(fixture.requests) == 1, (context, len(calls), len(fixture.requests)))
                            wire = fixture.requests[-1]["body"]
                        fields = ("input", "prompt_cache_key", "tools", "reasoning", "store", "previous_response_id")
                        require(wire["model"] == "chosen-model" and all(body.get(k) == wire.get(k) for k in fields),
                                (context, wire["model"], [k for k in fields if body.get(k) != wire.get(k)]))
                        count += 1
    print("WebSocket route and key changes", count, flush=True)


def saturation(binary, workers, size, turns):
    # The same bytes split into hundreds of messages exercise a very different
    # path from one padded instruction. Each worker keeps its own socket.
    bodies, attempts = {}, {}
    barrier = threading.Barrier(workers, timeout=30)

    def config(data):
        configure(data)
        provider = data["providers"]["relay"]
        data["providers"] = {"relay": provider}
        provider["network_config"]["base_url"] = upstream

    def reply(ws, data):
        socket_id = ws.id
        key = data["prompt_cache_key"]
        terminal = data["input"][-1]["content"]
        expected = bodies[key]
        same = (data.get("model") == "test-model" and all(data.get(k) == expected[k] for k in expected if k not in ("model", "input"))
                and data["input"][:-1] == expected["input"][:-1])
        attempts[key].append((socket_id, terminal, same))
        yield {"type": "response.completed", "sequence_number": 0, "response": answer("test-model", terminal, terminal)}

    def worker(i):
        key = f"session-{i}"
        attempts[key] = []
        body = bodies[key] = history(key, "warmup", True, "")
        # Compare identical upstream work even across releases that forced
        # storage on. The SDK continuation test separately demands store=false.
        body.update(model="relay/test-model", type="response.create", store=True)
        del body["stream"]
        body["input"][:0] = [{"type": "message", "role": "user", "content": str(j) + "-" + "x" * (452000 // size),
                              "extension": j} for j in range(size)]
        url = f"ws://127.0.0.1:{port}/v1/responses"
        with connect(url, proxy=None, open_timeout=10, close_timeout=2, additional_headers={"x-bf-session-id": key}) as conn:
            def exchange(tag):
                body["input"][-1]["content"] = tag
                conn.send(json.dumps(body))
                event = json.loads(conn.recv(timeout=12))
                require(event.get("type") == "response.completed" and event["response"]["output"][0]["content"][0]["text"] == tag, event)
            exchange("warmup")
            barrier.wait()
            start = time.monotonic()
            timings = []
            for n in range(turns):
                before = time.monotonic()
                exchange(f"{i}-{n}")
                timings.append(time.monotonic() - before)
            return start, time.monotonic(), timings

    with local_websocket(reply) as upstream, gateway(binary, config, lambda base: base) as port:
        with concurrent.futures.ThreadPoolExecutor(workers) as pool:
            traces = list(pool.map(worker, range(workers)))
    for i in range(workers):
        calls = attempts[f"session-{i}"]
        require(len(calls) == turns + 1 and len({c[0] for c in calls}) == 1, (i, len(calls)))
        require(all(c[2] for c in calls) and [c[1] for c in calls] == ["warmup", *(f"{i}-{n}" for n in range(turns))], i)
    elapsed = max(t[1] for t in traces) - min(t[0] for t in traces)
    timings = [v for _, _, times in traces for v in times]
    row = {"binary": binary, "workers": workers, "items": size, "turns": len(timings),
           "useful_rpm": round(60 * len(timings) / elapsed, 1),
           "median_ms": round(statistics.median(timings) * 1000, 3), "useful_p95_ms": p95(timings)}
    print(json.dumps(row), flush=True)
    return row


def benchmark(opt):
    regressions = {}
    for size in (10, 800):
        deltas = {"useful_rpm": [], "useful_p95_ms": []}
        for n in range(opt.trials):
            order = [opt.baseline, opt.binary] if opt.baseline else [opt.binary]
            if n % 2:
                order.reverse()
            rows = [saturation(path, opt.workers, size, opt.turns) for path in order]
            if len(rows) == 2:
                for k in deltas:
                    deltas[k].append((rows[-1][k] - rows[0][k]) * (-1 if n % 2 else 1))
        if opt.baseline:
            comparison = paired_regressions(deltas)
            print(json.dumps({"items": size, **comparison, "median_delta": {k: round(statistics.median(v), 3) for k, v in deltas.items()}}))
            regressions.update(comparison["regressions"])
    return int(bool(regressions))


def javascript(binary):
    calls = []
    script = Path(__file__).with_suffix(".mjs")
    with gateway(binary, configure, lambda base: handler(base, calls)) as port:
        with tempfile.TemporaryDirectory() as tmp:
            subprocess.run(["npm", "install", "--prefix", tmp, "--no-audit", "--no-fund", "--ignore-scripts",
                            "ai@7.1.5", "@ai-sdk/openai@4.0.134", "@ai-sdk/openai-compatible@3.0.105",
                            "@ai-sdk/anthropic@4.0.120", "@ai-sdk/google@4.0.139", "zod@4.6.7"], check=True, timeout=180)
            run = subprocess.run(["node", "--input-type=module", "-", str(port), *PROVIDERS],
                                 input=script.read_text(), cwd=tmp, env={"PATH": os.environ.get("PATH", os.defpath), "HOME": tmp},
                                 text=True, stdout=subprocess.PIPE, timeout=240, check=True)
    records = [json.loads(s) for s in run.stdout.splitlines()]
    require(len(records) == len(calls) == 5 * len(PROVIDERS) * 4, (len(records), len(calls)))
    for case, (path, body) in zip(records, calls, strict=True):
        require(not destination(path, body, case["target"]), case)
        require(bool(body.get("stream") or ":streamGenerateContent" in path) == case["stream"], case)
        markers = ["policy-17", "decision-17"]
        if case["history"]:
            markers.extend(["arg-17", "receipt-17"])
            ids = [item.get(field) for item, field in tool_references(path, body)]
            require(ids == ["call_0", "call_0"], (case, ids))
        wire = list(values(body))
        require(all(any(token in value for value in wire) for token in markers), case)
        if case["source"] in ("responses", "chat") and case["target"] in ("openai", "relay", "local"):
            require(body.get("prompt_cache_key") == "prefix-17", case)
    print("JavaScript SDK projections", len(calls), flush=True)


def local_only(sock, target):
    if isinstance(target, tuple):
        require(target[0] in ("127.0.0.1", "::1"), "non-fixture connection")
    return socket_connect(sock, target)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--javascript", action="store_true", help="run AI SDK clients with Node and disposable npm dependencies")
    mode.add_argument("--benchmark", action="store_true", help="measure WebSocket saturation using long inputs")
    parser.add_argument("--baseline")
    parser.add_argument("--trials", type=int, default=1)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--turns", type=int, default=30)
    opt = parser.parse_args()
    if min(opt.trials, opt.workers, opt.turns) < 1:
        parser.error("trials, workers and turns must be positive")
    socket_connect = socket.socket.connect
    with patch.object(socket.socket, "connect", local_only):
        if opt.javascript:
            javascript(opt.binary)
            raise SystemExit(0)
        if opt.benchmark or opt.baseline:
            raise SystemExit(benchmark(opt))
        projections(opt.binary)
        handovers(opt.binary)
        faults(opt.binary)
        buffered_replies(opt.binary)
        buffered_calls(opt.binary)
        interrupted_turns(opt.binary)
        websocket_turns(opt.binary)
        websocket_routes(opt.binary)
