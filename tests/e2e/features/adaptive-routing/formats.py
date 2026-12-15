#!/usr/bin/env python3
"""Exercise the actual HTTP converters with synthetic, reproducible histories.

python3 formats.py --binary tmp/bifrost-http [--seed 17] [--examples 180]
"""

import argparse
import collections
import copy
import itertools
import json
import random

from traffic import admin, application, gateway, history, request, useful

ROUTES = ("/v1/responses", "/openai/v1/responses", "/v1/chat/completions",
          "/openai/v1/chat/completions", "/anthropic/v1/messages", "/genai/v1beta/models/")
PROVIDERS = ("openai", "relay", "anthropic", "gemini", "perplexity", "local", "openrouter")


def configure(config):
    url = config["providers"]["openai"]["network_config"]["base_url"]
    config["client"].update(disable_content_logging=True, compat={"should_drop_params": False, "should_convert_params": False})
    config["providers"] = {}
    for name in PROVIDERS:
        provider = config["providers"][name] = {
            "network_config": {"base_url": url + "/" + name, "max_retries": 0, "default_request_timeout_in_seconds": 5},
            "keys": [{"id": name, "name": name, "value": "sk-test-" + name, "models": ["*"], "weight": 1}],
        }
        if name in ("relay", "local"):
            provider["custom_provider_config"] = {"base_provider_type": "openai", "is_key_less": name == "local"}
            if name == "local":
                provider["keys"] = []


def turn(route, provider, stream, depth, cache, token):
    model = provider + ("/sonar" if provider == "perplexity" else "/test-model")
    prompt = "start " + token
    data = {"model": model, "stream": stream}
    items = []
    for i in range(depth):
        call, result = f"call_{i}", f"receipt-{i} " + token
        arg = {"value": f"arg-{i} " + token}
        if route.endswith("/responses"):
            items.extend([{"type": "function_call", "name": "lookup", "call_id": call, "arguments": json.dumps(arg, ensure_ascii=False)},
                          {"type": "function_call_output", "call_id": call, "output": result}])
        elif route.endswith("/messages"):
            items.extend([{"role": "assistant", "content": [{"type": "tool_use", "name": "lookup", "id": call, "input": arg}]},
                          {"role": "user", "content": [{"type": "tool_result", "tool_use_id": call, "content": result}]}])
        elif route.endswith("/models/"):
            items.extend([{"role": "model", "parts": [{"functionCall": {"id": call, "name": "lookup", "args": arg}}]},
                          {"role": "user", "parts": [{"functionResponse": {"id": call, "name": "lookup", "response": {"output": result}}}]}])
        else:
            tool = {"type": "function", "id": call, "function": {"name": "lookup", "arguments": json.dumps(arg, ensure_ascii=False)}}
            items.extend([{"role": "assistant", "tool_calls": [tool]}, {"role": "tool", "tool_call_id": call, "content": result}])

    if route.endswith("/models/"):
        path = route + model + (":streamGenerateContent?alt=sse" if stream else ":generateContent")
        payload = {"contents": [{"role": "user", "parts": [{"text": prompt}]}, *items]}
        if cache and provider == "gemini":
            payload["cachedContent"] = "cachedContents/context-ref"
        return path, payload
    if route.endswith("/messages"):
        data["max_tokens"] = 256
        if cache:
            prompt = [{"type": "text", "text": prompt, "cache_control": {"type": "ephemeral"}}]
    elif cache:
        data["prompt_cache_key"] = "stable-prefix"
    data["input" if route.endswith("/responses") else "messages"] = [{"role": "user", "content": prompt}, *items]
    return route, data


def handler(base, calls, status=lambda: 200, *, buffered=False):
    class Provider(base):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            calls.append((self.path, body))
            if buffered:
                body = {**body, "stream": False}
            code = status()
            if code != 200:
                reason = {400: "INVALID_ARGUMENT", 401: "UNAUTHENTICATED", 429: "RESOURCE_EXHAUSTED", 503: "UNAVAILABLE"}
                return self.send_json({"error": {"status": reason[code], "code": code, "message": "provider-refusal"}}, code)
            if ":countTokens" in self.path:
                return self.send_json({"totalTokens": 1147, "cachedContentTokenCount": 1024})
            if self.path.endswith("/responses"):
                return self.serve_responses("local", body)
            if self.path.endswith("/messages"):
                usage = {"input_tokens": 176, "cache_read_input_tokens": 1024, "output_tokens": 2}
                msg = {"id": "msg_1", "model": "test-model", "type": "message", "role": "assistant", "usage": usage}
                if not body.get("stream"):
                    return self.send_json({**msg, "content": [{"type": "text", "text": "continued safely"}], "stop_reason": "end_turn"})
                events = [
                    {"type": "message_start", "message": {**msg, "content": []}},
                    {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
                    {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "continued safely"}},
                    {"type": "content_block_stop", "index": 0},
                    {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 2}},
                    {"type": "message_stop"},
                ]
            elif "/gemini/models/" in self.path:
                reply = {"modelVersion": "test-model", "responseId": "rep_1",
                         "candidates": [{"index": 0, "content": {"role": "model", "parts": [{"text": "continued safely"}]}, "finishReason": "STOP"}],
                         "usageMetadata": {"promptTokenCount": 1200, "cachedContentTokenCount": 1024, "candidatesTokenCount": 2, "totalTokenCount": 1202}}
                if buffered or ":streamGenerateContent" not in self.path:
                    return self.send_json(reply)
                events = [reply]
            else:
                msg = {"id": "chatcmpl-mock", "created": 1, "model": "test-model"}
                content = {"role": "assistant", "content": "continued safely"}
                usage = {"prompt_tokens": 1200, "prompt_tokens_details": {"cached_tokens": 1024}, "completion_tokens": 2, "total_tokens": 1202}
                if not body.get("stream"):
                    return self.send_json({**msg, "object": "chat.completion", "choices": [{"index": 0, "message": content, "finish_reason": "stop"}], "usage": usage})
                msg["object"] = "chat.completion.chunk"
                events = [{**msg, "choices": [{"index": 0, "delta": content, "finish_reason": None}]},
                          {**msg, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}], "usage": usage}, "[DONE]"]
            self.send_events(events)
    return Provider


def values(node):
    if isinstance(node, dict):
        for v in node.values():
            yield from values(v)
    elif isinstance(node, list):
        for v in node:
            yield from values(v)
    elif isinstance(node, str):
        if node.startswith("{"):
            try:
                yield from values(json.loads(node))
                return
            except ValueError:
                pass
        yield node


def completed(route, stream, reply):
    code, text = reply
    if code != 200:
        return False
    if route.endswith("/responses"):
        return useful(reply, "continued safely", stream)
    try:
        frames = ([json.loads(line[5:]) for line in text.splitlines()
                   if line.startswith("data:") and line[5:].strip() != "[DONE]"] if stream else [json.loads(text)])
        if any(f.get("error") for f in frames):
            return False
        if route.endswith("/messages"):
            if stream:
                output = "".join(f.get("delta", {}).get("text", "") for f in frames)
                done = frames[-1]["type"] == "message_stop" and any(f.get("delta", {}).get("stop_reason") == "end_turn" for f in frames)
            else:
                output = frames[0]["content"][0]["text"]
                done = frames[0]["stop_reason"] == "end_turn"
            cached = max(f.get("message", f).get("usage", {}).get("cache_read_input_tokens", 0) for f in frames)
        elif route.endswith("/models/"):
            candidates = [c for f in frames for c in f.get("candidates", [])]
            output = "".join(p.get("text", "") for c in candidates for p in c.get("content", {}).get("parts", []))
            done = candidates[-1]["finishReason"] == "STOP"
            cached = frames[-1]["usageMetadata"]["cachedContentTokenCount"]
        else:
            choices = [c for f in frames for c in f.get("choices", [])]
            output = "".join(c.get("delta" if stream else "message", {}).get("content") or "" for c in choices)
            done = choices[-1]["finish_reason"] == "stop" and (not stream or text.rstrip().endswith("[DONE]"))
            cached = frames[-1]["usage"]["prompt_tokens_details"]["cached_tokens"]
        return output == "continued safely" and done and cached == 1024
    except (ValueError, KeyError, TypeError, IndexError):
        return False


def compatibility(port, calls):
    # The fixture has a catalogue entry without reasoning/tool support and an
    # unlisted model. A request-scoped projection must never become the source.
    for route, stream in itertools.product(ROUTES[:2], (False, True)):
        payload = history("worker", "continue", stream, "stable")
        for model, drop in [("test-model", True), ("future-model", True), ("test-model", False)]:
            payload["model"] = "openai/" + model
            calls.clear()
            headers = {"session-id": "worker", "x-bf-compat": '["should_drop_params"]' if drop else "[]"}
            reply = request(port, route, payload, headers)
            if not useful(reply, "continued safely", stream) or len(calls) != 1:
                return "compatibility delivery"
            _, body = calls[0]
            if body.get("model") != model or body.get("input") != payload["input"]:
                return "history mutated"
            fields = ("tools", "include", "reasoning", "prompt_cache_key")
            if model == "test-model" and drop:
                if any(k in body for k in fields):
                    return "explicit projection"
            elif any(body.get(k) != payload[k] for k in fields):
                return "projection leaked"


def destination(path, body, provider, model=None):
    if not path.startswith("/" + provider + "/"):
        return "wrong destination"
    model = model or ("sonar" if provider == "perplexity" else "test-model")
    if provider == "gemini":
        if not path.startswith(f"/gemini/models/{model}:") or body.get("model", model) != model:
            return "wrong resource"
    elif body.get("model") != model:
        return "wrong model"


def tool_references(path, body):
    # Inspect the fields a provider uses, not matching strings in metadata.
    for item in body.get("input", []):
        if item.get("type") in ("function_call", "function_call_output"):
            yield item, "call_id"
    for message in body.get("messages", []):
        if path.endswith("/messages"):
            for block in message.get("content", []):
                if isinstance(block, dict) and block.get("type") in ("tool_use", "tool_result"):
                    yield block, "id" if block["type"] == "tool_use" else "tool_use_id"
        else:
            for tool in message.get("tool_calls", []):
                yield tool, "id"
            if message.get("role") == "tool":
                yield message, "tool_call_id"
    for content in body.get("contents", []):
        for part in content.get("parts", []):
            for kind in ("functionCall", "functionResponse"):
                if kind in part:
                    yield part[kind], "id"


def verify_wire(case, upstream):
    route, provider, stream, depth, cache, token = case
    if len(upstream) != 1:
        return f"{len(upstream)} calls"
    path, body = upstream[0]
    if problem := destination(path, body, provider):
        return problem
    if bool(body.get("stream") or ":streamGenerateContent" in path) != stream:
        return "stream changed"
    expected = ["start " + token]
    for i in range(depth):
        expected.extend([f"arg-{i} " + token, f"receipt-{i} " + token])
    if provider == "gemini":
        items, pair = body.get("contents", []), ["model", "user"]
    elif path.endswith("/responses"):
        items, pair = body.get("input", []), ["function_call", "function_call_output"]
    else:
        items, pair = body.get("messages", []), ["assistant", "user" if provider == "anthropic" else "tool"]
    roles = [item.get("role") or item.get("type") for item in items if item.get("type") != "reasoning"]
    if roles != ["user", *pair * depth]:
        return "message roles"
    fields = list(values(items))
    actual = [v for v in fields if token in v]
    if expected != actual:
        return "history"
    ids = [item.get(field) for item, field in tool_references(path, body)]
    if ids != [f"call_{i}" for i in range(depth) for _ in range(2)] or fields.count("lookup") != depth * (2 if provider == "gemini" else 1):
        return "tool correlation"
    if provider == "perplexity" and not path.endswith("/chat/completions"):
        return "chat-only adapter"
    if cache and provider == "gemini" and route.endswith("/models/") and body.get("cachedContent") != "cachedContents/context-ref":
        return "named cache"
    if cache and provider == "anthropic" and route.endswith("/messages"):
        if body["messages"][0]["content"][0].get("cache_control") != {"type": "ephemeral"}:
            return "cache breakpoint"
    if cache and provider in ("openai", "relay", "local") and route in ROUTES[:4] and body.get("prompt_cache_key") != "stable-prefix":
        return "cache key"


def verify(case, upstream, reply):
    route, provider, stream, *_ = case
    return verify_wire(case, upstream) or (None if completed(route, stream, reply) else f"delivery {route} via {provider} stream={stream}")


def challenge(case, upstream, reply):
    # Corrupt actual captures. An oracle that accepts these provides false
    # confidence even if both the producer and consumer agree on the mistake.
    path, body = upstream[0]
    code, text = reply
    count = 0

    def detect(name, calls=upstream, response=reply):
        nonlocal count
        count += 1
        if not verify(case, calls, response):
            raise AssertionError(("undetected mutation", name, case))

    detect("veto", [])
    detect("second attempt", upstream * 2)
    if case[1] == "gemini":
        detect("wrong resource", [(path.replace("/models/test-model:", "/models/other:"), body)])
    else:
        detect("wrong model", [(path, {**body, "model": "other"})])
    changed = copy.deepcopy(body)
    items = next(changed[k] for k in ("input", "contents", "messages") if k in changed)
    items[0]["role"] = "assistant"
    detect("wrong role", [(path, changed)])
    moved = {**body, "metadata": {"conversation": items}}
    for field in ("input", "messages", "contents"):
        moved.pop(field, None)
    detect("history outside model input", [(path, moved)])
    changed = copy.deepcopy(body)
    result, key = list(tool_references(path, changed))[1]
    result["unrelated"], result[key] = result[key], "unpaired"
    detect("correct ID in the wrong field", [(path, changed)])
    for name, old, new in (("earlier arguments", "arg-0 ", "bad-0 "), ("lost receipt", "receipt-0 ", ""),
                           ("tool result attached to another call", "call_0", "call_2"), ("tool name", "lookup", "discard")):
        changed = json.loads(json.dumps(body).replace(old, new, 1))
        detect(name, [(path, changed)])
    for field in ("prompt_cache_key", "cachedContent"):
        if field in body and case[1] in ("openai", "relay", "local", "gemini"):
            detect(field, [(path, {k: v for k, v in body.items() if k != field})])
    detect("lost answer", response=(code, text.replace("continued safely", "wrong")))
    detect("lost cached-token count", response=(code, text.replace("1024", "0")))
    if case[2]:
        detect("truncated stream", response=(code, text.rstrip().rsplit("\n\n", 1)[0]))
    return count


def prefix_replay(binary):
    # The next turn uses what the client actually received. Tool arguments
    # are strings: parsing and sorting a JSON object can break prefix reuse.
    calls = []
    changes = [{"type": "reasoning", "id": "rs_old", "action": "removed", "reason": "prefix_mismatch"}]
    states = [
        {"id": "rs_17", "type": "reasoning", "summary": [], "status": "completed", "encrypted_content": "signature"},
        {"id": "msg_17", "type": "message", "role": "assistant", "phase": "commentary", "status": "completed",
         "content": [{"type": "output_text", "text": "Decision HARBOR", "annotations": []}]},
        {"id": "cmp_17", "type": "compaction", "encrypted_content": "checkpoint"},
        {"id": "cfg_17", "type": "configuration_update", "reasoning": {"effort": "high"}},
        {"id": "future_17", "type": "future_state", "encrypted_content": "opaque", "vendor": {"slot": 7}},
    ]

    def emit(base):
        class Provider(handler(base, calls)):
            def serve_responses(self, key, body):
                if len(calls) > 1:
                    return super().serve_responses(key, body)
                reply = {"id": "resp_1", "model": body["model"], "object": "response", "created_at": 1, "status": "completed",
                         "output": items, "input_transformations": changes}
                return self.send_turn(reply) if body.get("stream") else self.send_json(reply)
        return Provider

    with gateway(binary, configure, emit) as port:
        count = 0
        for route, provider, stream, item in itertools.product(ROUTES[:2], ("openai", "relay"), (False, True), states):
            count += 1
            calls.clear()
            arguments = '{"z": 7, "name":"HARBOR ∆", "a":1}'
            items = [item, {"type": "function_call", "name": "lookup", "id": "fc_17", "status": "completed",
                            "call_id": "call_17", "arguments": arguments}]
            session = "client-" + str(count)
            headers = {"session-id": session}
            payload = history(session, "decision", stream, "stable prefix")
            payload["model"] = provider + "/test-model"
            code, raw = request(port, route, payload, headers)
            case = route, provider, stream, item["type"]
            if code != 200 or len(calls) != 1:
                raise AssertionError((case, "initial delivery", code))
            if stream:
                events = [json.loads(s[5:]) for s in raw.splitlines() if s.startswith("data:") and s[5:].strip() != "[DONE]"]
                if events[-1]["type"] != "response.completed" or [e["item"] for e in events if e["type"] == "response.output_item.done"] != items:
                    raise AssertionError((case, "stream replay"))
                reply = events[-1]["response"]
            else:
                reply = json.loads(raw)
            if reply["output"] != items or reply.get("input_transformations") != changes:
                raise AssertionError((case, "output projection", reply.get("output"), reply.get("input_transformations")))
            result = {"type": "function_call_output", "call_id": "call_17", "output": '{"z":2,"a":"receipt-17"}'}
            payload["input"].extend([*reply["output"], result])
            payload["stream"] = not stream
            second = request(port, route, payload, headers)
            if len(calls) != 2 or not useful(second, "continued safely", not stream):
                raise AssertionError((case, "continuation", second[0], len(calls)))
            before, after = [body for _, body in calls]
            if after["input"] != before["input"] + items + [result] or after["input"] != payload["input"]:
                raise AssertionError((case, "changed prefix"))
            for k in ("instructions", "prompt_cache_key", "reasoning", "tools"):
                if not before.get(k) == after.get(k) == payload[k]:
                    raise AssertionError((case, k))
            # Keep the canonical conversation on the client. A different API
            # may project reasoning away. A later turn on the original API
            # still needs the signatures AND the work performed in between.
            for target in PROVIDERS:
                index = len(calls)
                model = "sonar" if target == "perplexity" else "future-model"
                hop = dict(payload, model=target + "/" + model, stream=False)
                middle = request(port, route, hop, headers)
                opaque = item["type"] in ("compaction", "future_state")
                if middle[0] == 400 and opaque and target in ("anthropic", "gemini", "perplexity"):
                    if len(calls) != index or "export" not in middle[1]:
                        raise AssertionError((case, target, "unusable checkpoint"))
                    answer = []
                else:
                    if not useful(middle, "continued safely", False) or len(calls) != index + 1:
                        raise AssertionError((case, target, "handoff", middle[0]))
                    path, sent = calls[index]
                    if problem := destination(path, sent, target, model):
                        raise AssertionError((case, target, problem))
                    markers = list(values(sent))
                    if any(markers.count(v) != 1 for v in ("saved-" + session, "HARBOR ∆", "receipt-17")):
                        raise AssertionError((case, target, "handoff lost work"))
                    if opaque and item["encrypted_content"] not in markers:
                        raise AssertionError((case, target, "checkpoint lost"))
                    answer = json.loads(middle[1])["output"]
                    index += 1
                last = dict(payload, input=[*payload["input"], *answer, {"role": "user", "content": "finish"}])
                end = request(port, route, last, headers)
                if not useful(end, "continued safely", not stream) or len(calls) != index + 1:
                    raise AssertionError((case, target, "return", end[0]))
                path, sent = calls[index]
                if destination(path, sent, provider) or sent["input"] != last["input"] or sent.get("prompt_cache_key") != session:
                    raise AssertionError((case, target, "changed history on return"))
        print("Prefix replays", count, "handoffs and returns", count * len(PROVIDERS), flush=True)


def ownership(binary):
    # Disabling affinity disables binding. Access and the opportunity to
    # continue on a different permitted key belong to this request.
    def pool(config):
        config["providers"].pop("backup")
        config["client"].update(disable_content_logging=True, compat={"should_drop_params": False, "should_convert_params": False})
        provider = config["providers"]["openai"]
        provider["keys"].append(dict(provider["keys"][0], name="third", value="sk-adaptive-third", id="third-key"))
        provider["network_config"]["max_retries"] = 0

    with application(binary, pool, lambda base: base) as fixture:
        port = fixture.args.port
        total = 0
        for size in (3, 2, 1):
            if size < 3:
                removed = "third-key" if size == 2 else "healthy-key"
                admin(port, "providers/openai/keys/" + removed, method="DELETE")
            for mode, stream, pin, state, outcome in itertools.product(
                ("none", "off", "active"), (False, True), (False, True),
                ("reasoning", "compaction", "mixed", "future"), ("once", "all", "invalid", 401, 429, 503, "receipt", "unknown", "partial")
            ):
                mixed = outcome not in ("once", "all", "invalid")
                if mixed and (pin or size == 1 or outcome == "partial" and not stream):
                    continue
                total += 1
                context = size, mode, stream, pin, state, outcome
                session = f"synthetic-{total}"
                payload = history(session, "decision", stream, "")
                if state != "reasoning":
                    kind = "future" if state == "future" else "compaction"
                    payload["input"][:0 if state == "mixed" else 1] = [
                        {"type": kind, "id": "cmp_17", "encrypted_content": "checkpoint"}
                    ]
                headers = {} if mode == "none" else {"x-bf-session-id": session}
                if mode == "off":
                    headers["x-bf-session-affinity"] = "off"
                if pin:
                    headers["x-bf-api-key-id"] = "failure-key"
                capacity = 1 if pin else size
                fixture.requests.clear()
                fixture.outcomes.clear()
                if mixed:
                    fixture.outcomes.extend(["reject"] * (capacity - 1) + [outcome])
                elif outcome == "invalid":
                    fixture.outcomes.append(outcome)
                else:
                    fixture.outcomes.extend(["reject"] * (capacity if outcome == "all" else 1))
                response_headers = {}
                reply = request(port, "/v1/responses", payload, headers, response_headers=response_headers)
                if outcome == "unknown" and (reply[0] != 424 or response_headers.get("x-should-retry") != "false"):
                    raise AssertionError((context, "queued job could be repeated", reply[0], response_headers.get("x-should-retry")))
                received = list(fixture.requests)
                count = {"invalid": 1, "once": min(capacity, 2), "all": capacity}.get(outcome, capacity)
                tried = [r["key"] for r in received[:count]]
                if len(set(tried)) != count or pin and tried != ["failure"]:
                    raise AssertionError((context, "wrong rotation", tried))
                if any(r["body"]["input"] != payload["input"] for r in received[:count]):
                    raise AssertionError((context, "lost original before trying the pool"))
                success = outcome == "once" and count == 2
                refused = outcome in ("all", 401, 429, 503) or outcome == "once" and count == 1
                if refused and mode != "active" and state in ("reasoning", "mixed"):
                    # Native recovery can detach reasoning and the provider's
                    # item IDs. It must keep the actual tool call and receipt.
                    def work(messages):
                        return [{k: v for k, v in msg.items() if k not in ("id", "status")} if msg["type"] == "function_call"
                                else msg for msg in messages]

                    expected = [i for i in payload["input"] if i.get("type") != "reasoning"]
                    if len(received) != count + 1 or received[-1]["key"] not in tried[:count - int(mixed)] or work(received[-1]["body"]["input"]) != work(expected):
                        raise AssertionError((context, "invalid recovery", tried, len(received)))
                    count += 1
                    success = True
                if len(received) != count or useful(reply, "continued safely", stream) != success:
                    raise AssertionError((context, "wrong outcome", tried, len(received), reply[0]))
                if not success and not mixed and (reply[0] != 400 or ("export" in reply[1]) != refused):
                    raise AssertionError((context, "no recovery guidance"))
    print("Ownership and recovery cases", total, flush=True)


def placed(call, eligible, model, field, value, counting):
    path, body = call
    if path.split("/")[1] not in eligible or not path.split(":")[0].endswith("/models/" + model):
        return False
    if counting:
        body = body.get("generateContentRequest", {})
    aliases = ("cachedContent", "cached_content") if "cache" in field else ("continuationToken", "continuation_token")
    return [body[k] for k in aliases if k in body] == [value]


def placements(binary):
    # A reference contributes to the prompt. Skipping incompatible prefixes
    # must leave the first capable route, its payload and its result unchanged.
    failures = 0
    count = 0
    calls = []

    def config(data):
        configure(data)
        providers = data["providers"]
        for provider in providers.values():
            for key in provider["keys"]:
                key["models"] = ["test-model", "next"]
        typed = providers["typed"] = copy.deepcopy(providers["gemini"])
        typed["custom_provider_config"] = {"base_provider_type": "gemini"}
        typed["keys"][0].update(id="typed", name="typed", value="sk-test-typed")
        network = typed["network_config"]
        network["base_url"] = network["base_url"].replace("/gemini", "/typed/gemini")
        if only_custom:
            data["providers"] = {name: providers[name] for name in ("openai", "typed")}

    def check(routes, eligible, field, session, stream, status=200, count_tokens=None):
        nonlocal count, failures, refusal
        count += 1
        refusal = status
        path, data = turn(ROUTES[-1], "openai", stream, 1, False, "decision")
        path = path.replace("openai/test-model", routes[0])
        value = "cachedContents/context-ref" if "cache" in field else "token-context-ref"
        data[field] = value
        if count_tokens is not None:
            path = path.replace("generateContent", "countTokens")
            if count_tokens:
                data = {"generateContentRequest": data}
        if len(routes) > 1:
            data["fallbacks"] = routes[1:]
        calls.clear()
        code, reply = request(port, path, data, {"x-bf-session-id": f"case-{count}"} if session else {})
        if not eligible:
            ok = code == 400 and not calls
        else:
            model = "next" if routes[0].startswith("via-") else next(
                r.split("/")[-1] for r in routes if "/" not in r or r.split("/")[0] in eligible)
            def correct(call):
                return placed(call, eligible, model, field, value, count_tokens is not None)

            ok = code == status and len(calls) == 1 and correct(calls[0])
            if ok:
                path, body = calls[0]
                misplaced = {"metadata": body}
                if correct((path, misplaced)) or correct((path.replace("/models/" + model, "/models/wrong"), body)):
                    raise AssertionError("misplaced history or model went undetected")
            if status != 200:
                ok = ok and "provider-refusal" in reply
            elif count_tokens is not None:
                ok = ok and json.loads(reply).get("totalTokens") == 1147
            else:
                ok = ok and completed(ROUTES[-1], stream, (code, reply))
        if not ok:
            failures += 1
            if failures <= 3:
                print("Placement", count, routes, field, session, stream, count_tokens, status, code,
                      [path for path, _ in calls], reply[:200], flush=True)

    flags = (False, True)
    fields = ("cachedContent", "continuationToken", "cached_content", "continuation_token")
    refusal = 200
    for only_custom in flags:
        with gateway(binary, config, lambda base: handler(base, calls, lambda: refusal)) as port:
            capable = ["typed"] if only_custom else ["typed", "gemini"]
            for i, provider in enumerate(capable):
                admin(port, "routing/rules", {
                    "name": "Route " + provider, "cel_expression": f'model == "via-{provider}"',
                    "targets": [{"provider": "openai", "model": "test-model", "weight": 1}],
                    "fallbacks": [{"provider": provider, "model": "next"}],
                    "scope": "global", "priority": i + 1, "enabled": True,
                }, "POST")
            cfg = admin(port, "adaptive-routing/config")
            for adaptive in flags:
                cfg.update(direction_selection_enabled=adaptive, route_selection_enabled=adaptive)
                admin(port, "adaptive-routing/config", cfg, "PUT")
                for args in itertools.product(fields, flags, flags):
                    check(["test-model"], capable, *args)
                    check(["openai/test-model"], [], *args)
                    check(["openai/test-model", "typed/next"], ["typed"], *args)
                    for name in capable:
                        check([name + "/test-model"], [name], *args)
                        check(["via-" + name], [name], *args)
                if only_custom:
                    continue
                for field, sess, stream, status, extra in itertools.product(fields[:2], flags, flags, (200, 400, 429, 503), flags):
                    for prefix in ([], ["openai/test-model"], ["openai/test-model", "anthropic/test-model"]):
                        routes = prefix + ["gemini/test-model"] + (["typed/next"] if extra else [])
                        check(routes, ["gemini"], field, sess, stream, status)

            if only_custom:
                for prune in flags:
                    cfg.update(prune_failed_fallbacks=prune)
                    admin(port, "adaptive-routing/config", cfg, "PUT")
                    for args in itertools.product(fields[:2], flags, flags):
                        check(["typed/test-model"], ["typed"], *args, status=401)
                        check(["test-model"], ["typed"], *args)
            else:
                for field, sess, wrapped in itertools.product(fields[:2], flags, flags):
                    for name in ("openai", "anthropic", *capable):
                        check([name + "/test-model"], [name] if name in capable else [], field, sess, False, count_tokens=wrapped)
                    check(["test-model"], capable, field, sess, False, count_tokens=wrapped)
                    check(["openai/test-model", "typed/next"], ["typed"], field, sess, False, count_tokens=wrapped)
    print(json.dumps({"placement_cases": count, "errors": failures}), flush=True)
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument("--examples", type=int, default=180)
    args = parser.parse_args()
    if args.examples < 0:
        parser.error("examples must be non-negative")
    rng = random.Random(args.seed)
    cases = list(itertools.product(ROUTES, PROVIDERS, [False, True], [0, 1, 3], [False, True]))
    for _ in range(args.examples):
        cases.append((rng.choice(ROUTES), rng.choice(PROVIDERS), rng.choice([False, True]), rng.randint(1, 6), rng.choice([False, True])))
    errors = collections.Counter()
    mutations = 0
    calls = []

    with gateway(args.binary, configure, lambda base: handler(base, calls)) as port:
        problem = compatibility(port, calls)
        if problem:
            errors[problem] += 1
        for i, params in enumerate(cases):
            token = f"decision-{i}:" + "".join(rng.choices('αβёж😺\\\n"<> Δ/≈', k=rng.randint(1, 24)))
            case = (*params, token)
            path, data = turn(*case)
            calls.clear()
            reply = request(port, path, data, {"anthropic-version": "2023-06-01", "x-bf-session-id": "shared"})
            problem = verify(case, calls, reply)
            if problem:
                if not errors[problem]:
                    print("First", problem, i, params, str(calls)[:760], reply[1][:305], flush=True)
                errors[problem] += 1
            elif case[3:5] == (3, True):
                mutations += challenge(case, calls, reply)
        print(json.dumps({"seed": args.seed, "cases": len(cases), "mutations": mutations, "errors": errors}), flush=True)
    ownership(args.binary)
    prefix_replay(args.binary)
    return int(bool(placements(args.binary) or errors))


if __name__ == "__main__":
    raise SystemExit(main())
