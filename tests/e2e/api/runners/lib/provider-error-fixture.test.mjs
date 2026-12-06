// Tests provider-error-fixture.mjs through a running instance. Run directly:
// `node provider-error-fixture.test.mjs`.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { runInNewContext } from "node:vm";

const FIXTURE = join(dirname(fileURLToPath(import.meta.url)), "..", "provider-error-fixture.mjs");

// Exercise the assertion that Newman actually runs; a second validator could share its blind spot.
const harness = JSON.parse(readFileSync(new URL("../../collections/provider-harness.json", import.meta.url), "utf8"));
function findModelOnlyCase(folder) {
  for (const item of folder.item || []) {
    if (item.name.startsWith("428.18 ")) return item;
    const found = findModelOnlyCase(item);
    if (found) return found;
  }
}
const modelOnlyScript = findModelOnlyCase(harness).event.find((event) => event.listen === "test").script.exec.join("\n");
const streamHelperStart = modelOnlyScript.indexOf("function completedStream(");
const streamHelperEnd = modelOnlyScript.indexOf("\nvar state =", streamHelperStart);
assert.ok(streamHelperStart >= 0 && streamHelperEnd > streamHelperStart, "find the actual collection stream validator");
const completedStream = runInNewContext("(" + modelOnlyScript.slice(streamHelperStart, streamHelperEnd) + ")", {
  status: (label, response, wanted) => assert.equal(response.code, wanted, label),
  equal: (label, actual, wanted) => assert.equal(actual, wanted, label),
  pm: {
    test: (_label, check) => check(),
    expect: (value) => ({ to: {
      eql: (wanted) => assert.deepEqual(value, wanted),
      include: (wanted) => assert.ok(value.includes(wanted)),
    } }),
  },
});
function assertCompleteStream(events) {
  completedStream("native Responses fixture", {
    code: 200,
    headers: new Headers({ "content-type": "text/event-stream" }),
    text: () => events.map((event, sequence_number) =>
      "event: " + event.type + "\ndata: " + JSON.stringify({ ...event, sequence_number }) + "\n\n").join(""),
  });
}

// startFixture boots the fixture on a random port and resolves once it listens. The returned post
// sends one chat completion and, when the fixture does not answer, fails with what it printed on its
// way out.
async function startFixture(t) {
  const port = 20000 + Math.floor(Math.random() * 20000);
  const child = spawn(process.execPath, [FIXTURE], {
    env: { ...process.env, PROVIDER_ERROR_FIXTURE_PORT: String(port) },
    stdio: ["ignore", "pipe", "pipe"],
  });
  t.after(() => child.kill());
  let output = "";
  child.stderr.on("data", (c) => (output += c));
  await new Promise((resolve, reject) => {
    child.stdout.on("data", (c) => {
      output += c;
      if (output.includes("listening")) resolve();
    });
    child.on("exit", (code) => reject(new Error(`the fixture exited (${code}) before it listened: ${output}`)));
  });
  const post = async (body, path = "/v1/chat/completions", headers = {}) => {
    try {
      return await fetch(`http://127.0.0.1:${port}${path}`, {
        method: "POST",
        headers: { "Content-Type": "application/json", ...headers },
        body: JSON.stringify(body),
      });
    } catch (err) {
      assert.fail(`the fixture stopped answering (${err.cause?.code || err.message}): ${output}`);
    }
  };
  return post;
}

// The request's model picks the fixture's behaviour. A model that is not a string names none, so it
// gets the unknown-model answer; it must not stop the one fixture every folder-185 request shares.
test("a model that is not a string is an unknown model and the fixture keeps serving", async (t) => {
  const post = await startFixture(t);
  for (const model of [1, true, { name: "upstream-ok" }, ["upstream-ok"]]) {
    const res = await post({ model, messages: [{ role: "user", content: "hi" }] });
    assert.equal(res.status, 404, `model ${JSON.stringify(model)}`);
    assert.equal((await res.json()).error.code, "model_not_found", `model ${JSON.stringify(model)}`);
  }
  const ok = await post({ model: "upstream-ok", messages: [{ role: "user", content: "hi" }] });
  assert.equal(ok.status, 200, "a valid request after the malformed ones");
});

test("filtered Live create checks accounting events and unchanged command permissions", async (t) => {
  const post = await startFixture(t);
  const top = ["session.started", "session.updated", "session.closed", "session.usage.updated", "session.delegation.created", "session.input_transcript.delta", "session.output_transcript.delta", "error"];
  const nested = ["response.output_item.done", "response.completed", "response.incomplete", "response.failed"];
  const required = [...top.map((type) => ({ type })), ...nested.map((type) => ({ type: "response.event", response_event: type }))];
  const create = (events, commands = ["session.close"]) => post({
    session: {
      model: "gpt-live-1",
      instructions: "filtered-live-create-test",
      client: { data_channel: { allowed_server_events: events, allowed_client_events: commands } },
    },
    transport: { type: "webrtc", sdp: "offer" },
  }, "/v1/live/sessions");
  for (const events of [[], required.filter((event) => event.response_event !== "response.completed")]) {
    const response = await create(events);
    assert.equal(response.status, 400);
    assert.equal((await response.json()).error.code, "missing_gateway_events");
  }
  const changed = await create(required, "all");
  assert.equal(changed.status, 400);
  assert.equal((await changed.json()).error.code, "changed_client_permissions");
  const complete = await create(required);
  assert.equal(complete.status, 201);
  assert.equal((await complete.json()).transport.sdp, "invalid SDP answer");
});

test("native Gemini IMAGE fixture distinguishes intact synthetic replay from a lost signature", async (t) => {
  const post = await startFixture(t);
  const model = "upstream-429-ms~native-image-state";
  const body = {
    contents: [
      { role: "model", parts: [{ inlineData: { mimeType: "image/png", data: "aW1hZ2U=" }, thoughtSignature: "c2lnbmF0dXJl" }] },
      { role: "user", parts: [{ text: "Continue" }] },
    ],
    generationConfig: { responseModalities: ["TEXT", "IMAGE"] },
  };
  const path = "/v1beta/models/" + model + ":generateContent";
  const intact = await post(body, path);
  assert.equal(intact.status, 429);
  assert.equal((await intact.json()).error.status, "RESOURCE_EXHAUSTED");
  const lost = structuredClone(body);
  delete lost.contents[0].parts[0].thoughtSignature;
  assert.equal((await post(lost, path)).status, 429);
  const countsURL = intact.url.replace(/\/v1beta\/models\/.*/, "/__hits");
  const counts = (await (await fetch(countsURL)).json()).data[0].hits;
  assert.equal(counts[model], 2);
  assert.equal(counts[model + ":native-image-state-intact"], 1);
});

test("native Gemini IMAGE healthy sibling has a real local success response", async (t) => {
  const post = await startFixture(t);
  const response = await post({
    contents: [{ role: "user", parts: [{ text: "Draw" }] }],
    generationConfig: { responseModalities: ["TEXT", "IMAGE"] },
  }, "/v1beta/models/upstream-ok~native-image-healthy:generateContent");
  assert.equal(response.status, 200);
  assert.equal((await response.json()).candidates[0].content.parts[0].inlineData.data, "aW1hZ2U=");
});

test("placement counters distinguish credentials independently of the resolved model", async (t) => {
  const post = await startFixture(t);
  const model = "upstream-ok~credential-pair";
  const request = { model, messages: [{ role: "user", content: "hi" }] };
  const a = await post(request, "/v1/chat/completions", { Authorization: "Bearer placement-key-a" });
  assert.equal(a.status, 200);
  const b = await post(request, "/v1/chat/completions", { Authorization: "Bearer placement-key-b" });
  assert.equal(b.status, 200);
  const c = await post(request, "/v1/chat/completions", { Authorization: "Bearer placement-key-c" });
  assert.equal(c.status, 200, "a competing provider uses a third distinct credential");
  const refused = await post(request, "/v1/chat/completions", { Authorization: "Bearer placement-key-a-invalid" });
  assert.equal(refused.status, 401);
  const countsURL = a.url.replace(/\/v1\/chat\/completions$/, "/__hits");
  const snapshot = (await (await fetch(countsURL)).json()).data[0];
  assert.equal(snapshot.hits[model], 4);
  assert.ok(snapshot.credential_hits, "fixture exposes per-credential attempt counters");
  assert.deepEqual(snapshot.credential_hits[model], { a: 1, b: 1, c: 1, "invalid-a": 1 });
  assert.equal(JSON.stringify(snapshot).includes("placement-key"), false, "counters expose fixed labels, not credential values");
  await fetch(countsURL.replace("/__hits", "/__reset"), { method: "POST" });
  const reset = (await (await fetch(countsURL)).json()).data[0];
  assert.deepEqual(reset.hits, {});
  assert.deepEqual(reset.credential_hits, {});
});

test("native Gemini placement counters read both supported API key carriers", async (t) => {
  const post = await startFixture(t);
  const model = "upstream-ok~native-credential-pair";
  const body = { contents: [{ role: "user", parts: [{ text: "Draw" }] }] };
  const path = "/v1beta/models/" + model + ":generateContent";
  const a = await post(body, path, { "x-goog-api-key": "placement-key-a" });
  assert.equal(a.status, 200);
  const b = await post(body, path + "?key=placement-key-b");
  assert.equal(b.status, 200);
  const countsURL = a.url.replace(/\/v1beta\/models\/.*/, "/__hits");
  const snapshot = (await (await fetch(countsURL)).json()).data[0];
  assert.equal(snapshot.hits[model], 2);
  assert.ok(snapshot.credential_hits, "fixture exposes per-credential attempt counters");
  assert.deepEqual(snapshot.credential_hits[model], { a: 1, b: 1 });
});

test("raw Responses failures preserve wire bytes and distinguish real credentials", async (t) => {
  const post = await startFixture(t);
  const aModel = "upstream-origin-stream~raw-origin";
  const failed = await post({ model: aModel, input: "Hello", stream: true }, "/v1/responses",
    { Authorization: "Bearer placement-key-a" });
  assert.equal(failed.status, 200);
  assert.equal(failed.headers.get("content-type"), "text/event-stream");
  assert.equal(await failed.text(), "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"fixture-preamble\",\"status\":\"in_progress\"}}\n\nevent: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"fixture-preamble\",\"status\":\"failed\",\"error\":{\"type\":\"server_error\",\"message\":\"synthetic failure before output\"}}}\n\n");
  const bModel = aModel;
  const healthy = await post({ model: bModel, input: "Continue", previous_response_id: "synthetic-unknown-response" },
    "/v1/responses", { Authorization: "Bearer placement-key-b" });
  assert.equal(healthy.status, 200);
  assert.equal((await healthy.json()).status, "completed");
  const countsURL = failed.url.replace(/\/v1\/responses$/, "/__hits");
  const snapshot = (await (await fetch(countsURL)).json()).data[0];
  assert.equal(snapshot.hits[aModel], 2);
  assert.deepEqual(snapshot.credential_hits[aModel], { a: 1, b: 1 });
  const unary = { model: "upstream-origin-unary~raw-origin", input: "Hello" };
  const refused = await post(unary, "/v1/responses", { Authorization: "Bearer placement-key-a" });
  assert.equal(refused.status, 429);
  assert.equal(refused.headers.get("retry-after-ms"), "2500");
  assert.equal((await refused.json()).error.code, "rate_limit_exceeded");
  assert.equal((await post(unary, "/v1/responses", { Authorization: "Bearer placement-key-b" })).status, 200);
});

test("ElevenLabs timestamp streams require xi-api-key and preserve EOF bytes", async (t) => {
  const post = await startFixture(t);
  const model = "eleven_v4_turbo~timestamp-origin";
  const request = { model_id: model, text: "hi" };
  const path = "/v1/text-to-speech/voice123/stream/with-timestamps";
  const wire = '{"audio_base64":"YXVkaW8=","alignment":null,"normalized_alignment":null}\n';
  const a = await post(request, path, { "xi-api-key": "placement-key-a" });
  assert.equal(a.status, 200);
  assert.equal(a.headers.get("content-type").split(";")[0], "application/json");
  assert.equal(await a.text(), wire);
  const b = await post(request, path, { "xi-api-key": "placement-key-b" });
  assert.equal(b.status, 200, "B is a real successful upstream if the gateway loses the binding");
  assert.equal(await b.text(), wire);
  const invalid = await post(request, path, { "xi-api-key": "placement-key-a-invalid" });
  assert.equal(invalid.status, 401);
  const wrongCarrier = await post(request, path, { Authorization: "Bearer placement-key-a" });
  assert.equal(wrongCarrier.status, 401, "a Bearer token cannot stand in for the actual xi-api-key");
  const snapshot = (await (await fetch(new URL("/__hits", a.url))).json()).data[0];
  assert.equal(snapshot.hits[model], 4);
  assert.deepEqual(snapshot.credential_hits[model], { a: 1, b: 1, "invalid-a": 1, unknown: 1 });
  assert.equal(JSON.stringify(snapshot).includes("placement-key"), false);
});

test("model-only continuation fixture preserves previous_response_id and complete Responses SSE", async (t) => {
  const post = await startFixture(t);
  const model = "upstream-model-only~wire-contract";
  const headers = { Authorization: "Bearer placement-key-a" };
  const first = await post({ model, input: "Hello" }, "/v1/responses", headers);
  assert.equal(first.status, 200);
  const response = await first.json();
  assert.equal(response.status, "completed");
  const continuation = { model, input: "Continue", previous_response_id: response.id };
  const unary = await post(continuation, "/v1/responses", headers);
  assert.equal(unary.status, 200);
  assert.equal((await unary.json()).status, "completed");
  const stream = await post({ ...continuation, stream: true }, "/v1/responses", headers);
  assert.equal(stream.status, 200);
  assert.equal(stream.headers.get("content-type").split(";")[0], "text/event-stream");
  const events = (await stream.text()).trim().split(/\n\n/).map((frame) => JSON.parse(frame.split("\n").find((line) => line.startsWith("data: ")).slice(6)));
  assert.equal(events[0].type, "response.created");
  assert.ok(events.some((event) => event.type === "response.output_text.delta" && event.delta === "hello"));
  assert.equal(events.at(-1).type, "response.completed");
  assert.equal(events.at(-1).response.status, "completed");
  assertCompleteStream(events);
  const input = [{ type: "message", role: "user", content: [{ type: "input_text", text: "Continue" }] }];
  const normalized = await post({ ...continuation, input }, "/v1/responses", headers);
  assert.equal(normalized.status, 200);
  assert.equal((await normalized.json()).status, "completed");
  const lostNormalized = await post({ model, input }, "/v1/responses", headers);
  assert.equal(lostNormalized.status, 400, "normalized input still requires its previous response ID");
  const lost = await post({ model, input: "Continue" }, "/v1/responses", headers);
  assert.equal(lost.status, 400, "stripping stored state cannot turn a continuation into a successful portable request");
  const wrong = await post({ ...continuation, previous_response_id: "wrong" }, "/v1/responses", headers);
  assert.equal(wrong.status, 400);
  const sibling = await post(continuation, "/v1/responses", { Authorization: "Bearer placement-key-b" });
  assert.equal(sibling.status, 200, "B remains a real healthy control whose accidental use is counted");
  const counts = (await (await fetch(new URL("/__hits", first.url))).json()).data[0];
  assert.deepEqual(counts.credential_hits[model], { a: 7, b: 1 });
  assert.equal(counts.hits[model + ":previous-response-intact"], 4);
});


test("model-only harness rejects undeclared, mismatched and closed Responses parts", async (t) => {
  const post = await startFixture(t);
  const response = await post({
    model: "upstream-model-only~protocol-controls", input: "Continue",
    previous_response_id: "resp_fixture_1", stream: true,
  }, "/v1/responses", { Authorization: "Bearer placement-key-a" });
  assert.equal(response.status, 200);
  const events = (await response.text()).trim().split(/\n\n/).map((frame) =>
    JSON.parse(frame.split("\n").find((line) => line.startsWith("data: ")).slice(6)));
  const find = (list, type) => list.find((event) => event.type === type);
  const message = (event) => event.type.startsWith("response.output_item.") && event.item.type === "message";
  assertCompleteStream(events);

  await t.test("valid text can arrive in more than one delta", () => {
    const split = structuredClone(events);
    const at = split.findIndex((event) => event.type === "response.output_text.delta");
    split.splice(at, 1, { ...split[at], delta: "he" }, { ...split[at], delta: "llo" });
    assertCompleteStream(split);
  });

  const corruptions = [
    ["missing message announcement", (list) => list.splice(list.findIndex((event) => message(event) && event.type.endsWith(".added")), 1)],
    ["missing content-part announcement", (list) => list.splice(list.findIndex((event) => event.type === "response.content_part.added"), 1)],
    ["duplicate content-part announcement", (list) => {
      const at = list.findIndex((event) => event.type === "response.content_part.added");
      list.splice(at, 0, structuredClone(list[at]));
    }],
    ["item closes with a different ID", (list) => { list.find((event) => message(event) && event.type.endsWith(".done")).item.id = "unannounced"; }],
    ["item closes at a different index", (list) => { list.find((event) => message(event) && event.type.endsWith(".done")).output_index = 99; }],
    ["completed response changes the message ID", (list) => { find(list, "response.completed").response.output.find((item) => item.type === "message").id = "unannounced"; }],
    ["content-part close changes the reconstructed text", (list) => { find(list, "response.content_part.done").part.text = "different"; }],
  ];
  for (const type of ["response.content_part.added", "response.output_text.delta", "response.output_text.done", "response.content_part.done"]) {
    for (const [field, value] of [["item_id", "unannounced"], ["output_index", 99], ["content_index", 99]]) {
      // content_part.added legitimately introduces its index; a non-contiguous declaration is invalid.
      corruptions.push([type + " has the wrong " + field, (list) => { find(list, type)[field] = value; }]);
    }
  }
  for (const close of ["response.output_text.done", "response.content_part.done", "response.output_item.done"]) {
    const closesMessage = (event) => event.type === close && (close !== "response.output_item.done" || message(event));
    corruptions.push(["delta after " + close, (list) => {
      // Keep the entire valid prefix; an empty late delta only violates the close boundary.
      const delta = { ...find(list, "response.output_text.delta"), delta: "" };
      list.splice(list.findIndex(closesMessage) + 1, 0, delta);
    }, {
      "response.output_text.done": /no delta after output text close/,
      "response.content_part.done": /no event after content part close/,
      "response.output_item.done": /no event after output item close/,
    }[close]]);
    corruptions.push(["duplicate " + close, (list) => {
      const at = list.findIndex(closesMessage);
      list.splice(at, 0, structuredClone(list[at]));
    }]);
    corruptions.push(["missing " + close, (list) => list.splice(list.findIndex(closesMessage), 1)]);
  }
  corruptions.push(["new content part after item close", (list) => {
    const added = structuredClone(find(list, "response.content_part.added"));
    added.content_index = 1;
    const at = list.findIndex((event) => message(event) && event.type.endsWith(".done"));
    list.splice(at + 1, 0, added);
  }]);
  corruptions.push(["event after response completion", (list) => list.push({ type: "response.in_progress" })]);
  for (const [label, corrupt, expected] of corruptions) {
    await t.test(label, () => {
      const broken = structuredClone(events);
      corrupt(broken);
      assert.throws(() => assertCompleteStream(broken), expected || { name: "AssertionError" }, label);
    });
  }
});

test("model-only portable control succeeds only on C while A and B keep serving stateful input", async (t) => {
  const post = await startFixture(t);
  const model = "upstream-model-only~portable-control";
  const forms = ["Portable control", [{ type: "message", role: "user", content: [{ type: "input_text", text: "Portable control" }] }]];
  for (const credential of ["a", "b", "c"]) {
    const headers = { Authorization: "Bearer placement-key-" + credential };
    for (const input of forms) {
      const response = await post({ model, input }, "/v1/responses", headers);
      assert.equal(response.status, credential === "c" ? 200 : 503, "portable control on " + credential);
    }
    const response = await post({
      model, input: "Continue", previous_response_id: "resp_fixture_1",
    }, "/v1/responses", headers);
    assert.equal(response.status, 200, "a real stateful alternative still serves on " + credential);
  }
});
