import http from "node:http";

const port = Number(process.env.PROVIDER_ERROR_FIXTURE_PORT || "8791");

// Per-model behaviour for POST /v1/chat/completions. The model name in the request
// body selects the response, so one fixture serves every case. A model may carry a
// "~tag" suffix ("upstream-500~ps02-a-run-1"): the part before "~" selects the
// behaviour and hits are counted under the full name, so a case that sends its own
// tag (through a key alias) counts its own attempts without resetting anyone else's.
const errorBody = (message, type, code) => JSON.stringify({ error: { message, type, code } });

// How long upstream-slow waits before it answers, long enough that a 500ms first-token
// deadline always fires first and short enough to stay inside any request timeout.
const SLOW_MS = 2000;

const behaviours = {
	"upstream-500": () => ({ status: 500, headers: {}, body: errorBody("internal server error", "server_error", "internal_error") }),
	"upstream-503": () => ({ status: 503, headers: {}, body: errorBody("service unavailable", "server_error", "service_unavailable") }),
	"upstream-429": () => ({ status: 429, headers: { "Retry-After": "7" }, body: errorBody("rate limit exceeded", "rate_limit_error", "rate_limit_exceeded") }),
	"upstream-429-ms": () => ({ status: 429, headers: { "retry-after-ms": "2500" }, body: errorBody("rate limit exceeded", "rate_limit_error", "rate_limit_exceeded") }),
	"upstream-ok": () => ({
		status: 200,
		headers: {},
		body: JSON.stringify({
			id: "chatcmpl-upstream-ok",
			object: "chat.completion",
			created: 1,
			model: "upstream-ok",
			choices: [{ index: 0, message: { role: "assistant", content: "hello" }, finish_reason: "stop" }],
			usage: { prompt_tokens: 10, completion_tokens: 1, total_tokens: 11 },
		}),
	}),
};
// upstream-slow answers as upstream-ok does, after SLOW_MS.
behaviours["upstream-slow"] = () => ({ ...behaviours["upstream-ok"](), delayMs: SLOW_MS });
// upstream-cut starts answering as upstream-ok does and drops the connection partway: a stream gets its first
// content chunk and then a closed socket, a non-streamed request a closed socket.
behaviours["upstream-cut"] = () => ({ ...behaviours["upstream-ok"](), cut: true });

// A streamed chat request (stream: true) that a behaviour answers with a completion gets the same
// answer as server-sent chunks: the role, the content, the finish reason, the usage when
// stream_options.include_usage asks for it, then [DONE].
const streamChunks = (completion, includeUsage) => {
	const base = { id: completion.id, object: "chat.completion.chunk", created: completion.created, model: completion.model };
	const choice = completion.choices[0];
	const chunks = [
		{ ...base, choices: [{ index: 0, delta: { role: "assistant", content: "" }, finish_reason: null }] },
		{ ...base, choices: [{ index: 0, delta: { content: choice.message.content }, finish_reason: null }] },
		{ ...base, choices: [{ index: 0, delta: {}, finish_reason: choice.finish_reason }] },
	];
	if (includeUsage) chunks.push({ ...base, choices: [], usage: completion.usage });
	return chunks.map((c) => `data: ${JSON.stringify(c)}\n\n`).join("") + "data: [DONE]\n\n";
};

// Hit counts per model let a case prove a failover really tried the primary once and the
// fallback once. The count endpoints answer with {data: [...]} so the harness's generic
// response-shape check accepts them.
// Azure serves chat under /openai/v1 and decorates the response with content-filter
// annotations: a prompt_filter_results array and a per-choice content_filter_results object.
const filterOk = { hate: { filtered: false, severity: "safe" }, violence: { filtered: false, severity: "safe" } };
const azureFiltered = () => ({
	status: 200,
	headers: {},
	body: JSON.stringify({
		id: "chatcmpl-azure-filtered",
		object: "chat.completion",
		created: 1,
		model: "azure-filtered",
		prompt_filter_results: [{ prompt_index: 0, content_filter_results: filterOk }],
		choices: [{ index: 0, finish_reason: "stop", message: { role: "assistant", content: "hello" }, content_filter_results: filterOk }],
		usage: { prompt_tokens: 10, completion_tokens: 1, total_tokens: 11 },
	}),
});

// OpenAI pairs a reasoning item's id with its encrypted_content and rejects a replay whose id does not
// match the token. The fixture issues one reasoning item and enforces that pairing on replay, which is
// how a gateway that mints a fresh id on replay shows up as a 400.
const REASONING_ID = "rs_fixture_original";
const REASONING_TOKEN = "enc-token-fixture";
const responsesFor = (body, count) => {
	const input = Array.isArray(body.input) ? body.input : [];
	for (const item of input) {
		if (item && item.type === "reasoning" && item.encrypted_content === REASONING_TOKEN) {
			if (item.id !== REASONING_ID) {
				count("replay-id-mismatch");
				return { status: 400, headers: {}, body: errorBody(`Item '${item.id}' of type 'reasoning' was provided without its required encrypted_content pairing`, "invalid_request_error", "invalid_encrypted_content") };
			}
			count("replay-id-ok");
		}
	}
	return {
		status: 200,
		headers: {},
		body: JSON.stringify({
			id: "resp_fixture_1",
			object: "response",
			created_at: 1,
			status: "completed",
			model: "gpt-5-pro",
			output: [
				{ id: REASONING_ID, type: "reasoning", summary: [{ type: "summary_text", text: "thought it through" }], encrypted_content: REASONING_TOKEN },
				{ id: "msg_fixture_1", type: "message", role: "assistant", status: "completed", content: [{ type: "output_text", text: "hello", annotations: [] }] },
			],
			usage: { input_tokens: 10, output_tokens: 5, total_tokens: 15 },
		}),
	};
};

// Count the resolved model and actual credential independently: preserving a model alias does
// not prove that the gateway kept the key. Only fixed synthetic labels are exposed, never
// arbitrary credential values supplied by a caller.
const hits = Object.create(null);
const credentialHits = Object.create(null);
const credentialLabels = new Map([
	["test-key", "default"],
	["placement-key-a", "a"],
	["placement-key-b", "b"],
	["placement-key-c", "c"],
	["placement-key-f", "fallback"],
	["placement-key-a-invalid", "invalid-a"],
]);
const acceptedCredentials = new Set(["none", "default", "a", "b", "c", "fallback"]);
const credentialLabel = (req, url) => {
	const auth = req.headers.authorization;
	const value = auth !== undefined
		? auth.startsWith("Bearer ") ? auth.slice(7) : ""
		: req.headers["x-goog-api-key"] ?? url.searchParams.get("key");
	return value == null ? "none" : credentialLabels.get(value) ?? "unknown";
};
const countAttempt = (model, label) => {
	hits[model] = (hits[model] || 0) + 1;
	const counts = credentialHits[model] ??= Object.create(null);
	counts[label] = (counts[label] || 0) + 1;
};

const server = http.createServer((req, res) => {
	const url = new URL(req.url, "http://localhost");
	const path = url.pathname;
	const send = (status, headers, body) => {
		res.writeHead(status, { "Content-Type": "application/json", ...headers });
		res.end(body);
	};
	// A fresh gateway downloads a pricing datasheet and a model-parameters datasheet on first start, and the model
	// catalog decides which request types a model supports (gpt-5-pro is Responses-only, so a chat request to it is
	// converted). Serving both from here keeps the run offline and the result independent of a remote file.
	if (req.method === "GET" && path === "/pricing.json") {
		return send(200, {}, JSON.stringify({}));
	}
	if (req.method === "GET" && path === "/model-parameters.json") {
		// supported_endpoints/mode feed the catalog's per-model request types: gpt-5-pro answers on /v1/responses only.
		return send(200, {}, JSON.stringify({ "gpt-5-pro": { provider: "openai", mode: "responses", supported_endpoints: ["/v1/responses"] } }));
	}
	if (req.method === "POST" && path === "/__reset") {
		for (const k of Object.keys(hits)) delete hits[k];
		for (const k of Object.keys(credentialHits)) delete credentialHits[k];
		return send(200, {}, JSON.stringify({ data: [{ reset: true }] }));
	}
	if (req.method === "GET" && path === "/__hits") {
		return send(200, {}, JSON.stringify({ data: [{ hits: { ...hits }, credential_hits: credentialHits }] }));
	}
	// Audio with no speech makes OpenAI answer a text, srt or vtt transcription with 200 and an empty or
	// newline-only body. upstream-transcribe-empty answers "" and upstream-transcribe-newline answers "\n"; a
	// JSON format gets the same empty body, which the gateway must still reject as there is nothing to decode.
	if (req.method === "POST" && path === "/v1/audio/transcriptions") {
		const chunks = [];
		req.on("data", (c) => chunks.push(c));
		req.on("end", () => {
			const form = Buffer.concat(chunks).toString("latin1");
			const field = (name) => {
				const m = form.match(new RegExp(`name="${name}"\\r\\n\\r\\n([^\\r]*)\\r\\n`));
				return m ? m[1] : "";
			};
			const model = field("model");
			countAttempt(model, credentialLabel(req, url));
			if (req.headers.authorization !== "Bearer test-key") {
				return send(401, {}, errorBody("Incorrect API key provided", "invalid_request_error", "invalid_api_key"));
			}
			const transcripts = { "upstream-transcribe-empty": "", "upstream-transcribe-newline": "\n" };
			if (!Object.hasOwn(transcripts, model)) {
				return send(404, {}, errorBody(`unknown fixture model ${model}`, "invalid_request_error", "model_not_found"));
			}
			const plain = ["text", "srt", "vtt"].includes(field("response_format"));
			res.writeHead(200, { "Content-Type": plain ? "text/plain; charset=utf-8" : "application/json" });
			res.end(transcripts[model]);
		});
		return;
	}
	const nativeGemini = path.match(/^\/v1beta\/models\/([^/]+):(generateContent|streamGenerateContent)$/);
	const nativeElevenlabsTimestamp = path === "/v1/text-to-speech/voice123/stream/with-timestamps";
	if (req.method !== "POST" || (!nativeGemini && !nativeElevenlabsTimestamp && path !== "/v1/chat/completions" && path !== "/openai/v1/chat/completions" && path !== "/v1/responses" && path !== "/v1/live/sessions")) {
		return send(404, {}, errorBody("not found", "invalid_request_error", "not_found"));
	}
	const chunks = [];
	req.on("data", (c) => chunks.push(c));
	req.on("end", () => {
		// Creating a session incurs the WebRTC minimum before the relay validates this answer.
		if (path === "/v1/live/sessions") {
			let body;
			try { body = JSON.parse(Buffer.concat(chunks).toString("utf8")); }
			catch { return send(400, {}, errorBody("invalid JSON", "invalid_request_error", "invalid_json")); }
			if (!body?.session?.model || typeof body.session.instructions !== "string" || body.transport?.type !== "webrtc") {
				return send(400, {}, errorBody("session and WebRTC transport are required", "invalid_request_error", "invalid_session"));
			}
			if (body.session.instructions.startsWith("filtered-live-create-")) {
				const permissions = body.session.client?.data_channel;
				const selectors = permissions?.allowed_server_events;
				const topLevel = ["session.started", "session.updated", "session.closed", "session.usage.updated", "session.delegation.created", "session.input_transcript.delta", "session.output_transcript.delta", "error"];
				const responses = ["response.output_item.done", "response.completed", "response.incomplete", "response.failed"];
				const has = (type, nested) => Array.isArray(selectors) && selectors.some((event) => event?.type === type && event.response_event === nested);
				if (!topLevel.every((type) => has(type, undefined)) || !responses.every((type) => has("response.event", type))) {
					return send(400, {}, errorBody("gateway accounting events missing from upstream permissions", "invalid_request_error", "missing_gateway_events"));
				}
				if (JSON.stringify(permissions.allowed_client_events) !== '["session.close"]') {
					return send(400, {}, errorBody("frontend command permissions changed", "invalid_request_error", "changed_client_permissions"));
				}
			}
			if (body.session?.instructions === "refuse-live-create") {
				return send(403, {}, errorBody("fixture refused live session creation", "permission_error", "session_refused"));
			}
			// A created session without an answer has still incurred the minimum.
			if (body.session?.instructions === "answerless-live-create") {
				return send(201, {}, JSON.stringify({ session: { id: "live_" + body.session.instructions, model: body.session.model } }));
			}
			return send(201, {}, JSON.stringify({
				session: { id: "live_" + body.session.instructions, model: body.session.model },
				transport: { type: "webrtc", sdp: "invalid SDP answer" },
			}));
		}
		let parsed = {};
		try {
			parsed = JSON.parse(Buffer.concat(chunks).toString("utf8")) || {};
		} catch {}
		// A model that is not a string names no behaviour, so it is answered as an unknown model rather
		// than reaching the string handling below, which would throw and stop the fixture.
		const rawModel = nativeElevenlabsTimestamp ? parsed.model_id : parsed.model;
		const model = nativeGemini ? decodeURIComponent(nativeGemini[1]) : typeof rawModel === "string" ? rawModel : "";
		// ElevenLabs must carry its actual xi-api-key; another valid synthetic carrier cannot stand in for it.
		const credential = nativeElevenlabsTimestamp
			? credentialLabels.get(req.headers["xi-api-key"]) ?? "unknown" : credentialLabel(req, url);
		countAttempt(model, credential);
		if (nativeElevenlabsTimestamp ? !["a", "b"].includes(credential) : !acceptedCredentials.has(credential)) {
			const body = nativeGemini
				? JSON.stringify({ error: { code: 401, message: "Incorrect API key provided", status: "UNAUTHENTICATED" } })
				: errorBody("Incorrect API key provided", "invalid_request_error", "invalid_api_key");
			return send(401, {}, body);
		}
		if (nativeElevenlabsTimestamp) {
			if (!model.startsWith("eleven_v4_turbo~") || typeof parsed.text !== "string") {
				return send(400, {}, errorBody("timestamp fixture needs a model_id and text", "invalid_request_error", "invalid_request"));
			}
			return send(200, {}, '{"audio_base64":"YXVkaW8=","alignment":null,"normalized_alignment":null}\n');
		}
		if (nativeGemini) {
			// Only fixed synthetic evidence leaves the native IMAGE fixture, never request bodies.
			// The native gateway must retain the signed image and requested modalities even when
			// its normalized image request cannot represent the replay signature.
			const signedImage = parsed.contents?.some((content) => content.role === "model" &&
				content.parts?.some((part) => part.thoughtSignature === "c2lnbmF0dXJl" &&
					part.inlineData?.mimeType === "image/png" && part.inlineData?.data === "aW1hZ2U="));
			const continuation = parsed.contents?.some((content) => content.role === "user" &&
				content.parts?.some((part) => part.text === "Continue"));
			const modalities = JSON.stringify(parsed.generationConfig?.responseModalities) === '["TEXT","IMAGE"]';
			if (signedImage && continuation && modalities) {
				const intact = model + ":native-image-state-intact";
				hits[intact] = (hits[intact] || 0) + 1;
			}
			const behaviour = model.split("~")[0];
			if (behaviour === "upstream-429-ms") {
				return send(429, { "retry-after-ms": "2500" }, JSON.stringify({
					error: { code: 429, message: "rate limit exceeded", status: "RESOURCE_EXHAUSTED" },
				}));
			}
			if (behaviour !== "upstream-ok") {
				return send(404, {}, JSON.stringify({ error: { code: 404, message: "unknown fixture model", status: "NOT_FOUND" } }));
			}
			const body = JSON.stringify({
				candidates: [{ content: { role: "model", parts: [{ inlineData: { mimeType: "image/png", data: "aW1hZ2U=" } }] }, finishReason: "STOP" }],
				usageMetadata: { promptTokenCount: 1, candidatesTokenCount: 1, totalTokenCount: 2 },
			});
			if (nativeGemini[2] === "streamGenerateContent") {
				res.writeHead(200, { "Content-Type": "text/event-stream" });
				return res.end("data: " + body + "\n\n");
			}
			return send(200, {}, body);
		}
		if (model === "upstream-fixed-length-short" || model === "upstream-fixed-length-ok") {
			// finish_reason makes this semantically complete even without [DONE].
			// Only the transport's Content-Length check can reject the short body.
			const payload = [
				{ id: "chatcmpl-fixed-length", object: "chat.completion.chunk", model, choices: [{ index: 0, delta: { role: "assistant", content: "hello" } }] },
				{ id: "chatcmpl-fixed-length", object: "chat.completion.chunk", model, choices: [{ index: 0, delta: {}, finish_reason: "stop" }], usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2 } },
			].map((chunk) => `data: ${JSON.stringify(chunk)}\n\n`).join("");
			const truncated = model === "upstream-fixed-length-short";
			const socket = res.socket;
			res.writeHead(200, {
				"Content-Type": "text/event-stream",
				"Content-Length": Buffer.byteLength(payload) + (truncated ? 100 : 0),
			});
			return res.end(payload, () => {
				if (truncated) socket.end(); // Graceful EOF without a Connection: close header.
			});
		}
		if (model === "upstream-extra-content") {
			const chunk = (choice) => ({ id: "chatcmpl-extra-content", object: "chat.completion.chunk", created: 1, model, choices: [{ index: 0, ...choice }] });
			const payload = [
				chunk({ delta: { role: "assistant", content: "hello" } }),
				chunk({ delta: { extra_content: { spans: [[0, 5, [1, 2, 3, 4]]] } } }),
				chunk({ delta: {}, finish_reason: "stop" }),
				chunk({ delta: { extra_content: { spans: [[0, 5]] } } }),
			].map((c) => `data: ${JSON.stringify(c)}\n\n`).join("") + "data: [DONE]\n\n";
			res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
			return res.end(payload);
		}
		// The model's behaviour picks the response, so only an own entry may be looked up: "constructor" or
		// "toString" must be an unknown model, not an inherited function.
		const name = model.split("~")[0];
		if (path === "/v1/responses") {

			// This continuation fixture must fail if the gateway strips the stored response ID.
			const hasInput = (text) => parsed.input === text || Array.isArray(parsed.input) && parsed.input.some((item) =>
				item?.role === "user" && (item.content === text ||
					Array.isArray(item.content) && item.content.some((part) => part?.type === "input_text" && part.text === text)));
			// A portable control always finishes on C, even if adaptive routing first rechecks A/B.
			// Stateful input still succeeds on every real alternative, exposing accidental dispatch.
			if (name === "upstream-model-only" && hasInput("Portable control") && credential !== "c") {
				const refused = behaviours["upstream-503"]();
				return send(refused.status, refused.headers, refused.body);
			}
			if (name === "upstream-model-only" && hasInput("Continue")) {
				if (parsed.previous_response_id !== "resp_fixture_1") {
					return send(400, {}, errorBody("previous_response_id was not preserved", "invalid_request_error", "missing_previous_response"));
				}
				const intact = model + ":previous-response-intact";
				hits[intact] = (hits[intact] || 0) + 1;
			}
			// Raw passthrough preserves its request body; credential identity, not an alias, picks the synthetic origin.
			if (name === "upstream-origin-unary" && credential === "a") {
				const refused = behaviours["upstream-429-ms"]();
				return send(refused.status, refused.headers, refused.body);
			}
			// A recognized native stream can fail after its preamble without producing state.
			if (name === "upstream-origin-stream" && credential === "a" && parsed.stream === true) {
				res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
				return res.end("event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"fixture-preamble\",\"status\":\"in_progress\"}}\n\nevent: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"fixture-preamble\",\"status\":\"failed\",\"error\":{\"type\":\"server_error\",\"message\":\"synthetic failure before output\"}}}\n\n");
			}
			// A Responses request whose model names an error behaviour gets that error; any other model gets the
			// fixed reasoning response below.
			const failing = Object.hasOwn(behaviours, name) ? behaviours[name]() : undefined;
			if (failing && failing.status !== 200) {
				return send(failing.status, failing.headers, failing.body);
			}
			let body = {};
			try {
				body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
			} catch {}
			const r = responsesFor(body, (k) => { hits[k] = (hits[k] || 0) + 1; });
			const answer = () => {
				if (name === "upstream-model-only" && parsed.stream === true && r.status === 200) {
					const response = JSON.parse(r.body);
					const events = [{ type: "response.created", response: { ...response, status: "in_progress", output: [] } }];
					for (const [output_index, item] of response.output.entries()) {
						events.push({ type: "response.output_item.added", output_index, item: { ...item, ...(item.type === "message" ? { content: [] } : {}), status: "in_progress" } });
						if (item.type === "message") {
							const part = item.content[0];
							const position = { item_id: item.id, output_index, content_index: 0 };
							events.push({ type: "response.content_part.added", ...position, part: { ...part, text: "" } });
							events.push({ type: "response.output_text.delta", ...position, delta: part.text });
							events.push({ type: "response.output_text.done", ...position, text: part.text });
							events.push({ type: "response.content_part.done", ...position, part });
						}
						events.push({ type: "response.output_item.done", output_index, item });
					}
					events.push({ type: "response.completed", response });
					res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
					return res.end(events.map((event, sequence_number) => "event: " + event.type + "\ndata: " + JSON.stringify({ ...event, sequence_number }) + "\n\n").join(""));
				}
				return send(r.status, r.headers, r.body);
			};
			return answer();
		}
		const behaviour = name === "azure-filtered" ? azureFiltered : Object.hasOwn(behaviours, name) ? behaviours[name] : undefined;
		if (!behaviour) {
			return send(404, {}, errorBody(`unknown fixture model ${model}`, "invalid_request_error", "model_not_found"));
		}
		const r = behaviour();
		const answer = () => {
			if (r.cut) {
				if (parsed.stream !== true) {
					return req.socket.destroy();
				}
				const first = streamChunks(JSON.parse(r.body), false).split("\n\n").slice(0, 2).join("\n\n") + "\n\n";
				res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
				res.write(first);
				return setTimeout(() => req.socket.destroy(), 100);
			}
			if (parsed.stream === true && r.status === 200 && path !== "/v1/responses") {
				const completion = JSON.parse(r.body);
				res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache", ...r.headers });
				return res.end(streamChunks(completion, !!(parsed.stream_options && parsed.stream_options.include_usage)));
			}
			send(r.status, r.headers, r.body);
		};
		if (r.delayMs) {
			return setTimeout(answer, r.delayMs);
		}
		answer();
	});
});

server.listen(port, "127.0.0.1", () => {
	console.log(`provider-error-fixture listening on http://127.0.0.1:${port}`);
});
