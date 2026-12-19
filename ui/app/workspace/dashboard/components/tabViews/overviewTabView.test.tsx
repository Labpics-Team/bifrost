// @vitest-environment jsdom
import { TooltipProvider } from "@/components/ui/tooltip";
import { logsApi } from "@/lib/store/apis/logsApi";
import common from "@/locales/en/common.json";
import { configureStore } from "@reduxjs/toolkit";
import { act, createRef } from "react";
import { createRoot, type Root } from "react-dom/client";
import { Provider } from "react-redux";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { OverviewTabView, type OverviewTabViewHandle } from "./overviewTabView";

// These views run in jsdom; the animated custom element is checked in a browser.
vi.mock("@number-flow/react", () => ({ default: ({ value }: { value: number }) => String(value) }));
vi.mock("@/lib/store", () => import("@/lib/store/apis/logsApi"));
vi.mock("@/lib/utils/port", () => ({ getApiBaseUrl: () => "http://bifrost.fixture/api" }));

const volume = "/api/logs/histogram";
const cost = "/api/logs/histogram/cost";
const tokens = "/api/logs/histogram/tokens";
const model = "/api/logs/histogram/models";
const latency = "/api/logs/histogram/latency";
const throughput = "/api/logs/histogram/throughput";
const stats = "/api/logs/stats";
const requestPaths = [volume, cost, tokens, model, latency, throughput, stats];
const ts = "2026-01-15T11:30:00Z";
const body: Record<string, unknown> = {
	[volume]: { bucket_size_seconds: 60, buckets: [{ timestamp: ts, count: 41, success: 36, error: 3, cancelled: 2 }] },
	[cost]: { bucket_size_seconds: 60, models: ["fixture"], buckets: [{ timestamp: ts, total_cost: 1.53, by_model: { fixture: 1.53 } }] },
	[tokens]: {
		bucket_size_seconds: 60,
		buckets: [{ timestamp: ts, total_tokens: 300, prompt_tokens: 200, completion_tokens: 100, cached_read_tokens: 10 }],
	},
	[model]: { bucket_size_seconds: 60, models: [], buckets: [] },
	[latency]: { bucket_size_seconds: 60, buckets: [] },
	[throughput]: { bucket_size_seconds: 60, buckets: [] },
	[stats]: { total_requests: 41, cache_hit_rate_total_requests: 41 },
};

const makeStore = () =>
	configureStore({
		reducer: { [logsApi.reducerPath]: logsApi.reducer },
		middleware: (getDefault) => getDefault().concat(logsApi.middleware),
	});

let container: HTMLDivElement;
let root: Root;
let store: ReturnType<typeof makeStore>;
let ref: ReturnType<typeof createRef<OverviewTabViewHandle>>;
let calls: string[];
let inflight: Map<string, (response: Response) => void>;
const observed = new Map<Element, IntersectionObserverCallback>();

function resolve(path: string, value: unknown = body[path], status = 200) {
	const pending = inflight.get(path);
	if (!pending) throw new Error("No request to " + path);
	inflight.delete(path);
	pending(Response.json(value, { status }));
}

function expectAllRequested() {
	expect([...calls].sort()).toEqual([...requestPaths].sort());
}

function render() {
	const noop = () => {};
	root.render(
		<Provider store={store}>
			<TooltipProvider>
				<OverviewTabView
					ref={ref}
					active
					filters={{ period: "1h", providers: ["fixture"] }}
					startTime={Date.parse(ts)}
					endTime={Date.parse(ts) + 60_000}
					volumeChartType="bar"
					tokenChartType="bar"
					costChartType="bar"
					modelChartType="bar"
					latencyChartType="bar"
					overheadChartType="bar"
					throughputChartType="bar"
					costModel="all"
					usageModel="all"
					onVolumeChartToggle={noop}
					onTokenChartToggle={noop}
					onCostChartToggle={noop}
					onModelChartToggle={noop}
					onLatencyChartToggle={noop}
					onOverheadChartToggle={noop}
					onThroughputChartToggle={noop}
					onCostModelChange={noop}
					onUsageModelChange={noop}
				/>
			</TooltipProvider>
		</Provider>,
	);
}

async function start() {
	await act(async () => render());
	expect(calls).toEqual([volume, cost]);
	expect(ref.current?.getData().histogramData).toBeNull();
	expect(container.querySelector('[data-testid="chart-token-usage-chart-skeleton"]')).not.toBeNull();
}

async function finish(path: string, value: unknown = body[path], status = 200) {
	await act(async () => {
		resolve(path, value, status);
		await vi.waitFor(() => {
			const isWaiting = Object.values(store.getState()[logsApi.reducerPath].queries).some(
				(q) => q?.status === "pending" && q.endpointName === (path === volume ? "getLogsHistogram" : "getLogsCostHistogram"),
			);
			expect(isWaiting).toBe(false);
		});
	});
}

describe("Overview prioritizes its first two cards", () => {
	beforeEach(() => {
		vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
		vi.stubGlobal(
			"ResizeObserver",
			class {
				observe() {}
				unobserve() {}
				disconnect() {}
			},
		);
		vi.stubGlobal(
			"IntersectionObserver",
			class {
				private readonly cb: IntersectionObserverCallback;
				constructor(callback: IntersectionObserverCallback) {
					this.cb = callback;
				}
				observe(el: Element) {
					observed.set(el, this.cb);
				}
				disconnect() {
					for (const [el, callback] of observed) if (callback === this.cb) observed.delete(el);
				}
			},
		);
		calls = [];
		inflight = new Map();
		vi.stubGlobal("fetch", (request: Request) => {
			const url = new URL(request.url);
			expect(request.method).toBe("GET");
			expect(url.searchParams.get("period")).toBe("1h");
			expect(url.searchParams.get("providers")).toBe("fixture");
			calls.push(url.pathname);
			return new Promise<Response>((resolve) => inflight.set(url.pathname, resolve));
		});
		container = document.createElement("div");
		container.dataset.slot = "scroll-area-viewport";
		document.body.append(container);
		root = createRoot(container);
		store = makeStore();
		ref = createRef<OverviewTabViewHandle>();
	});

	afterEach(async () => {
		await act(async () => {
			root.unmount();
			for (const path of inflight.keys()) resolve(path);
			store.dispatch(logsApi.util.resetApiState());
		});
		container.remove();
		observed.clear();
		vi.unstubAllGlobals();
	});

	it("shares the default model histogram with Rankings without reusing a different grouping or filter", async () => {
		const requests: { group: string | null; team: string | null }[] = [];
		vi.stubGlobal("fetch", async (request: Request) => {
			const { pathname, searchParams } = new URL(request.url);
			expect(pathname).toBe(model);
			const group = searchParams.get("group_by");
			const team = searchParams.get("team_ids");
			requests.push({ group, team });
			return Response.json({ bucket_size_seconds: 60, buckets: [], models: [team ?? group ?? "default-model"] });
		});

		const endpoint = logsApi.endpoints.getLogsModelHistogram;
		const load = (args: Parameters<typeof endpoint.initiate>[0]) => store.dispatch(endpoint.initiate(args, { subscribe: false })).unwrap();

		const filters = { period: "1h", providers: ["fixture"] };
		const overview = await load({ filters });
		expect(await load({ filters, groupBy: "model_provider" })).toEqual(overview);
		expect((await load({ filters, groupBy: "model" })).models).toEqual(["model"]);
		expect((await load({ filters: { ...filters, team_ids: ["team-a"] }, groupBy: "model_provider" })).models).toEqual(["team-a"]);
		expect(requests).toEqual([
			{ group: null, team: null },
			{ group: "model", team: null },
			{ group: null, team: "team-a" },
		]);
	});

	it("shows the volume and starts the rest without waiting for a stalled cost", async () => {
		await start();
		await finish(volume);
		expectAllRequested();
		expect(inflight.has(cost)).toBe(true);
		expect(ref.current?.getData().histogramData).toEqual(body[volume]);
		expect(ref.current?.getData().costData).toBeNull();
	});

	it("retries unavailable costs without reloading available charts", async () => {
		await start();
		await finish(cost, { error: { message: "Costs temporarily unavailable" } }, 503);
		expectAllRequested();
		await finish(volume);
		expect(ref.current?.getData().histogramData).toEqual(body[volume]);
		expect(ref.current?.getData().costData).toBeNull();

		const card = container.querySelector('[data-testid="chart-cost-total"]')!;
		const retry = card.querySelector<HTMLButtonElement>('[data-testid="dashboard-cost-retry"]')!;
		expect(card.querySelector('[role="status"]')).not.toBeNull();
		expect(retry.textContent?.trim()).toBe(common.retry);
		expect(retry.disabled).toBe(false);
		const requested = calls.length;
		await act(async () => {
			retry.click();
			await new Promise<void>((ready) => requestAnimationFrame(() => requestAnimationFrame(() => ready())));
		});
		expect(calls.slice(requested)).toEqual([cost]);
		expect(card.querySelector<HTMLButtonElement>('[data-testid="dashboard-cost-retry"]')?.disabled).toBe(true);

		const zeroCosts = { bucket_size_seconds: 60, models: [], buckets: [{ timestamp: ts, total_cost: 0, by_model: {} }] };
		await finish(cost, zeroCosts);
		expect(ref.current?.getData().costData).toEqual(zeroCosts);
		expect(card.querySelector('[data-testid="chart-cost-total-total"]')).not.toBeNull();
		expect(card.querySelector('[data-testid="dashboard-cost-retry"]')).toBeNull();
	});

	it("keeps the selected period's costs visible when refreshing them fails", async () => {
		await start();
		await finish(cost);
		await act(async () => {
			void store.dispatch(
				logsApi.endpoints.getLogsCostHistogram.initiate({ filters: { period: "1h", providers: ["fixture"] } }, { forceRefetch: true, subscribe: false }),
			);
		});
		await finish(cost, { error: { message: "Costs temporarily unavailable" } }, 503);
		const card = container.querySelector('[data-testid="chart-cost-total"]')!;
		expect(ref.current?.getData().costData).toEqual(body[cost]);
		expect(card.querySelector('[data-testid="chart-cost-total-total"]')).not.toBeNull();
		expect(card.querySelector('[role="status"]')).not.toBeNull();
	});

	it("loads visible detail cards even while both first requests are pending", async () => {
		await start();
		const firstDetail = container.querySelector('[data-testid="chart-token-usage"]');
		const report = firstDetail && observed.get(firstDetail);
		expect(report).toBeDefined();
		await act(async () => report!([{ isIntersecting: true } as IntersectionObserverEntry], {} as IntersectionObserver));
		expectAllRequested();
		expect(inflight.has(volume) && inflight.has(cost)).toBe(true);
	});

	it("does not export an incomplete report when the selected cost dataset fails", async () => {
		await start();
		let result!: Promise<boolean>;
		await act(async () => {
			result = ref.current!.loadData().then(() => true, () => false);
		});
		await act(async () => {
			for (const path of requestPaths) {
				if (path === cost) resolve(path, { error: { message: "Costs temporarily unavailable" } }, 503);
				else resolve(path);
			}
		});
		expect(await result).toBe(false);
		await act(async () => new Promise<void>((ready) => requestAnimationFrame(() => requestAnimationFrame(() => ready()))));
		expect(ref.current?.getData().histogramData).toEqual(body[volume]);
		expect(ref.current?.getData().costData).toBeNull();
	});

	it("exports every dataset without requiring a first render of the detail charts", async () => {
		await start();
		let exporting: Promise<void> | undefined;
		await act(async () => {
			exporting = ref.current?.loadData();
		});
		expectAllRequested();
		await act(async () => {
			for (const path of requestPaths) resolve(path);
			await exporting;
		});
		// The export caller waits two animation frames for the query subscriptions to commit.
		await act(async () => new Promise<void>((ready) => requestAnimationFrame(() => requestAnimationFrame(() => ready()))));
		expectAllRequested();
		expect(ref.current?.getData()).toEqual({
			histogramData: body[volume],
			costData: body[cost],
			tokenData: body[tokens],
			modelData: body[model],
			latencyData: body[latency],
		});
	});
	it("keeps a rolling snapshot immediate and refreshes it once when returning after it ages", async () => {
		let now = Date.parse(ts) + 60_000;
		vi.setSystemTime(now);
		const updatedVolume = { bucket_size_seconds: 60, buckets: [{ timestamp: ts, count: 44, success: 39, error: 3, cancelled: 2 }] };
		const updatedCost = {
			bucket_size_seconds: 60,
			models: ["fixture"],
			buckets: [{ timestamp: ts, total_cost: 2.56, by_model: { fixture: 2.56 } }],
		};
		try {
			await start();
			await finish(volume);
			await finish(cost);
			await act(async () => {
				for (const path of inflight.keys()) resolve(path);
			});
			const initialReads = calls.length;
			await act(async () => root.render(null));
			now += 15_000;
			vi.setSystemTime(now);
			await act(async () => render());
			expect(ref.current?.getData().costData).toEqual(body[cost]);
			expect(calls).toHaveLength(initialReads);

			await act(async () => root.render(null));
			now += 20_000;
			vi.setSystemTime(now);
			await act(async () => render());
			expect(ref.current?.getData().histogramData).toEqual(body[volume]);
			expect(ref.current?.getData().costData).toEqual(body[cost]);
			const refresh = calls.slice(initialReads);
			expect(refresh.filter((path) => path === volume || path === cost)).toEqual([volume, cost]);
			expect(new Set(refresh).size).toBe(refresh.length);

			await finish(volume, updatedVolume);
			await finish(cost, updatedCost);
			expect(ref.current?.getData().histogramData).toEqual(updatedVolume);
			expect(ref.current?.getData().costData).toEqual(updatedCost);
		} finally {
			vi.useRealTimers();
		}
	});
});
