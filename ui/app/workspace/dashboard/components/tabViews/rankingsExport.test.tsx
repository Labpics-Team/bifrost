// @vitest-environment jsdom
import { logsApi } from "@/lib/store/apis/logsApi";
import { configureStore } from "@reduxjs/toolkit";
import { act, createRef } from "react";
import { createRoot } from "react-dom/client";
import { Provider } from "react-redux";
import { expect, test, vi } from "vitest";
import { DimensionRankingsTabView, type DimensionRankingsTabViewHandle } from "./dimensionRankingsTabView";
import { ModelRankingsTabView, type ModelRankingsTabViewHandle } from "./modelRankingsTabView";

vi.mock("@/lib/store", () => import("@/lib/store/apis/logsApi"));
vi.mock("@/lib/utils/port", () => ({ getApiBaseUrl: () => "http://bifrost.fixture/api" }));
vi.mock("../dimensionRankingsTab", () => ({
	DimensionRankingsTab: ({ data }: { data?: { rankings: unknown[] } }) => <output>{data?.rankings.length ?? 0}</output>,
}));
vi.mock("../modelRankingsTab", () => ({
	ModelRankingsTab: ({ rankingsData }: { rankingsData?: { rankings: unknown[] } }) => <output>{rankingsData?.rankings.length ?? 0}</output>,
}));

test.each(["team", "model"] as const)(
	"%s rankings export does not replace a failed full read with the screen's capped rows",
	async (kind) => {
		const store = configureStore({
			reducer: { [logsApi.reducerPath]: logsApi.reducer },
			middleware: (getDefault) => getDefault().concat(logsApi.middleware),
			enhancers: (getDefault) => getDefault({ autoBatch: false }),
		});
		const target = document.createElement("div");
		const root = createRoot(target);
		const team = createRef<DimensionRankingsTabViewHandle>();
		const models = createRef<ModelRankingsTabViewHandle>();
		const handle = kind === "team" ? team : models;
		const key = kind === "team" ? "teamRankingsData" : "rankingsData";
		const filters = { period: "1h", team_ids: ["fixture"] };
		const rankings = Array.from({ length: 101 }, (_, rank) => ({
			id: `row-${rank}`,
			model: `row-${rank}`,
			total_cost: rank === 100 ? 900 : 1,
		}));
		let fullAvailable = false;
		let fullReads = 0;
		const tracked = vi.fn((request: Request) => {
			const u = new URL(request.url);
			expect(u.searchParams.get("team_ids")).toBe("fixture");
			if (u.pathname.endsWith("/histogram/models")) return Promise.resolve(Response.json({ buckets: [], models: [] }));
			const full = u.searchParams.get("all") === "true";
			if (full) fullReads++;
			else expect(u.searchParams.get("limit")).toBe("100");
			return Promise.resolve(
				full && !fullAvailable
					? Response.json({ error: "Unavailable" }, { status: 503 })
					: Response.json({ rankings: full ? rankings : rankings.slice(0, 100) }),
			);
		});
		vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
		vi.stubGlobal("fetch", tracked);
		try {
			await act(async () =>
				root.render(
					<Provider store={store}>
						{kind === "team" ? (
							<DimensionRankingsTabView
								ref={team}
								active
								filters={filters}
								dimension="team"
								dimensionLabel="Team"
								testIdPrefix="fixture"
								dataKey="teamRankingsData"
							/>
						) : (
							<ModelRankingsTabView
								ref={models}
								active
								filters={filters}
								startTime={0}
								endTime={1000}
								groupBy="model_provider"
								onGroupByChange={() => {}}
							/>
						)}
					</Provider>,
				),
			);
			const capped =
				kind === "team"
					? logsApi.endpoints.getDimensionRankings.select({ filters, dimension: "team", limit: 100 })
					: logsApi.endpoints.getModelRankings.select({ filters, groupBy: "model_provider", limit: 100 });
			await act(async () => vi.waitFor(() => expect(capped(store.getState()).data?.rankings).toHaveLength(100)));
			expect(target.textContent).toBe("100");
			await act(async () => {
				await expect(handle.current!.loadData()).rejects.toThrow();
			});
			expect(handle.current!.getData()[key]).toBeNull();
			expect(target.textContent).toBe("100");

			fullAvailable = true;
			await act(async () => {
				await handle.current!.loadData();
			});
			expect(handle.current!.getData()[key]).toEqual({ rankings });
			expect(fullReads).toBe(2);
		} finally {
			await act(async () => {
				root.unmount();
				store.dispatch(logsApi.util.resetApiState());
			});
			vi.unstubAllGlobals();
		}
	},
);
