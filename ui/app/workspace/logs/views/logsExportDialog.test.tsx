// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vitest";
import type { LogEntry, LogFilters } from "@/lib/types/logs";
import { LogsExportDialog } from "./logsExportDialog";

const controls = vi.hoisted(() => ({ load: vi.fn(), download: vi.fn<(csv: string, name: string) => void>() }));
vi.mock("@/lib/store", () => ({ getErrorMessage: String }));
vi.mock("@/lib/store/apis/logsApi", () => ({ useLazyGetLogsQuery: () => [controls.load] }));
vi.mock("@/lib/i18n", () => ({ default: { t: (key: string) => key }, getLocale: () => "en-US" }));
vi.mock("react-i18next", () => ({ useTranslation: () => ({ t: (key: string) => key }) }));
vi.mock("@/lib/utils/csv", async (importOriginal) => ({
	...(await importOriginal<typeof import("@/lib/utils/csv")>()),
	downloadCSV: controls.download,
}));

it("downloads all matching request costs even when the log page groups sessions", async () => {
	const first = {
		id: "first",
		timestamp: "2026-01-01T10:00:00Z",
		session_id: "one-session",
		session_child_count: 1,
		session_total_cost: 15,
		cost: 1,
	} as LogEntry;
	const next = { id: "retry", timestamp: "2026-01-01T10:00:01Z", session_id: "one-session", cost: 14 } as LogEntry;
	const filters: LogFilters = { team_ids: ["team-a"] };
	controls.load.mockImplementation(({ rootsOnly, groupSessions }) => {
		const logs = rootsOnly || groupSessions ? [first] : [next, first];
		return { unwrap: async () => ({ logs, stats: { total_requests: logs.length } }) };
	});
	const container = document.body.appendChild(document.createElement("div"));
	const root = createRoot(container);
	vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
	try {
		await act(async () => {
			root.render(
				<LogsExportDialog
					open
					onOpenChange={vi.fn()}
					filters={filters}
					currentPageLogs={[first]}
					totalLogs={1}
					grouped
				/>,
			);
		});
		for (const id of ["logs-export-scope-all", "logs-export-confirm-btn"]) {
			const button = document.querySelector<HTMLButtonElement>(`[data-testid="${id}"]`)!;
			await act(async () => button.click());
		}
		expect(controls.load).toHaveBeenCalledTimes(1);
		expect(controls.load.mock.calls[0][0].filters).toEqual(filters);
		expect(controls.download).toHaveBeenCalledTimes(1);
		const [head, ...rows] = controls.download.mock.calls[0][0].split("\n").map((line) => line.split(","));
		const id = head.indexOf('"Request ID"');
		const cost = head.indexOf('"Cost ($)"');
		expect(rows.map((row) => [row[id], row[cost]])).toEqual([
			['"retry"', '"14"'],
			['"first"', '"1"'],
		]);
	} finally {
		await act(async () => root.unmount());
		vi.unstubAllGlobals();
		container.remove();
	}
});
