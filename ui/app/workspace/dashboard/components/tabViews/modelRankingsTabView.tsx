import {
	useGetLogsModelHistogramQuery,
	useGetModelRankingsQuery,
	useLazyGetLogsModelHistogramQuery,
	useLazyGetModelRankingsQuery,
} from "@/lib/store";
import type { LogFilters, ModelGroupBy } from "@/lib/types/logs";
import { forwardRef, useCallback, useImperativeHandle, useMemo } from "react";
import { type DashboardData, type DashboardDataLoader, type DashboardExportFormat, requireExportData } from "../../utils/exportUtils";
import { DASHBOARD_RANKINGS_LIMIT } from "../../utils/rankings";
import { ModelRankingsTab } from "../modelRankingsTab";

export type ModelRankingsTabViewHandle = DashboardDataLoader<LogFilters>;

interface ModelRankingsTabViewProps {
	filters: LogFilters;
	active: boolean;
	startTime: number;
	endTime: number;
	pdfData?: Partial<DashboardData>;
	groupBy: ModelGroupBy;
	onGroupByChange: (groupBy: ModelGroupBy) => void;
}

export const ModelRankingsTabView = forwardRef<ModelRankingsTabViewHandle, ModelRankingsTabViewProps>(function ModelRankingsTabView(
	{ filters, active, startTime, endTime, pdfData, groupBy, onGroupByChange },
	ref,
) {
	const fetchArg = useMemo(() => ({ filters, groupBy }), [filters, groupBy]);
	const rankingsArg = useMemo(() => ({ filters, limit: DASHBOARD_RANKINGS_LIMIT, groupBy }), [filters, groupBy]);
	const skipOpts = useMemo(() => ({ skip: !active }), [active]);

	const { data: rankingsData, isLoading: loadingRankings } = useGetModelRankingsQuery(rankingsArg, skipOpts);
	const { data: modelData, isLoading: loadingModels } = useGetLogsModelHistogramQuery(fetchArg, skipOpts);

	const [triggerRankings] = useLazyGetModelRankingsQuery();
	const [triggerModels] = useLazyGetLogsModelHistogramQuery();
	const loadData = useCallback(async (filters: LogFilters, format: DashboardExportFormat) => {
		const [rankingsData, rankingHistogramData] = await Promise.all([
			requireExportData(triggerRankings({ filters, all: true, groupBy }, true)),
			format === "pdf" ? requireExportData(triggerModels({ filters, groupBy }, true)) : undefined,
		]);
		return { rankingsData, rankingHistogramData };
	}, [groupBy, triggerRankings, triggerModels]);
	useImperativeHandle(ref, () => ({ loadData }), [loadData]);

	return (
		<ModelRankingsTab
			rankingsData={(pdfData ? pdfData.rankingsData : rankingsData) ?? null}
			loading={!pdfData && loadingRankings}
			modelData={(pdfData ? pdfData.rankingHistogramData : modelData) ?? null}
			loadingModels={!pdfData && loadingModels}
			startTime={startTime}
			endTime={endTime}
			groupBy={groupBy}
			onGroupByChange={onGroupByChange}
		/>
	);
});
