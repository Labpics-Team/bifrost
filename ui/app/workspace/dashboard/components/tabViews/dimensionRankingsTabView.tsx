import { useGetDimensionRankingsQuery, useLazyGetDimensionRankingsQuery } from "@/lib/store";
import type { DimensionRankingsResponse, LogFilters, RankingDimension } from "@/lib/types/logs";
import { forwardRef, useCallback, useImperativeHandle, useMemo } from "react";
import { type DashboardData, type DashboardDataLoader, requireExportData } from "../../utils/exportUtils";
import { DASHBOARD_RANKINGS_LIMIT } from "../../utils/rankings";
import { DimensionRankingsTab } from "../dimensionRankingsTab";

export type DimensionRankingsTabViewHandle = DashboardDataLoader<LogFilters>;

interface DimensionRankingsTabViewProps {
	filters: LogFilters;
	active: boolean;
	dimension: RankingDimension;
	dimensionLabel: string;
	testIdPrefix: string;
	dataKey: keyof DashboardData;
	pdfRankings?: DimensionRankingsResponse | null;
}

export const DimensionRankingsTabView = forwardRef<DimensionRankingsTabViewHandle, DimensionRankingsTabViewProps>(
	function DimensionRankingsTabView({ filters, active, dimension, dimensionLabel, testIdPrefix, dataKey, pdfRankings }, ref) {
		const fetchArg = useMemo(() => ({ filters, dimension, limit: DASHBOARD_RANKINGS_LIMIT }), [filters, dimension]);
		const skipOpts = useMemo(() => ({ skip: !active }), [active]);

		const { data, isLoading: loading } = useGetDimensionRankingsQuery(fetchArg, skipOpts);

		const [triggerDimensionRankings] = useLazyGetDimensionRankingsQuery();
		const loadData = useCallback(async (filters: LogFilters) => {
			const snapshot = await requireExportData(triggerDimensionRankings({ filters, dimension, all: true }, true));
			return { [dataKey]: snapshot };
		}, [dataKey, dimension, triggerDimensionRankings]);
		useImperativeHandle(ref, () => ({ loadData }), [loadData]);

		return (
			<DimensionRankingsTab
				data={(pdfRankings === undefined ? data : pdfRankings) ?? null}
				loading={pdfRankings === undefined && loading}
				dimensionLabel={dimensionLabel}
				testIdPrefix={testIdPrefix}
				attributed
			/>
		);
	},
);
