import {
	useGetLogsCostHistogramQuery,
	useGetLogsHistogramQuery,
	useGetLogsLatencyHistogramQuery,
	useGetLogsModelHistogramQuery,
	useGetLogsStatsQuery,
	useGetLogsThroughputHistogramQuery,
	useGetLogsTokenHistogramQuery,
	useLazyGetLogsCostHistogramQuery,
	useLazyGetLogsHistogramQuery,
	useLazyGetLogsLatencyHistogramQuery,
	useLazyGetLogsModelHistogramQuery,
	useLazyGetLogsStatsQuery,
	useLazyGetLogsThroughputHistogramQuery,
	useLazyGetLogsTokenHistogramQuery,
} from "@/lib/store";
import { getOverviewCharts } from "@/lib/registries/dashboard";
import type { LogFilters } from "@/lib/types/logs";
import { isCalendarPeriod } from "@/lib/utils/timeRange";
import { forwardRef, useCallback, useEffect, useImperativeHandle, useMemo, useRef, useState } from "react";
import { computeDisplaySeries } from "../../utils/chartUtils";
import { type DashboardData, type DashboardDataLoader, type DashboardExportFormat, requireExportData } from "../../utils/exportUtils";
import type { ChartType } from "../charts/chartTypeToggle";
import { OverviewTab } from "../overviewTab";

export interface OverviewTabViewHandle extends DashboardDataLoader<LogFilters> {
	getData: () => Partial<DashboardData>;
}

const ROLLING_SNAPSHOT_FRESHNESS_SECONDS = 30;

const sanitizeSeriesLabels = (values?: string[]): string[] => {
	if (!values) return [];
	const trimmed = values.map((v) => v.trim()).filter((v) => v.length > 0);
	return [...new Set(trimmed)];
};

interface OverviewTabViewProps {
	filters: LogFilters;
	pdfData?: Partial<DashboardData>;
	active: boolean;
	startTime: number;
	endTime: number;
	volumeChartType: ChartType;
	tokenChartType: ChartType;
	costChartType: ChartType;
	modelChartType: ChartType;
	latencyChartType: ChartType;
	overheadChartType: ChartType;
	throughputChartType: ChartType;
	costModel: string;
	usageModel: string;
	onVolumeChartToggle: (type: ChartType) => void;
	onTokenChartToggle: (type: ChartType) => void;
	onCostChartToggle: (type: ChartType) => void;
	onModelChartToggle: (type: ChartType) => void;
	onLatencyChartToggle: (type: ChartType) => void;
	onOverheadChartToggle: (type: ChartType) => void;
	onThroughputChartToggle: (type: ChartType) => void;
	onCostModelChange: (model: string) => void;
	onUsageModelChange: (model: string) => void;
}

export const OverviewTabView = forwardRef<OverviewTabViewHandle, OverviewTabViewProps>(function OverviewTabView(
	{
		filters,
		pdfData,
		active,
		startTime,
		endTime,
		volumeChartType,
		tokenChartType,
		costChartType,
		modelChartType,
		latencyChartType,
		overheadChartType,
		throughputChartType,
		costModel,
		usageModel,
		onVolumeChartToggle,
		onTokenChartToggle,
		onCostChartToggle,
		onModelChartToggle,
		onLatencyChartToggle,
		onOverheadChartToggle,
		onThroughputChartToggle,
		onCostModelChange,
		onUsageModelChange,
	},
	ref,
) {
	const fetchArg = useMemo(() => ({ filters }), [filters]);
	// Visiting a rolling window can reuse its matching snapshot immediately.
	// RTK Query revalidates it on subscription if it is no longer recent.
	const rollingFreshness = filters.period && !isCalendarPeriod(filters.period) ? ROLLING_SNAPSHOT_FRESHNESS_SECONDS : false;
	const queryOpts = useMemo(() => ({ skip: !active, refetchOnMountOrArgChange: rollingFreshness }), [active, rollingFreshness]);

	const volume = useGetLogsHistogramQuery(fetchArg, queryOpts);
	const cost = useGetLogsCostHistogramQuery(fetchArg, queryOpts);
	const loadingHistogram = volume.isLoading;
	const costRetry = pdfData || cost.error === undefined ? undefined : { run: cost.refetch, pending: cost.isFetching };

	const detailsStartRef = useRef<HTMLDivElement>(null);
	const [detailsRequested, setDetailsRequested] = useState(false);
	const primarySettled = volume.currentData !== undefined || volume.isError || cost.currentData !== undefined || cost.isError;
	const deferDetails = active && !detailsRequested && !primarySettled;
	const detailsOpts = useMemo(() => ({ ...queryOpts, skip: queryOpts.skip || deferDetails }), [queryOpts, deferDetails]);

	useEffect(() => {
		if (!active || detailsRequested) return;
		const firstDetail = detailsStartRef.current;
		if (primarySettled || !firstDetail || typeof IntersectionObserver === "undefined") {
			setDetailsRequested(true);
			return;
		}

		// Give spend and volume a head start, but never make visible details wait for them.
		const root = firstDetail.closest('[data-slot="scroll-area-viewport"]');
		const requestDetails = () => setDetailsRequested(true);
		const observer = new IntersectionObserver(([entry]) => {
			if (entry?.isIntersecting || (entry?.rootBounds && entry.boundingClientRect.bottom <= entry.rootBounds.top)) {
				requestDetails();
			}
		}, { root });
		observer.observe(firstDetail);
		// A restored position or a large jump can pass the observed card between frames.
		root?.addEventListener("scroll", requestDetails, { once: true, passive: true });
		return () => {
			observer.disconnect();
			root?.removeEventListener("scroll", requestDetails);
		};
	}, [active, detailsRequested, primarySettled]);

	const { data: tokens, isLoading: loadingTokens } = useGetLogsTokenHistogramQuery(fetchArg, detailsOpts);
	const { data: models, isLoading: loadingModels } = useGetLogsModelHistogramQuery(fetchArg, detailsOpts);
	const { data: latency, isLoading: loadingLatency } = useGetLogsLatencyHistogramQuery(fetchArg, detailsOpts);
	const { data: throughput, isLoading: loadingThroughput } = useGetLogsThroughputHistogramQuery(fetchArg, detailsOpts);
	const { data: stats, isLoading: loadingStats } = useGetLogsStatsQuery(fetchArg, detailsOpts);
	const { histogramData, tokenData, costData, modelData, latencyData, throughputData, logsStats } = pdfData ?? {
		histogramData: volume.data, tokenData: tokens, costData: cost.currentData, modelData: models,
		latencyData: latency, throughputData: throughput, logsStats: stats,
	};

	const [triggerHistogram] = useLazyGetLogsHistogramQuery();
	const [triggerTokens] = useLazyGetLogsTokenHistogramQuery();
	const [triggerCost] = useLazyGetLogsCostHistogramQuery();
	const [triggerModels] = useLazyGetLogsModelHistogramQuery();
	const [triggerLatency] = useLazyGetLogsLatencyHistogramQuery();
	const [triggerThroughput] = useLazyGetLogsThroughputHistogramQuery();
	const [triggerStats] = useLazyGetLogsStatsQuery();

	const loadData = useCallback(async (filters: LogFilters, format: DashboardExportFormat) => {
		const arg = { filters };
		const [histogramData, tokenData, costData, modelData, latencyData, throughputData, logsStats] = await Promise.all([
			requireExportData(triggerHistogram(arg, true)),
			requireExportData(triggerTokens(arg, true)),
			requireExportData(triggerCost(arg, true)),
			requireExportData(triggerModels(arg, true)),
			requireExportData(triggerLatency(arg, true)),
			format === "pdf" ? requireExportData(triggerThroughput(arg, true)) : undefined,
			format === "pdf" ? requireExportData(triggerStats(arg, true)) : undefined,
		]);
		return { histogramData, tokenData, costData, modelData, latencyData, throughputData, logsStats };
	}, [triggerHistogram, triggerTokens, triggerCost, triggerModels, triggerLatency, triggerThroughput, triggerStats]);

	useImperativeHandle(
		ref,
		() => ({
			getData: () => ({
				histogramData: histogramData ?? null,
				tokenData: tokenData ?? null,
				costData: costData ?? null,
				modelData: modelData ?? null,
				latencyData: latencyData ?? null,
			}),
			loadData,
		}),
		[histogramData, tokenData, costData, modelData, latencyData, loadData],
	);

	// Legend lists mirror the charts' display order (top-N by volume + "Other"),
	// not the API's alphabetical order — index-based colors must match the bars.
	const costModels = useMemo(() => computeDisplaySeries(costData?.buckets, costData?.models, (b, m) => b.by_model?.[m] ?? 0), [costData]);
	const usageModels = useMemo(
		() => computeDisplaySeries(modelData?.buckets, modelData?.models, (b, m) => b.by_model?.[m]?.total ?? 0),
		[modelData],
	);
	const availableModels = useMemo(
		() => sanitizeSeriesLabels([...(costData?.models ?? []), ...(modelData?.models ?? [])]),
		[costData?.models, modelData?.models],
	);

	const extraCharts = useMemo(() => {
		const charts = getOverviewCharts();
		if (charts.length === 0) return undefined;
		return charts.map(({ id, component: Chart }) => (
			<Chart key={id} filters={filters} startTime={startTime} endTime={endTime} active={active} />
		));
	}, [filters, startTime, endTime, active]);

	return (
		<OverviewTab
			histogramData={histogramData ?? null}
			tokenData={tokenData ?? null}
			costData={costData ?? null}
			modelData={modelData ?? null}
			latencyData={latencyData ?? null}
			throughputData={throughputData ?? null}
			logsStats={logsStats ?? null}
			detailsStartRef={detailsStartRef}
			loadingHistogram={!pdfData && loadingHistogram}
			loadingTokens={!pdfData && (deferDetails || loadingTokens)}
			loadingCost={!pdfData && cost.isLoading && !costRetry}
			costRetry={costRetry}
			loadingModels={!pdfData && (deferDetails || loadingModels)}
			loadingLatency={!pdfData && (deferDetails || loadingLatency)}
			loadingThroughput={!pdfData && (deferDetails || loadingThroughput)}
			loadingStats={!pdfData && (deferDetails || loadingStats)}
			startTime={startTime}
			endTime={endTime}
			volumeChartType={volumeChartType}
			tokenChartType={tokenChartType}
			costChartType={costChartType}
			modelChartType={modelChartType}
			latencyChartType={latencyChartType}
			overheadChartType={overheadChartType}
			throughputChartType={throughputChartType}
			costModel={costModel}
			usageModel={usageModel}
			costModels={costModels}
			usageModels={usageModels}
			availableModels={availableModels}
			onVolumeChartToggle={onVolumeChartToggle}
			onTokenChartToggle={onTokenChartToggle}
			onCostChartToggle={onCostChartToggle}
			onModelChartToggle={onModelChartToggle}
			onLatencyChartToggle={onLatencyChartToggle}
			onOverheadChartToggle={onOverheadChartToggle}
			onThroughputChartToggle={onThroughputChartToggle}
			onCostModelChange={onCostModelChange}
			onUsageModelChange={onUsageModelChange}
			extraCharts={extraCharts}
		/>
	);
});
