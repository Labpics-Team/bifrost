import {
	useGetLogsProviderCostHistogramQuery,
	useGetLogsProviderLatencyHistogramQuery,
	useGetLogsProviderThroughputHistogramQuery,
	useGetLogsProviderTokenHistogramQuery,
	useLazyGetLogsProviderCostHistogramQuery,
	useLazyGetLogsProviderLatencyHistogramQuery,
	useLazyGetLogsProviderThroughputHistogramQuery,
	useLazyGetLogsProviderTokenHistogramQuery,
} from "@/lib/store";
import type { LogFilters } from "@/lib/types/logs";
import { forwardRef, useCallback, useImperativeHandle, useMemo } from "react";
import { computeDisplaySeries } from "../../utils/chartUtils";
import { type DashboardData, type DashboardDataLoader, type DashboardExportFormat, requireExportData } from "../../utils/exportUtils";
import type { ChartType } from "../charts/chartTypeToggle";
import { ProviderUsageTab } from "../providerUsageTab";

export type ProviderUsageTabViewHandle = DashboardDataLoader<LogFilters>;

const sanitizeSeriesLabels = (values?: string[]): string[] => {
	if (!values) return [];
	const trimmed = values.map((v) => v.trim()).filter((v) => v.length > 0);
	return [...new Set(trimmed)];
};

interface ProviderUsageTabViewProps {
	filters: LogFilters;
	pdfData?: Partial<DashboardData>;
	active: boolean;
	startTime: number;
	endTime: number;
	providerCostChartType: ChartType;
	providerTokenChartType: ChartType;
	providerLatencyChartType: ChartType;
	providerThroughputChartType: ChartType;
	providerCostProvider: string;
	providerTokenProvider: string;
	providerLatencyProvider: string;
	providerThroughputProvider: string;
	onProviderCostChartToggle: (type: ChartType) => void;
	onProviderTokenChartToggle: (type: ChartType) => void;
	onProviderLatencyChartToggle: (type: ChartType) => void;
	onProviderThroughputChartToggle: (type: ChartType) => void;
	onProviderCostProviderChange: (provider: string) => void;
	onProviderTokenProviderChange: (provider: string) => void;
	onProviderLatencyProviderChange: (provider: string) => void;
	onProviderThroughputProviderChange: (provider: string) => void;
}

export const ProviderUsageTabView = forwardRef<ProviderUsageTabViewHandle, ProviderUsageTabViewProps>(function ProviderUsageTabView(
	{
		filters,
		pdfData,
		active,
		startTime,
		endTime,
		providerCostChartType,
		providerTokenChartType,
		providerLatencyChartType,
		providerThroughputChartType,
		providerCostProvider,
		providerTokenProvider,
		providerLatencyProvider,
		providerThroughputProvider,
		onProviderCostChartToggle,
		onProviderTokenChartToggle,
		onProviderLatencyChartToggle,
		onProviderThroughputChartToggle,
		onProviderCostProviderChange,
		onProviderTokenProviderChange,
		onProviderLatencyProviderChange,
		onProviderThroughputProviderChange,
	},
	ref,
) {
	const fetchArg = useMemo(() => ({ filters }), [filters]);
	const skipOpts = useMemo(() => ({ skip: !active }), [active]);

	const { data: cost, isLoading: loadingProviderCost } = useGetLogsProviderCostHistogramQuery(fetchArg, skipOpts);
	const { data: tokens, isLoading: loadingProviderTokens } = useGetLogsProviderTokenHistogramQuery(fetchArg, skipOpts);
	const { data: latency, isLoading: loadingProviderLatency } = useGetLogsProviderLatencyHistogramQuery(fetchArg, skipOpts);
	const { data: throughput, isLoading: loadingProviderThroughput } = useGetLogsProviderThroughputHistogramQuery(fetchArg, skipOpts);
	const { providerCostData, providerTokenData, providerLatencyData, providerThroughputData } = pdfData ?? {
		providerCostData: cost, providerTokenData: tokens, providerLatencyData: latency, providerThroughputData: throughput,
	};

	const [triggerProviderCost] = useLazyGetLogsProviderCostHistogramQuery();
	const [triggerProviderTokens] = useLazyGetLogsProviderTokenHistogramQuery();
	const [triggerProviderLatency] = useLazyGetLogsProviderLatencyHistogramQuery();
	const [triggerProviderThroughput] = useLazyGetLogsProviderThroughputHistogramQuery();

	const loadData = useCallback(async (filters: LogFilters, format: DashboardExportFormat) => {
		const arg = { filters };
		const [providerCostData, providerTokenData, providerLatencyData, providerThroughputData] = await Promise.all([
			requireExportData(triggerProviderCost(arg, true)),
			requireExportData(triggerProviderTokens(arg, true)),
			requireExportData(triggerProviderLatency(arg, true)),
			format === "pdf" ? requireExportData(triggerProviderThroughput(arg, true)) : undefined,
		]);
		return { providerCostData, providerTokenData, providerLatencyData, providerThroughputData };
	}, [triggerProviderCost, triggerProviderTokens, triggerProviderLatency, triggerProviderThroughput]);

	useImperativeHandle(ref, () => ({ loadData }), [loadData]);

	const availableProviders = useMemo(
		() =>
			sanitizeSeriesLabels([
				...(providerCostData?.providers ?? []),
				...(providerTokenData?.providers ?? []),
				...(providerLatencyData?.providers ?? []),
				...(providerThroughputData?.providers ?? []),
			]),
		[providerCostData?.providers, providerTokenData?.providers, providerLatencyData?.providers, providerThroughputData?.providers],
	);
	// Legend lists mirror each chart's display order (top-N by its own ranking
	// metric, plus "Other" where the chart rolls up the tail) — index-based
	// colors must match the drawn series, not the API's alphabetical order.
	const providerCostProviders = useMemo(
		() => computeDisplaySeries(providerCostData?.buckets, providerCostData?.providers, (b, p) => b.by_provider?.[p] ?? 0),
		[providerCostData],
	);
	const providerTokenProviders = useMemo(
		() => computeDisplaySeries(providerTokenData?.buckets, providerTokenData?.providers, (b, p) => b.by_provider?.[p]?.total_tokens ?? 0),
		[providerTokenData],
	);
	const providerLatencyProviders = useMemo(
		() =>
			computeDisplaySeries(
				providerLatencyData?.buckets,
				providerLatencyData?.providers,
				(b, p) => b.by_provider?.[p]?.total_requests ?? 0,
				false,
			),
		[providerLatencyData],
	);
	const providerThroughputProviders = useMemo(
		() =>
			computeDisplaySeries(
				providerThroughputData?.buckets,
				providerThroughputData?.providers,
				(b, p) => b.by_provider?.[p]?.total_requests ?? 0,
				false,
			),
		[providerThroughputData],
	);

	return (
		<ProviderUsageTab
			providerCostData={providerCostData ?? null}
			providerTokenData={providerTokenData ?? null}
			providerLatencyData={providerLatencyData ?? null}
			providerThroughputData={providerThroughputData ?? null}
			loadingProviderCost={!pdfData && loadingProviderCost}
			loadingProviderTokens={!pdfData && loadingProviderTokens}
			loadingProviderLatency={!pdfData && loadingProviderLatency}
			loadingProviderThroughput={!pdfData && loadingProviderThroughput}
			startTime={startTime}
			endTime={endTime}
			providerCostChartType={providerCostChartType}
			providerTokenChartType={providerTokenChartType}
			providerLatencyChartType={providerLatencyChartType}
			providerThroughputChartType={providerThroughputChartType}
			providerCostProvider={providerCostProvider}
			providerTokenProvider={providerTokenProvider}
			providerLatencyProvider={providerLatencyProvider}
			providerThroughputProvider={providerThroughputProvider}
			availableProviders={availableProviders}
			providerCostProviders={providerCostProviders}
			providerTokenProviders={providerTokenProviders}
			providerLatencyProviders={providerLatencyProviders}
			providerThroughputProviders={providerThroughputProviders}
			onProviderCostChartToggle={onProviderCostChartToggle}
			onProviderTokenChartToggle={onProviderTokenChartToggle}
			onProviderLatencyChartToggle={onProviderLatencyChartToggle}
			onProviderThroughputChartToggle={onProviderThroughputChartToggle}
			onProviderCostProviderChange={onProviderCostProviderChange}
			onProviderTokenProviderChange={onProviderTokenProviderChange}
			onProviderLatencyProviderChange={onProviderLatencyProviderChange}
			onProviderThroughputProviderChange={onProviderThroughputProviderChange}
		/>
	);
});