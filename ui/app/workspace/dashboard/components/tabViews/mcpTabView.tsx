import {
	useGetMCPCostHistogramQuery,
	useGetMCPHistogramQuery,
	useGetMCPTopToolsQuery,
	useLazyGetMCPCostHistogramQuery,
	useLazyGetMCPHistogramQuery,
	useLazyGetMCPTopToolsQuery,
} from "@/lib/store";
import type { MCPToolLogFilters } from "@/lib/types/logs";
import { forwardRef, useCallback, useImperativeHandle, useMemo } from "react";
import { type DashboardData, type DashboardDataLoader, requireExportData } from "../../utils/exportUtils";
import type { ChartType } from "../charts/chartTypeToggle";
import { MCPTab } from "../mcpTab";

export type MCPTabViewHandle = DashboardDataLoader<MCPToolLogFilters>;

interface MCPTabViewProps {
	filters: MCPToolLogFilters;
	pdfData?: Partial<DashboardData>;
	active: boolean;
	startTime: number;
	endTime: number;
	mcpVolumeChartType: ChartType;
	mcpCostChartType: ChartType;
	onMcpVolumeChartToggle: (type: ChartType) => void;
	onMcpCostChartToggle: (type: ChartType) => void;
}

export const MCPTabView = forwardRef<MCPTabViewHandle, MCPTabViewProps>(function MCPTabView(
	{ filters, pdfData, active, startTime, endTime, mcpVolumeChartType, mcpCostChartType, onMcpVolumeChartToggle, onMcpCostChartToggle },
	ref,
) {
	const fetchArg = useMemo(() => ({ filters }), [filters]);
	const skipOpts = useMemo(() => ({ skip: !active }), [active]);

	const { data: volume, isLoading: loadingMcpHistogram } = useGetMCPHistogramQuery(fetchArg, skipOpts);
	const { data: cost, isLoading: loadingMcpCost } = useGetMCPCostHistogramQuery(fetchArg, skipOpts);
	const { data: tools, isLoading: loadingMcpTopTools } = useGetMCPTopToolsQuery(fetchArg, skipOpts);
	const { mcpHistogramData, mcpCostData, mcpTopToolsData } = pdfData ?? {
		mcpHistogramData: volume, mcpCostData: cost, mcpTopToolsData: tools,
	};

	const [triggerMcpHistogram] = useLazyGetMCPHistogramQuery();
	const [triggerMcpCost] = useLazyGetMCPCostHistogramQuery();
	const [triggerMcpTopTools] = useLazyGetMCPTopToolsQuery();

	const loadData = useCallback(async (filters: MCPToolLogFilters) => {
		const arg = { filters };
		const [mcpHistogramData, mcpCostData, mcpTopToolsData] = await Promise.all([
			requireExportData(triggerMcpHistogram(arg, true)),
			requireExportData(triggerMcpCost(arg, true)),
			requireExportData(triggerMcpTopTools(arg, true)),
		]);
		return { mcpHistogramData, mcpCostData, mcpTopToolsData };
	}, [triggerMcpHistogram, triggerMcpCost, triggerMcpTopTools]);

	useImperativeHandle(ref, () => ({ loadData }), [loadData]);

	return (
		<MCPTab
			mcpHistogramData={mcpHistogramData ?? null}
			mcpCostData={mcpCostData ?? null}
			mcpTopToolsData={mcpTopToolsData ?? null}
			loadingMcpHistogram={!pdfData && loadingMcpHistogram}
			loadingMcpCost={!pdfData && loadingMcpCost}
			loadingMcpTopTools={!pdfData && loadingMcpTopTools}
			startTime={startTime}
			endTime={endTime}
			mcpVolumeChartType={mcpVolumeChartType}
			mcpCostChartType={mcpCostChartType}
			onMcpVolumeChartToggle={onMcpVolumeChartToggle}
			onMcpCostChartToggle={onMcpCostChartToggle}
		/>
	);
});