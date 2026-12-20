import { LogsFilterSidebar } from "@/components/filters/logsFilterSidebar";
import { MCPFilterSidebar } from "@/components/filters/mcpFilterSidebar";
import { DateTimePickerWithRange } from "@/components/ui/datePickerWithRange";
import { ScrollArea } from "@/components/ui/scrollArea";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { useTimezonePreference } from "@/lib/hooks/useTimezonePreference";
import { parseAsSafeArrayOf, parseAsSafeString } from "@/lib/queryParamsParser";
import { useGetMCPAvailableFilterDataQuery } from "@/lib/store";
import type { LogFilters, MCPToolLogFilters, ModelGroupBy } from "@/lib/types/logs";
import { dateUtils } from "@/lib/types/logs";
import { parseMetadataFiltersParam } from "@/lib/utils/metadataFilters";
import { getRangeForPeriod, TIME_PERIODS } from "@/lib/utils/timeRange";
import { useLocation } from "@tanstack/react-router";
import { parseAsBoolean, parseAsInteger, parseAsString, useQueryStates } from "nuqs";
import { type RefObject, useCallback, useLayoutEffect, useMemo, useRef, useState } from "react";
import { useTranslation } from "react-i18next";
import { DeferDashboardPlots } from "./components/charts/chartCard";
import { type ChartType } from "./components/charts/chartTypeToggle";
import { ModelFilterSelect } from "./components/charts/modelFilterSelect";
import { ExportPopover } from "./components/exportPopover";
import { type DimensionRankingsTabViewHandle, DimensionRankingsTabView } from "./components/tabViews/dimensionRankingsTabView";
import { type MCPTabViewHandle, MCPTabView } from "./components/tabViews/mcpTabView";
import { type ModelRankingsTabViewHandle, ModelRankingsTabView } from "./components/tabViews/modelRankingsTabView";
import { type OverviewTabViewHandle, OverviewTabView } from "./components/tabViews/overviewTabView";
import { type ProviderUsageTabViewHandle, ProviderUsageTabView } from "./components/tabViews/providerUsageTabView";
import { useCalendarWindow } from "./useCalendarWindow";
import {
	type DashboardData,
	type DashboardDataLoader,
	type DashboardExportFormat,
	type DashboardTab,
	type ExportTab,
	DASHBOARD_EXPORT_TABS,
	getRollingExportBounds,
} from "./utils/exportUtils";

const toChartType = (value: string): ChartType => (value === "line" ? "line" : "bar");

/** Wait two frames: one for React to commit, one for the browser to lay the result out. */
const nextFrames = () =>
	new Promise<void>((resolve) => {
		requestAnimationFrame(() => {
			requestAnimationFrame(() => resolve());
		});
	});

export default function DashboardPage() {
	const { t } = useTranslation("observability");
	const defaultTimeRange = useMemo(() => dateUtils.getDefaultTimeRange(), []);

	const [timezone, setTimezone] = useTimezonePreference();

	const { search } = useLocation();
	const hasExplicitTimeRange = (search as Record<string, unknown>)?.start_time && (search as Record<string, unknown>)?.end_time;

	const [urlState, setUrlState] = useQueryStates(
		{
			period: parseAsString.withDefault(hasExplicitTimeRange ? "" : "1h").withOptions({ clearOnDefault: false }),
			start_time: parseAsInteger.withDefault(defaultTimeRange.startTime),
			end_time: parseAsInteger.withDefault(defaultTimeRange.endTime),
			tab: parseAsString.withDefault("overview"),
			virtual_key_ids: parseAsSafeArrayOf.withDefault([]),
			providers: parseAsSafeArrayOf.withDefault([]),
			models: parseAsSafeArrayOf.withDefault([]),
			selected_key_ids: parseAsSafeArrayOf.withDefault([]),
			objects: parseAsSafeArrayOf.withDefault([]),
			status: parseAsSafeArrayOf.withDefault([]),
			routing_rule_ids: parseAsSafeArrayOf.withDefault([]),
			model_router_ids: parseAsSafeArrayOf.withDefault([]),
			routing_engine_used: parseAsSafeArrayOf.withDefault([]),
			stop_reasons: parseAsSafeArrayOf.withDefault([]),
			tool_call_names: parseAsSafeArrayOf.withDefault([]),
			cache_hit_types: parseAsSafeArrayOf.withDefault([]),
			missing_cost_only: parseAsBoolean.withDefault(false),
			safeguard_classifier_only: parseAsBoolean.withDefault(false),
			metadata_filters: parseAsString.withDefault(""),
			volume_chart: parseAsString.withDefault("bar"),
			token_chart: parseAsString.withDefault("bar"),
			cost_chart: parseAsString.withDefault("bar"),
			model_chart: parseAsString.withDefault("bar"),
			model_group_by: parseAsString.withDefault("model_provider"),
			latency_chart: parseAsString.withDefault("bar"),
			overhead_chart: parseAsString.withDefault("bar"),
			throughput_chart: parseAsString.withDefault("bar"),
			cost_model: parseAsString.withDefault("all"),
			usage_model: parseAsString.withDefault("all"),
			provider_cost_chart: parseAsString.withDefault("bar"),
			provider_token_chart: parseAsString.withDefault("bar"),
			provider_latency_chart: parseAsString.withDefault("bar"),
			provider_throughput_chart: parseAsString.withDefault("bar"),
			provider_cost_provider: parseAsString.withDefault("all"),
			provider_token_provider: parseAsString.withDefault("all"),
			provider_latency_provider: parseAsString.withDefault("all"),
			provider_throughput_provider: parseAsString.withDefault("all"),
			mcp_volume_chart: parseAsString.withDefault("bar"),
			mcp_cost_chart: parseAsString.withDefault("bar"),
			mcp_tool_names: parseAsString.withDefault(""),
			mcp_server_labels: parseAsString.withDefault(""),
			parent_request_id: parseAsString.withDefault(""),
			agent_names: parseAsSafeArrayOf.withDefault([]),
			session_id: parseAsSafeString.withDefault(""),
			agent_correlation_id: parseAsSafeString.withDefault(""),
			user_ids: parseAsSafeArrayOf.withDefault([]),
			team_ids: parseAsSafeArrayOf.withDefault([]),
			customer_ids: parseAsSafeArrayOf.withDefault([]),
			business_unit_ids: parseAsSafeArrayOf.withDefault([]),
			project_ids: parseAsSafeArrayOf.withDefault([]),
			aliases: parseAsSafeArrayOf.withDefault([]),
			apps: parseAsSafeArrayOf.withDefault([]),
			complexity_tiers: parseAsSafeArrayOf.withDefault([]),
			complexity_mechanisms: parseAsSafeArrayOf.withDefault([]),
			topic_ids: parseAsSafeArrayOf.withDefault([]),
		},
		{
			history: "push",
			shallow: false,
		},
	);

	const calendarWindow = useCalendarWindow(urlState.period, timezone);

	// Parse string-backed MCP filter values from URL state
	const selectedMcpToolNames = useMemo(() => (urlState.mcp_tool_names ? [urlState.mcp_tool_names] : []), [urlState.mcp_tool_names]);
	const selectedMcpServerLabels = useMemo(
		() => (urlState.mcp_server_labels ? [urlState.mcp_server_labels] : []),
		[urlState.mcp_server_labels],
	);

	const metadataFilters = useMemo(() => parseMetadataFiltersParam(urlState.metadata_filters), [urlState.metadata_filters]);

	const filters: LogFilters = useMemo(
		() => ({
			timezone,
			...(urlState.period
				? { period: urlState.period }
				: {
						start_time: dateUtils.toISOString(urlState.start_time),
						end_time: dateUtils.toISOString(urlState.end_time),
					}),
			...(urlState.providers.length > 0 && { providers: urlState.providers }),
			...(urlState.models.length > 0 && { models: urlState.models }),
			...(urlState.selected_key_ids.length > 0 && { selected_key_ids: urlState.selected_key_ids }),
			...(urlState.virtual_key_ids.length > 0 && {
				virtual_key_ids: urlState.virtual_key_ids,
			}),
			...(urlState.objects.length > 0 && { objects: urlState.objects }),
			...(urlState.status.length > 0 && { status: urlState.status }),
			...(urlState.routing_rule_ids.length > 0 && {
				routing_rule_ids: urlState.routing_rule_ids,
			}),
			...(urlState.model_router_ids.length > 0 && { model_router_ids: urlState.model_router_ids }),
			...(urlState.routing_engine_used.length > 0 && {
				routing_engine_used: urlState.routing_engine_used,
			}),
			...(urlState.stop_reasons.length > 0 && { stop_reasons: urlState.stop_reasons }),
			...(urlState.tool_call_names.length > 0 && { tool_call_names: urlState.tool_call_names }),
			...(urlState.cache_hit_types.length > 0 && { cache_hit_types: urlState.cache_hit_types }),
			...(urlState.missing_cost_only && { missing_cost_only: true }),
			...(urlState.safeguard_classifier_only && { safeguard_classifier_only: true }),
			...(metadataFilters &&
				Object.keys(metadataFilters).length > 0 && {
					metadata_filters: metadataFilters,
				}),
			...(urlState.parent_request_id && { parent_request_id: urlState.parent_request_id }),
			...(urlState.agent_names.length > 0 && { agent_names: urlState.agent_names }),
			...(urlState.session_id && { session_id: urlState.session_id }),
			...(urlState.agent_correlation_id && { agent_correlation_id: urlState.agent_correlation_id }),
			...(urlState.user_ids.length > 0 && { user_ids: urlState.user_ids }),
			...(urlState.team_ids.length > 0 && { team_ids: urlState.team_ids }),
			...(urlState.customer_ids.length > 0 && { customer_ids: urlState.customer_ids }),
			...(urlState.business_unit_ids.length > 0 && { business_unit_ids: urlState.business_unit_ids }),
			...(urlState.project_ids.length > 0 && { project_ids: urlState.project_ids }),
			...(urlState.aliases.length > 0 && { aliases: urlState.aliases }),
			...(urlState.apps.length > 0 && { apps: urlState.apps }),
			...(urlState.complexity_tiers.length > 0 && { complexity_tiers: urlState.complexity_tiers }),
			...(urlState.complexity_mechanisms.length > 0 && { complexity_mechanisms: urlState.complexity_mechanisms }),
			...(urlState.topic_ids.length > 0 && { topic_ids: urlState.topic_ids }),
		}),
		[
			timezone,
			urlState.period,
			urlState.start_time,
			urlState.end_time,
			urlState.parent_request_id,
			urlState.agent_names,
			urlState.session_id,
			urlState.agent_correlation_id,
			urlState.providers,
			urlState.models,
			urlState.selected_key_ids,
			urlState.virtual_key_ids,
			urlState.objects,
			urlState.status,
			urlState.routing_rule_ids,
			urlState.model_router_ids,
			urlState.routing_engine_used,
			urlState.stop_reasons,
			urlState.tool_call_names,
			urlState.cache_hit_types,
			urlState.missing_cost_only,
			urlState.safeguard_classifier_only,
			metadataFilters,
			urlState.user_ids,
			urlState.team_ids,
			urlState.customer_ids,
			urlState.business_unit_ids,
			urlState.project_ids,
			urlState.aliases,
			urlState.apps,
			urlState.complexity_tiers,
			urlState.complexity_mechanisms,
			urlState.topic_ids,
		],
	);

	const mcpFilters = useMemo<MCPToolLogFilters>(() => {
		const {
			period, start_time, end_time, timezone, status, virtual_key_ids, agent_names, session_id,
			agent_correlation_id, user_ids, team_ids, customer_ids, business_unit_ids, project_ids, apps,
		} = filters;
		return {
			period, start_time, end_time, timezone, status, virtual_key_ids, agent_names, session_id,
			agent_correlation_id, user_ids, team_ids, customer_ids, business_unit_ids, project_ids, apps,
			tool_names: selectedMcpToolNames.length ? selectedMcpToolNames : undefined,
			server_labels: selectedMcpServerLabels.length ? selectedMcpServerLabels : undefined,
		};
	}, [filters, selectedMcpServerLabels, selectedMcpToolNames]);

	// Calendar rollover changes the query and export snapshot, not the sidebar filters.
	const [llmQueryFilters, mcpQueryFilters] = useMemo(
		() => [
			calendarWindow ? { ...filters, calendarWindow } : filters,
			calendarWindow ? { ...mcpFilters, calendarWindow } : mcpFilters,
		] as const,
		[calendarWindow, filters, mcpFilters],
	);

	// RTK Query retains the last result of a hook across arguments. Only the data
	// views remount on a new filter; the filter controls, focus and RTK cache stay.
	const dataKey = JSON.stringify(llmQueryFilters);
	const mcpKey = JSON.stringify(mcpQueryFilters);
	const rankingKey = JSON.stringify([dataKey, urlState.model_group_by]);
	const exportSelection = useMemo(() => ({ dataKey, mcpKey, rankingKey, tab: urlState.tab }), [dataKey, mcpKey, rankingKey, urlState.tab]);
	const committedSelection = useRef(exportSelection);
	useLayoutEffect(() => {
		committedSelection.current = exportSelection;
	}, [exportSelection]);

	// Tab view refs for export data aggregation
	const overviewRef = useRef<OverviewTabViewHandle>(null);
	const providerRef = useRef<ProviderUsageTabViewHandle>(null);
	const mcpRef = useRef<MCPTabViewHandle>(null);
	const modelRankingsRef = useRef<ModelRankingsTabViewHandle>(null);
	const teamRankingsRef = useRef<DimensionRankingsTabViewHandle>(null);
	const customerRankingsRef = useRef<DimensionRankingsTabViewHandle>(null);
	const buRankingsRef = useRef<DimensionRankingsTabViewHandle>(null);
	const projectRankingsRef = useRef<DimensionRankingsTabViewHandle>(null);
	const userRankingsRef = useRef<DimensionRankingsTabViewHandle>(null);
	const virtualKeyRankingsRef = useRef<DimensionRankingsTabViewHandle>(null);
	const appRankingsRef = useRef<DimensionRankingsTabViewHandle>(null);

	const [pendingExport, setPendingExport] = useState<{
		scope: ExportTab;
		format: DashboardExportFormat;
		selection: typeof exportSelection;
		data?: Partial<DashboardData>;
		bounds?: ReturnType<typeof getRollingExportBounds>;
	} | null>(null);
	const exportState = pendingExport?.selection === exportSelection ? pendingExport : null;
	const exportingAll = exportState?.scope === "all";
	const pdfDataFor = (tab: DashboardTab) => exportState?.format === "pdf" && (exportingAll || exportState.scope === tab)
		? exportState.data
		: undefined;
	const pdfBounds = exportState?.format === "pdf" && exportState.data ? exportState.bounds : undefined;

	const handlePreloadData = useCallback(async (scope: ExportTab, format: DashboardExportFormat) => {
		const requested = committedSelection.current;
		const verifySelection = () => {
			if (committedSelection.current !== requested) throw new Error("Dashboard selection changed during export");
		};
		const bounds = getRollingExportBounds(llmQueryFilters.period);
		const reportFilters = { ...llmQueryFilters, ...bounds };
		const reportMcpFilters = { ...mcpQueryFilters, ...bounds };
		const exportState = { scope, format, selection: requested, bounds };

		// Mount the loaders for hidden tabs without subscribing their live charts.
		setPendingExport(exportState);
		await nextFrames();
		verifySelection();

		function read<Filters>(ref: RefObject<DashboardDataLoader<Filters> | null>, selection: Filters) {
			if (!ref.current) return Promise.reject(new Error("Dashboard export tab is unavailable"));
			return ref.current.loadData(selection, format);
		}
		const readByTab: Record<DashboardTab, () => Promise<Partial<DashboardData>>> = {
			overview: () => read(overviewRef, reportFilters),
			"provider-usage": () => read(providerRef, reportFilters),
			mcp: () => read(mcpRef, reportMcpFilters),
			rankings: () => read(modelRankingsRef, reportFilters),
			"team-rankings": () => read(teamRankingsRef, reportFilters),
			"customer-rankings": () => read(customerRankingsRef, reportFilters),
			"bu-rankings": () => read(buRankingsRef, reportFilters),
			"project-rankings": () => read(projectRankingsRef, reportFilters),
			"user-rankings": () => read(userRankingsRef, reportFilters),
			"virtual-key-rankings": () => read(virtualKeyRankingsRef, reportFilters),
			"app-rankings": () => read(appRankingsRef, reportFilters),
		};
		const readers = scope === "all" ? Object.values(readByTab) : [readByTab[scope]];
		const results = await Promise.allSettled(readers.map((read) => read()));
		verifySelection();

		const data: Partial<DashboardData> = {};
		for (const result of results) {
			if (result.status === "rejected") throw result.reason;
			Object.assign(data, result.value);
		}
		if (format === "pdf") {
			setPendingExport({ ...exportState, data });
			await nextFrames();
			verifySelection();
		}
		return { data, verifySelection };
	}, [llmQueryFilters, mcpQueryFilters]);

	const handleCsvExport = useCallback((scope: ExportTab) => handlePreloadData(scope, "csv"), [handlePreloadData]);

	// Tab change handler
	const handleTabChange = useCallback(
		(tab: string) => {
			setUrlState({ tab });
		},
		[setUrlState],
	);

	// Chart type toggles
	const handleVolumeChartToggle = useCallback((type: ChartType) => setUrlState({ volume_chart: type }), [setUrlState]);
	const handleTokenChartToggle = useCallback((type: ChartType) => setUrlState({ token_chart: type }), [setUrlState]);
	const handleCostChartToggle = useCallback((type: ChartType) => setUrlState({ cost_chart: type }), [setUrlState]);
	const handleModelChartToggle = useCallback((type: ChartType) => setUrlState({ model_chart: type }), [setUrlState]);
	const handleLatencyChartToggle = useCallback((type: ChartType) => setUrlState({ latency_chart: type }), [setUrlState]);
	const handleOverheadChartToggle = useCallback((type: ChartType) => setUrlState({ overhead_chart: type }), [setUrlState]);
	const handleThroughputChartToggle = useCallback((type: ChartType) => setUrlState({ throughput_chart: type }), [setUrlState]);
	const handleProviderCostChartToggle = useCallback((type: ChartType) => setUrlState({ provider_cost_chart: type }), [setUrlState]);
	const handleProviderTokenChartToggle = useCallback((type: ChartType) => setUrlState({ provider_token_chart: type }), [setUrlState]);
	const handleProviderLatencyChartToggle = useCallback((type: ChartType) => setUrlState({ provider_latency_chart: type }), [setUrlState]);
	const handleProviderThroughputChartToggle = useCallback(
		(type: ChartType) => setUrlState({ provider_throughput_chart: type }),
		[setUrlState],
	);
	const handleMcpVolumeChartToggle = useCallback((type: ChartType) => setUrlState({ mcp_volume_chart: type }), [setUrlState]);
	const handleMcpCostChartToggle = useCallback((type: ChartType) => setUrlState({ mcp_cost_chart: type }), [setUrlState]);

	// Model / provider filter changes
	const handleCostModelChange = useCallback((model: string) => setUrlState({ cost_model: model }), [setUrlState]);
	const handleModelGroupByChange = useCallback((groupBy: ModelGroupBy) => setUrlState({ model_group_by: groupBy }), [setUrlState]);
	const handleUsageModelChange = useCallback((model: string) => setUrlState({ usage_model: model }), [setUrlState]);
	const handleProviderCostProviderChange = useCallback(
		(provider: string) => setUrlState({ provider_cost_provider: provider }),
		[setUrlState],
	);
	const handleProviderTokenProviderChange = useCallback(
		(provider: string) => setUrlState({ provider_token_provider: provider }),
		[setUrlState],
	);
	const handleProviderLatencyProviderChange = useCallback(
		(provider: string) => setUrlState({ provider_latency_provider: provider }),
		[setUrlState],
	);
	const handleProviderThroughputProviderChange = useCallback(
		(provider: string) => setUrlState({ provider_throughput_provider: provider }),
		[setUrlState],
	);

	// Adapter: converts a full LogFilters object to dashboard URL state
	const setFilters = useCallback(
		(newFilters: LogFilters) => {
			// The sidebar/header only manage dimension filters, never the time range: in
			// period mode `newFilters` carries no start/end, so only touch time when an
			// explicit range is actually provided — otherwise we'd clear the active period.
			const hasExplicitTime = !!newFilters.start_time && !!newFilters.end_time;
			const newStartTime = hasExplicitTime ? dateUtils.toUnixTimestamp(new Date(newFilters.start_time!)) : undefined;
			const newEndTime = hasExplicitTime ? dateUtils.toUnixTimestamp(new Date(newFilters.end_time!)) : undefined;
			const timeChanged = hasExplicitTime && (newStartTime !== urlState.start_time || newEndTime !== urlState.end_time);
			setUrlState({
				...(timeChanged && { period: "", start_time: newStartTime, end_time: newEndTime }),
				providers: newFilters.providers || [],
				models: newFilters.models || [],
				selected_key_ids: newFilters.selected_key_ids || [],
				virtual_key_ids: newFilters.virtual_key_ids || [],
				objects: newFilters.objects || [],
				status: newFilters.status || [],
				routing_rule_ids: newFilters.routing_rule_ids || [],
				model_router_ids: newFilters.model_router_ids || [],
				routing_engine_used: newFilters.routing_engine_used || [],
				stop_reasons: newFilters.stop_reasons || [],
				tool_call_names: newFilters.tool_call_names || [],
				cache_hit_types: newFilters.cache_hit_types || [],
				missing_cost_only: newFilters.missing_cost_only ?? false,
				safeguard_classifier_only: newFilters.safeguard_classifier_only ?? false,
				metadata_filters:
					newFilters.metadata_filters && Object.keys(newFilters.metadata_filters).length > 0
						? JSON.stringify(newFilters.metadata_filters)
						: "",
				parent_request_id: newFilters.parent_request_id || "",
				agent_names: newFilters.agent_names || [],
				session_id: newFilters.session_id || "",
				agent_correlation_id: newFilters.agent_correlation_id || "",
				user_ids: newFilters.user_ids || [],
				team_ids: newFilters.team_ids || [],
				customer_ids: newFilters.customer_ids || [],
				business_unit_ids: newFilters.business_unit_ids || [],
				project_ids: newFilters.project_ids || [],
				aliases: newFilters.aliases || [],
				apps: newFilters.apps || [],
				complexity_tiers: newFilters.complexity_tiers || [],
				complexity_mechanisms: newFilters.complexity_mechanisms || [],
				topic_ids: newFilters.topic_ids || [],
			});
		},
		[setUrlState, urlState.start_time, urlState.end_time],
	);

	// A named calendar range follows its current window, not the dates stored when it was picked.
	const calendarRange = useMemo(
		() =>
			calendarWindow && {
				startTime: Math.floor(calendarWindow.startsAt / 1000),
				endTime: Math.floor(Date.now() / 1000),
			},
		[calendarWindow],
	);
	const startTime = calendarRange?.startTime ?? urlState.start_time;
	const endTime = calendarRange?.endTime ?? urlState.end_time;
	const chartStartTime = pdfBounds ? Date.parse(pdfBounds.start_time) / 1000 : startTime;
	const chartEndTime = pdfBounds ? Date.parse(pdfBounds.end_time) / 1000 : endTime;
	const dateRange = useMemo(
		() => ({ from: dateUtils.fromUnixTimestamp(startTime), to: dateUtils.fromUnixTimestamp(endTime) }),
		[startTime, endTime],
	);

	const handlePeriodChange = useCallback(
		(period: string | undefined) => {
			if (!period) return;
			const { from, to } = getRangeForPeriod(period, timezone);
			setUrlState({
				period,
				start_time: Math.floor(from.getTime() / 1000),
				end_time: Math.floor(to.getTime() / 1000),
			});
		},
		[setUrlState, timezone],
	);

	const handleDateRangeChange = useCallback(
		(range: { from?: Date; to?: Date }) => {
			if (!range.from || !range.to) return;
			setUrlState({
				period: "",
				start_time: dateUtils.toUnixTimestamp(range.from),
				end_time: dateUtils.toUnixTimestamp(range.to),
			});
		},
		[setUrlState],
	);

	// PDF export mode
	const dashboardMinHeightRef = useRef<string>("");
	const hiddenTabsRef = useRef<HTMLElement[]>([]);

	const handlePdfExport = useCallback(
		async (scope: ExportTab) => {
			// Enters export mode, force-mounts the scoped tabs and waits for the
			// loaded snapshots to render.
			const { verifySelection } = await handlePreloadData(scope, "pdf");

			// Only an all-tabs export has hidden sections to reveal; a single-tab
			// export captures the section already on screen.
			if (scope === "all") {
				const hiddenTabs = document.querySelectorAll<HTMLElement>('[data-slot="tabs-content"][hidden]');
				hiddenTabsRef.current = Array.from(hiddenTabs);
				for (const tab of hiddenTabs) {
					tab.removeAttribute("hidden");
					tab.style.display = "block";
				}
			}

			const dashboardEl = document.getElementById("dashboard-root");
			if (dashboardEl) {
				dashboardMinHeightRef.current = dashboardEl.style.minHeight;
				dashboardEl.style.minHeight = "0";
			}

			window.dispatchEvent(new Event("resize"));
			await nextFrames();

			verifySelection();
			const tabs = scope === "all" ? DASHBOARD_EXPORT_TABS : DASHBOARD_EXPORT_TABS.filter((t) => t.value === scope);
			const sections = tabs
				.map(({ sectionId, label }) => ({ element: document.getElementById(sectionId), label }))
				.filter((s): s is { element: HTMLElement; label: string } => s.element !== null);
			return { sections, verifySelection };
		},
		[handlePreloadData],
	);

	const handleExportDone = useCallback(() => {
		const dashboardEl = document.getElementById("dashboard-root");
		if (dashboardEl) {
			dashboardEl.style.minHeight = dashboardMinHeightRef.current;
		}

		for (const tab of hiddenTabsRef.current) {
			tab.setAttribute("hidden", "");
			tab.style.display = "";
		}
		hiddenTabsRef.current = [];

		setPendingExport(null);
	}, []);

	// The MCP sidebar writes its own scope; LLM-only selections remain when returning to an LLM tab.
	const setMcpFilters = useCallback((next: MCPToolLogFilters) => {
		setUrlState({
			status: next.status ?? [],
			virtual_key_ids: next.virtual_key_ids ?? [],
			agent_names: next.agent_names ?? [],
			session_id: next.session_id ?? "",
			agent_correlation_id: next.agent_correlation_id ?? "",
			user_ids: next.user_ids ?? [],
			team_ids: next.team_ids ?? [],
			customer_ids: next.customer_ids ?? [],
			business_unit_ids: next.business_unit_ids ?? [],
			project_ids: next.project_ids ?? [],
			apps: next.apps ?? [],
			mcp_tool_names: next.tool_names?.[0] ?? "",
			mcp_server_labels: next.server_labels?.[0] ?? "",
		});
	}, [setUrlState]);

	const activeTab = (urlState.tab || "overview") as DashboardTab;
	const exportMountProps = (tab: DashboardTab) => exportingAll
		? { forceMount: true as const, ...(tab !== activeTab ? { hidden: true } : {}) }
		: {};
	const { data: mcpFilterData } = useGetMCPAvailableFilterDataQuery(
		{ dimensions: ["tool_names", "server_labels"] },
		{ skip: activeTab !== "mcp" },
	);

	return (
		<div
			id="dashboard-root"
			className="no-padding-parent no-border-parent bg-background flex h-[calc(var(--app-content-viewport)_-_var(--app-bottom-padding))] w-full gap-3"
		>
			{/* Sidebar Filters */}
			{activeTab === "mcp" ? (
				<MCPFilterSidebar filters={mcpFilters} onFiltersChange={setMcpFilters} mode="dashboard" />
			) : (
				<LogsFilterSidebar filters={filters} onFiltersChange={setFilters} />
			)}

			{/* Main Content */}
			<ScrollArea className="bg-card flex min-w-0 flex-1 flex-col gap-4 rounded-md border" viewportClassName="no-table">
				<div className="p-4">
					{/* Tabs */}
					<Tabs value={activeTab} onValueChange={handleTabChange}>
						<div className="mb-2 flex flex-col gap-2 lg:flex-row lg:items-center">
							{/* min-w-0 keeps the tab strip from pushing the filters off the row —
							    there are eleven tabs. TabsList collapses whatever does not fit
							    into its own dropdown, so no horizontal scrolling is needed. */}
							<div className="max-w-full min-w-0 flex-1">
								{/* Stays w-max: TabsTrigger is flex-1, so a full-width list would
								    stretch every tab across the row. */}
								<TabsList className="w-max min-w-max">
									<TabsTrigger className="shrink-0" value="overview" data-testid="dashboard-tab-overview">
										{t("dashboard.tabs.overview")}
									</TabsTrigger>
									<TabsTrigger className="shrink-0" value="provider-usage" data-testid="dashboard-tab-provider-usage">
										{t("dashboard.tabs.providerUsage")}
									</TabsTrigger>
									<TabsTrigger className="shrink-0" value="rankings" data-testid="dashboard-tab-rankings">
										{t("dashboard.tabs.modelRankings")}
									</TabsTrigger>
									<TabsTrigger className="shrink-0" value="mcp" data-testid="dashboard-tab-mcp">
										{t("dashboard.tabs.mcpUsage")}
									</TabsTrigger>
									<TabsTrigger className="shrink-0" value="team-rankings" data-testid="dashboard-tab-team-rankings">
										{t("dashboard.tabs.teamRankings")}
									</TabsTrigger>
									<TabsTrigger className="shrink-0" value="user-rankings" data-testid="dashboard-tab-user-rankings">
										{t("dashboard.tabs.userRankings")}
									</TabsTrigger>
									<TabsTrigger className="shrink-0" value="virtual-key-rankings" data-testid="dashboard-tab-virtual-key-rankings">
										{t("dashboard.tabs.virtualKeyRankings")}
									</TabsTrigger>
									<TabsTrigger className="shrink-0" value="customer-rankings" data-testid="dashboard-tab-customer-rankings">
										{t("dashboard.tabs.customerRankings")}
									</TabsTrigger>
									<TabsTrigger className="shrink-0" value="bu-rankings" data-testid="dashboard-tab-bu-rankings">
										{t("dashboard.tabs.buRankings")}
									</TabsTrigger>
									<TabsTrigger className="shrink-0" value="project-rankings" data-testid="dashboard-tab-project-rankings">
										{t("dashboard.tabs.projectRankings")}
									</TabsTrigger>
									<TabsTrigger value="app-rankings" data-testid="dashboard-tab-app-rankings">
										{t("dashboard.tabs.appRankings")}
									</TabsTrigger>
								</TabsList>
							</div>
							<div className="flex shrink-0 flex-wrap items-center gap-2 lg:ml-auto">
								<ExportPopover
									activeTab={activeTab}
									onCsvExport={handleCsvExport}
									onPdfExport={handlePdfExport}
									onExportDone={handleExportDone}
								/>
								{activeTab === "mcp" && mcpFilterData && (
									<div className="flex w-full flex-wrap items-center gap-1 sm:w-auto">
										{(mcpFilterData.tool_names?.length ?? 0) > 0 && (
											<ModelFilterSelect
												models={mcpFilterData.tool_names ?? []}
												selectedModel={selectedMcpToolNames.length === 1 ? selectedMcpToolNames[0] : "all"}
												onModelChange={(value) => {
													if (value === "all") {
														setUrlState({ mcp_tool_names: "" });
													} else {
														setUrlState({ mcp_tool_names: value });
													}
												}}
												placeholder={t("labels.allTools")}
												data-testid="dashboard-mcp-tool-filter"
											/>
										)}
										{(mcpFilterData.server_labels?.length ?? 0) > 0 && (
											<ModelFilterSelect
												models={mcpFilterData.server_labels ?? []}
												selectedModel={selectedMcpServerLabels.length === 1 ? selectedMcpServerLabels[0] : "all"}
												onModelChange={(value) => {
													if (value === "all") {
														setUrlState({ mcp_server_labels: "" });
													} else {
														setUrlState({ mcp_server_labels: value });
													}
												}}
												placeholder={t("labels.allServers")}
												data-testid="dashboard-mcp-server-filter"
											/>
										)}
									</div>
								)}
								<DateTimePickerWithRange
									dateTime={dateRange}
									onDateTimeUpdate={handleDateRangeChange}
									preDefinedPeriods={TIME_PERIODS}
									predefinedPeriod={urlState.period || undefined}
									onPredefinedPeriodChange={handlePeriodChange}
									triggerTestId="dashboard-filter-daterange"
									className="flex-1 lg:flex-none"
									buttonClassName="w-full lg:w-auto"
									popupAlignment="end"
									showTimezone
									timezone={timezone}
									onTimezoneChange={setTimezone}
								/>
							</div>
						</div>
						{/* Overview Tab */}
						<TabsContent value="overview" key={"overview:" + dataKey} {...exportMountProps("overview")}>
							<div id="dashboard-section-overview">
								<DeferDashboardPlots.Provider value={!pdfDataFor("overview")}>
									<OverviewTabView
										ref={overviewRef}
										filters={llmQueryFilters}
										pdfData={pdfDataFor("overview")}
										active={activeTab === "overview"}
										startTime={chartStartTime}
										endTime={chartEndTime}
										volumeChartType={toChartType(urlState.volume_chart)}
										tokenChartType={toChartType(urlState.token_chart)}
										costChartType={toChartType(urlState.cost_chart)}
										modelChartType={toChartType(urlState.model_chart)}
										latencyChartType={toChartType(urlState.latency_chart)}
										overheadChartType={toChartType(urlState.overhead_chart)}
										throughputChartType={toChartType(urlState.throughput_chart)}
										costModel={urlState.cost_model}
										usageModel={urlState.usage_model}
										onVolumeChartToggle={handleVolumeChartToggle}
										onTokenChartToggle={handleTokenChartToggle}
										onCostChartToggle={handleCostChartToggle}
										onModelChartToggle={handleModelChartToggle}
										onLatencyChartToggle={handleLatencyChartToggle}
										onOverheadChartToggle={handleOverheadChartToggle}
										onThroughputChartToggle={handleThroughputChartToggle}
										onCostModelChange={handleCostModelChange}
										onUsageModelChange={handleUsageModelChange}
									/>
								</DeferDashboardPlots.Provider>
							</div>
						</TabsContent>

						{/* Provider Usage Tab */}
						<TabsContent value="provider-usage" key={"provider-usage:" + dataKey} {...exportMountProps("provider-usage")}>
							<div id="dashboard-section-provider-usage">
								<ProviderUsageTabView
									ref={providerRef}
									filters={llmQueryFilters}
									pdfData={pdfDataFor("provider-usage")}
									active={activeTab === "provider-usage"}
									startTime={chartStartTime}
									endTime={chartEndTime}
									providerCostChartType={toChartType(urlState.provider_cost_chart)}
									providerTokenChartType={toChartType(urlState.provider_token_chart)}
									providerLatencyChartType={toChartType(urlState.provider_latency_chart)}
									providerThroughputChartType={toChartType(urlState.provider_throughput_chart)}
									providerCostProvider={urlState.provider_cost_provider}
									providerTokenProvider={urlState.provider_token_provider}
									providerLatencyProvider={urlState.provider_latency_provider}
									providerThroughputProvider={urlState.provider_throughput_provider}
									onProviderCostChartToggle={handleProviderCostChartToggle}
									onProviderTokenChartToggle={handleProviderTokenChartToggle}
									onProviderLatencyChartToggle={handleProviderLatencyChartToggle}
									onProviderThroughputChartToggle={handleProviderThroughputChartToggle}
									onProviderCostProviderChange={handleProviderCostProviderChange}
									onProviderTokenProviderChange={handleProviderTokenProviderChange}
									onProviderLatencyProviderChange={handleProviderLatencyProviderChange}
									onProviderThroughputProviderChange={handleProviderThroughputProviderChange}
								/>
							</div>
						</TabsContent>

						{/* Model Rankings Tab */}
						<TabsContent value="rankings" key={"rankings:" + rankingKey} {...exportMountProps("rankings")}>
							<div id="dashboard-section-rankings">
								<ModelRankingsTabView
									ref={modelRankingsRef}
									filters={llmQueryFilters}
									active={activeTab === "rankings"}
									startTime={chartStartTime}
									endTime={chartEndTime}
									pdfData={pdfDataFor("rankings")}
									groupBy={urlState.model_group_by === "model" ? "model" : "model_provider"}
									onGroupByChange={handleModelGroupByChange}
								/>
							</div>
						</TabsContent>

						{/* MCP Tab */}
						<TabsContent value="mcp" key={"mcp:" + mcpKey} {...exportMountProps("mcp")}>
							<div id="dashboard-section-mcp">
								<MCPTabView
									ref={mcpRef}
									filters={mcpQueryFilters}
									pdfData={pdfDataFor("mcp")}
									active={activeTab === "mcp"}
									startTime={chartStartTime}
									endTime={chartEndTime}
									mcpVolumeChartType={toChartType(urlState.mcp_volume_chart)}
									mcpCostChartType={toChartType(urlState.mcp_cost_chart)}
									onMcpVolumeChartToggle={handleMcpVolumeChartToggle}
									onMcpCostChartToggle={handleMcpCostChartToggle}
								/>
							</div>
						</TabsContent>

						{/* Team Rankings Tab */}
						<TabsContent value="team-rankings" key={"team-rankings:" + dataKey} {...exportMountProps("team-rankings")}>
							<div id="dashboard-section-team-rankings">
								<DimensionRankingsTabView
									ref={teamRankingsRef}
									filters={llmQueryFilters}
									active={activeTab === "team-rankings"}
									dimension="team"
									dimensionLabel={t("labels.team")}
									testIdPrefix="dashboard-team-rankings"
									dataKey="teamRankingsData"
									pdfRankings={pdfDataFor("team-rankings")?.teamRankingsData}
								/>
							</div>
						</TabsContent>

						{/* Customer Rankings Tab */}
						<TabsContent value="customer-rankings" key={"customer-rankings:" + dataKey} {...exportMountProps("customer-rankings")}>
							<div id="dashboard-section-customer-rankings">
								<DimensionRankingsTabView
									ref={customerRankingsRef}
									filters={llmQueryFilters}
									active={activeTab === "customer-rankings"}
									dimension="customer"
									dimensionLabel={t("labels.customer")}
									testIdPrefix="dashboard-customer-rankings"
									dataKey="customerRankingsData"
									pdfRankings={pdfDataFor("customer-rankings")?.customerRankingsData}
								/>
							</div>
						</TabsContent>

						{/* Business Unit Rankings Tab */}
						<TabsContent value="bu-rankings" key={"bu-rankings:" + dataKey} {...exportMountProps("bu-rankings")}>
							<div id="dashboard-section-bu-rankings">
								<DimensionRankingsTabView
									ref={buRankingsRef}
									filters={llmQueryFilters}
									active={activeTab === "bu-rankings"}
									dimension="business_unit"
									dimensionLabel={t("labels.businessUnit")}
									testIdPrefix="dashboard-bu-rankings"
									dataKey="buRankingsData"
									pdfRankings={pdfDataFor("bu-rankings")?.buRankingsData}
								/>
							</div>
						</TabsContent>

						{/* Project Rankings Tab */}
						<TabsContent value="project-rankings" key={"project-rankings:" + dataKey} {...exportMountProps("project-rankings")}>
							<div id="dashboard-section-project-rankings">
								<DimensionRankingsTabView
									ref={projectRankingsRef}
									filters={llmQueryFilters}
									active={activeTab === "project-rankings"}
									dimension="project"
									dimensionLabel={t("labels.project")}
									testIdPrefix="dashboard-project-rankings"
									dataKey="projectRankingsData"
									pdfRankings={pdfDataFor("project-rankings")?.projectRankingsData}
								/>
							</div>
						</TabsContent>

						{/* User Rankings Tab */}
						<TabsContent value="user-rankings" key={"user-rankings:" + dataKey} {...exportMountProps("user-rankings")}>
							<div id="dashboard-section-user-rankings">
								<DimensionRankingsTabView
									ref={userRankingsRef}
									filters={llmQueryFilters}
									active={activeTab === "user-rankings"}
									dimension="user"
									dimensionLabel={t("labels.user")}
									testIdPrefix="dashboard-user-rankings"
									dataKey="userRankingsData"
									pdfRankings={pdfDataFor("user-rankings")?.userRankingsData}
								/>
							</div>
						</TabsContent>

						{/* Virtual Key Rankings Tab */}
						<TabsContent value="virtual-key-rankings" key={"virtual-key-rankings:" + dataKey} {...exportMountProps("virtual-key-rankings")}>
							<div id="dashboard-section-virtual-key-rankings">
								<DimensionRankingsTabView
									ref={virtualKeyRankingsRef}
									filters={llmQueryFilters}
									active={activeTab === "virtual-key-rankings"}
									dimension="virtual_key"
									dimensionLabel={t("labels.virtualKey")}
									testIdPrefix="dashboard-virtual-key-rankings"
									dataKey="virtualKeyRankingsData"
									pdfRankings={pdfDataFor("virtual-key-rankings")?.virtualKeyRankingsData}
								/>
							</div>
						</TabsContent>
						{/* App Rankings Tab */}
						<TabsContent value="app-rankings" key={"app-rankings:" + dataKey} {...exportMountProps("app-rankings")}>
							<div id="dashboard-section-app-rankings">
								<DimensionRankingsTabView
									ref={appRankingsRef}
									filters={llmQueryFilters}
									active={activeTab === "app-rankings"}
									dimension="app"
									dimensionLabel={t("labels.app")}
									testIdPrefix="dashboard-app-rankings"
									dataKey="appRankingsData"
									pdfRankings={pdfDataFor("app-rankings")?.appRankingsData}
								/>
							</div>
						</TabsContent>
					</Tabs>
				</div>
			</ScrollArea>
		</div>
	);
}