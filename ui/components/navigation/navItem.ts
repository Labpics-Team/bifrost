// Kept free of store and component imports so pure helpers and their tests can use it.
import { parseAsMcpTeamIds, parseAsSafeArrayOf } from "@/lib/queryParamsParser";

// One entry in the workspace navigation, shared by the sidebar and the command palette.
export interface NavItem {
	id: string;
	title: string;
	url: string;
	icon: React.ComponentType<{ className?: string }>;
	description?: string;
	isAllowed?: boolean;
	hasAccess: boolean;
	subItems?: NavItem[];
	tag?: string;
	new?: boolean;
	isExternal?: boolean;
	queryParam?: string; // Optional: for tab-based subitems (e.g., "client-settings")
	testId?: string; // Optional: pin the data-testid slug across a rename (else derived from title)
	enterpriseOnly?: boolean; // OSS renders an enterprise upsell here; the command palette hides it outside enterprise
}

export const getNavItemHref = (item: Pick<NavItem, "url" | "queryParam">) => {
	return item.queryParam ? `${item.url}?tab=${item.queryParam}` : item.url;
};

// These views share a time range through the sidebar and command palette.
const TimeFilterPages = new Set([
	"/workspace/dashboard",
	"/workspace/logs",
	"/workspace/mcp-logs",
	"/workspace/agent-logs",
	"/workspace/relay-logs",
]);

export const preserveNavigationFilters = (baseHref: string, subItemUrl: string, pathname: string, search: string): string => {
	if (!TimeFilterPages.has(subItemUrl) || !TimeFilterPages.has(pathname)) return baseHref;

	const currentParams = new URLSearchParams(search);
	const startTime = currentParams.get("start_time");
	const endTime = currentParams.get("end_time");
	const period = currentParams.get("period");
	const hasTimeRange = (startTime && endTime) || period;
	// Opening MCP rows from Dashboard keeps its Team scope even without an explicit time range.
	const dashboardTeamParam =
		pathname === "/workspace/dashboard" && subItemUrl === "/workspace/mcp-logs" ? currentParams.get("team_ids") : null;
	const teamIds = dashboardTeamParam ? parseAsSafeArrayOf.parse(dashboardTeamParam) : null;
	if (!hasTimeRange && !teamIds?.length) return baseHref;

	const params = new URLSearchParams();
	if (hasTimeRange) {
		if (startTime) params.set("start_time", startTime);
		if (endTime) params.set("end_time", endTime);
		if (period) params.set("period", period);
	}
	if (teamIds?.length) params.set("team_ids", parseAsMcpTeamIds.serialize(teamIds));

	const sep = baseHref.includes("?") ? "&" : "?";
	return `${baseHref}${sep}${params.toString()}`;
};