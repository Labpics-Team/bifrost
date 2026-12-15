import PageTitle, { PageTagBadge, type PageTagTone } from "@/components/pageTitle";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { ProviderSelector } from "@/components/ui/providerSelector";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { type ProviderIconType, RenderProviderIcon } from "@/lib/constants/icons";
import { getProviderLabel } from "@/lib/constants/logs";
import { useLocale } from "@/lib/i18n/useLocale";
import { parseAsSafeArrayOf, parseAsSafeString } from "@/lib/queryParamsParser";
import { useGetAdaptiveRoutingStatusQuery } from "@/lib/store/apis/adaptiveRoutingApi";
import { type AdaptiveRouteStatus, ROUTE_STATES, type RouteState } from "@/lib/types/adaptiveRouting";
import { withBasePath } from "@/lib/utils/basePath";
import { Link } from "@tanstack/react-router";
import { Activity, ChevronDown, ChevronLeft, ChevronRight, FileText, PanelRightOpen, RefreshCw, Settings2 } from "lucide-react";
import { createSerializer, parseAsBoolean, parseAsStringLiteral, useQueryStates } from "nuqs";
import { useEffect, useId, useMemo, useState } from "react";
import { useTranslation } from "react-i18next";
import { AdaptiveIncidentHistory, historyRanges } from "./adaptiveIncidentHistory";
import { IncidentDetail } from "./incidentDetail";
import { IncidentCause } from "./incidentDisplay";
import { HeldKeys, ReleaseHoldButton } from "./releaseHoldButton";
import { RoutingQueryState } from "./routingQueryState";

const stateTones: Record<RouteState, PageTagTone> = {
	unknown: "neutral",
	healthy: "success",
	degraded: "warning",
	held: "warning",
	failed: "danger",
	recovering: "info",
};
const groupStates = ["failed", "held", "recovering", "degraded", "healthy", "unknown"] as const satisfies readonly RouteState[];
const livePageSize = 25;
const emptyRoutes: AdaptiveRouteStatus[] = [];
const encodeLogFilters = createSerializer({
	providers: parseAsSafeArrayOf,
	models: parseAsSafeArrayOf,
	selected_key_ids: parseAsSafeArrayOf,
});

function logsHref(row: AdaptiveRouteStatus) {
	return withBasePath(
		encodeLogFilters("/workspace/logs", {
			providers: [row.provider],
			models: row.model ? [row.model] : [],
			selected_key_ids: row.key_id ? [row.key_id] : [],
		}),
	);
}

function RouteKey({
	row,
	now,
	openIncident,
	openHolds,
}: {
	row: AdaptiveRouteStatus;
	now: number;
	openHolds: () => void;
	openIncident: (id: string) => void;
}) {
	const { t } = useTranslation("observability");
	const locale = useLocale();
	const observed = row.samples > 0;
	const label = row.key_name || row.key_id || t("adaptiveRouting.keyless");
	const dueAt = row.hold_until ? Date.parse(row.hold_until) : NaN;
	const isHeld = row.state === "held";
	const status = row.check_in_progress
		? t("adaptiveRouting.checking")
		: row.state === "unknown"
			? t("adaptiveRouting.unobserved")
			: t(`adaptiveRouting.states.${row.state}`);
	const hold =
		!isHeld || row.check_in_progress || !Number.isFinite(dueAt)
			? undefined
			: dueAt <= now
				? t("adaptiveRouting.checkEligible")
				: t("adaptiveRouting.checkAfter", { time: new Date(dueAt).toLocaleString(locale) });
	const number = (value: number, maximumFractionDigits = 0) => value.toLocaleString(locale, { maximumFractionDigits });
	const missing = t("labels.nA");
	const metrics = [
		["score", observed ? number(row.score, 1) : missing],
		["errorRate", observed ? row.error_rate.toLocaleString(locale, { style: "percent", maximumFractionDigits: 1 }) : missing],
		["firstResponse", observed && row.latency_ms > 0 ? t("adaptiveRouting.milliseconds", { value: number(row.latency_ms) }) : missing],
		["inflight", number(row.inflight)],
		["samples", number(row.samples)],
		["lastSeen", row.last_seen && !row.last_seen.startsWith("0001-") ? new Date(row.last_seen).toLocaleString(locale) : missing],
	] as const;

	return (
		<li
			className="grid min-w-0 grid-cols-[minmax(0,1fr)_auto] items-start gap-x-3 gap-y-2 py-2 lg:grid-cols-[minmax(0,1.15fr)_minmax(0,2.4fr)_11rem] lg:items-center"
			data-testid="adaptive-routing-key"
		>
			<div className="min-w-0">
				<div className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1">
					<span className="truncate text-sm font-medium" title={row.key_id || undefined}>
						{label}
					</span>
					{isHeld ? (
						<button
							type="button"
							className="text-destructive cursor-pointer text-xs underline-offset-2 hover:underline"
							onClick={openHolds}
						>
							{status}
							{!row.check_in_progress &&
								dueAt > now &&
								` · ${new Intl.NumberFormat(locale, { style: "unit", unit: "second", unitDisplay: "short" }).format(Math.ceil((dueAt - now) / 1000))}`}
						</button>
					) : (
						<PageTagBadge tag={{ label: status, tone: row.check_in_progress ? "info" : stateTones[row.state] }} />
					)}
				</div>
				{(row.failure_class || hold) && (
					<div className="text-muted-foreground mt-1 flex flex-wrap gap-x-2 text-xs">
						{row.failure_class && (
							<span>
								<IncidentCause cause={row.failure_class} />
							</span>
						)}
						{hold && <span>{hold}</span>}
					</div>
				)}
			</div>
			<div className="col-start-2 row-start-1 flex items-center justify-end gap-0.5 lg:col-start-3">
				{isHeld && row.condition_id && <ReleaseHoldButton conditionId={row.condition_id} modelScoped={row.hold_scope === "key_model"} />}
				{row.incident_id && (
					<Button
						type="button"
						variant="ghost"
						size="icon"
						className="size-8"
						aria-label={t("adaptiveRouting.incidentDetails")}
						title={t("adaptiveRouting.incidentDetails")}
						onClick={() => openIncident(row.incident_id!)}
					>
						<PanelRightOpen className="size-4" />
					</Button>
				)}
				<Button asChild variant="ghost" size="icon" className="size-8">
					<a href={logsHref(row)} aria-label={t("adaptiveRouting.viewLogs")} title={t("adaptiveRouting.viewLogs")}>
						<FileText className="size-4" />
					</a>
				</Button>
			</div>
			<dl className="col-span-2 grid grid-cols-3 gap-x-3 gap-y-2 text-xs lg:col-span-1 lg:col-start-2 lg:row-start-1 lg:grid-cols-[repeat(5,minmax(0,1fr))_minmax(0,1.65fr)]">
				{metrics.map(([id, value]) => (
					<div key={id} className="min-w-0">
						<dt className="text-muted-foreground leading-snug">{t(`adaptiveRouting.${id}`)}</dt>
						<dd className="mt-0.5 font-medium break-words tabular-nums">{value}</dd>
					</div>
				))}
			</dl>
		</li>
	);
}

function RouteGroup({
	rows,
	expanded,
	now,
	toggle,
	openHolds,
	openIncident,
}: {
	rows: AdaptiveRouteStatus[];
	expanded: boolean;
	now: number;
	toggle: () => void;
	openHolds: () => void;
	openIncident: (id: string) => void;
}) {
	const { t } = useTranslation("observability");
	const locale = useLocale();
	const region = useId();
	const first = rows[0];
	const states = new Map<RouteState, number>();
	for (const row of rows) states.set(row.state, (states.get(row.state) ?? 0) + 1);
	const keyed = rows.filter((row) => row.key_id).length;
	return (
		<li>
			<div className="flex items-center">
				<button
					type="button"
					aria-expanded={expanded}
					aria-controls={region}
					onClick={toggle}
					data-testid="adaptive-routing-group"
					className="hover:bg-muted/35 focus-visible:ring-ring grid w-full min-w-0 grid-cols-[auto_minmax(0,1fr)] items-start gap-x-2 gap-y-1 p-3 text-left focus-visible:ring-2 focus-visible:outline-none focus-visible:ring-inset sm:grid-cols-[auto_minmax(0,1fr)_auto] sm:items-center"
				>
					{expanded ? (
						<ChevronDown className="text-muted-foreground mt-0.5 size-4 sm:mt-0" />
					) : (
						<ChevronRight className="text-muted-foreground mt-0.5 size-4 sm:mt-0" />
					)}
					<span className="grid min-w-0 gap-y-0.5 text-sm sm:flex sm:flex-wrap sm:items-baseline sm:gap-x-2">
						<span className="flex min-w-0 items-center gap-1.5 font-medium" title={first.provider}>
							<RenderProviderIcon provider={first.provider as ProviderIconType} size="xs" className="size-4 shrink-0" />
							<span className="truncate">{getProviderLabel(first.provider)}</span>
						</span>
						<span className="text-muted-foreground truncate" title={first.model || undefined}>
							{first.model || t("labels.allModels")}
						</span>
					</span>
					<span className="col-start-2 flex flex-wrap items-center gap-1.5 sm:col-start-3 sm:justify-end">
						{keyed > 0 && (
							<span className="text-muted-foreground me-1 text-xs">
								{t("adaptiveRouting.observedKeyCount", { formatted: keyed.toLocaleString(locale) })}
							</span>
						)}
						{groupStates.flatMap((state) => {
							const count = state !== "held" && states.get(state);
							return count
								? [
										<PageTagBadge
											key={state}
											tag={{
												label: `${count.toLocaleString(locale)} ${state === "unknown" ? t("adaptiveRouting.unobserved") : t(`adaptiveRouting.states.${state}`)}`,
												tone: stateTones[state],
											}}
										/>,
									]
								: [];
						})}
					</span>
				</button>
				{states.has("held") && (
					<button
						type="button"
						onClick={openHolds}
						className="text-destructive me-3 shrink-0 cursor-pointer text-xs font-medium underline-offset-2 hover:underline"
					>
						{t("adaptiveRouting.heldKeys")} · {states.get("held")}
					</button>
				)}
			</div>
			<ul id={region} hidden={!expanded} className="bg-muted/20 divide-y border-t px-3 ps-6 sm:ps-9">
				{expanded && rows.map((row) => <RouteKey key={row.key_id} row={row} now={now} openHolds={openHolds} openIncident={openIncident} />)}
			</ul>
		</li>
	);
}

export default function AdaptiveRoutingView() {
	const { t } = useTranslation("observability");
	const { t: shell } = useTranslation("shell");
	const locale = useLocale();
	const [filters, setFilters] = useQueryStates({
		q: parseAsSafeString.withDefault(""),
		provider: parseAsSafeString.withDefault(""),
		state: parseAsStringLiteral(["all", ...ROUTE_STATES]).withDefault("all"),
		live: parseAsBoolean.withDefault(true),
		range: parseAsStringLiteral(historyRanges).withDefault("24h"),
		incident: parseAsSafeString.withDefault(""),
	});
	const [loadedAt] = useState(Date.now);
	const [historyAnchor, setHistoryAnchor] = useState(loadedAt);
	const [routePage, setRoutePage] = useState(0);
	const [showHolds, setShowHolds] = useState(false);
	const [expanded, setExpanded] = useState<Set<string>>(() => new Set());
	const [incidentTrigger, setIncidentTrigger] = useState<HTMLElement | null>(null);
	const status = useGetAdaptiveRoutingStatusQuery(undefined, {
		pollingInterval: filters.live ? 60_000 : 0,
		skipPollingIfUnfocused: true,
	});

	const now = Math.max(loadedAt, status.fulfilledTimeStamp ?? loadedAt);
	useEffect(() => {
		if (!filters.live) return;
		// New incidents appear independently of status updates, whose sample is used to move the window gently.
		setHistoryAnchor((anchor) => (now - anchor >= 60_000 ? now : anchor));
	}, [filters.live, now]);

	const routes = status.data?.routes ?? emptyRoutes;
	const providers = useMemo(() => [...new Set(routes.map((row) => row.provider))], [routes]);
	const groups = useMemo(() => {
		const search = filters.q.trim().toLocaleLowerCase(locale);
		const grouped = new Map<string, AdaptiveRouteStatus[]>();
		for (const row of routes) {
			if (filters.provider && row.provider !== filters.provider) continue;
			if (filters.state !== "all" && filters.state !== row.state) continue;
			if (
				search &&
				![row.provider, getProviderLabel(row.provider), row.model, row.key_name, row.key_id].some((value) =>
					value.toLocaleLowerCase(locale).includes(search),
				)
			)
				continue;
			const id = JSON.stringify([row.provider, row.model]);
			const group = grouped.get(id);
			if (group) group.push(row);
			else grouped.set(id, [row]);
		}
		return [...grouped.entries()].sort(
			([, [left]], [, [right]]) =>
				getProviderLabel(left.provider).localeCompare(getProviderLabel(right.provider), locale) ||
				left.model.localeCompare(right.model, locale),
		);
	}, [routes, filters.provider, filters.state, filters.q, locale]);
	const lastPage = Math.max(0, Math.ceil(groups.length / livePageSize) - 1);
	const pageIndex = Math.min(routePage, lastPage);
	useEffect(() => {
		setRoutePage((page) => Math.min(page, lastPage));
	}, [lastPage]);
	const canFilter = routes.length > 0 || Boolean(filters.q || filters.provider || filters.state !== "all");

	function refresh() {
		setHistoryAnchor(Date.now());
		void status.refetch();
	}

	function openIncident(id: string) {
		setIncidentTrigger(document.activeElement instanceof HTMLElement ? document.activeElement : null);
		void setFilters({ incident: id });
	}
	function closeIncident() {
		void setFilters({ incident: "" });
	}

	function routeFilter(value: { q?: string; provider?: string; state?: typeof filters.state }) {
		setRoutePage(0);
		void setFilters(value);
	}

	return (
		<div className="no-padding-parent flex min-w-0 flex-1 flex-col gap-5 p-4">
			<div className="flex flex-wrap items-center gap-2 md:contents [&>[data-testid=page-tags-mobile]]:mb-0">
				<h1 className="text-base font-semibold md:hidden">{shell("nav.adaptiveRouting")}</h1>
				<PageTitle
					title={shell("nav.adaptiveRouting")}
					tags={
						status.data
							? [
									{
										label: t(status.data.enabled ? "adaptiveRouting.configured" : "adaptiveRouting.unconfigured"),
										tone: status.data.enabled ? "success" : "neutral",
									},
								]
							: []
					}
				>
					{t("adaptiveRouting.healthHelp")}
				</PageTitle>
			</div>
			<div className="flex flex-wrap items-center justify-between gap-2">
				<Button variant="outline" size="sm" asChild>
					<Link to="/workspace/adaptive-routing/settings">
						<Settings2 className="size-4" />
						{shell("nav.adaptiveRoutingSettings")}
					</Link>
				</Button>
				<div className="ms-auto flex flex-wrap items-center gap-2">
					<Button variant="outline" size="sm" onClick={() => setShowHolds(true)} data-testid="adaptive-open-holds">
						{t("adaptiveRouting.heldKeys")} · {new Set(routes.map((row) => row.condition_id).filter(Boolean)).size}
					</Button>
					{showHolds && <HeldKeys routes={routes} now={now} close={() => setShowHolds(false)} />}
					<Button variant="outline" size="sm" onClick={refresh} disabled={status.isFetching}>
						<RefreshCw className="size-4" />
						{t("labels.refresh")}
					</Button>
					<Button
						type="button"
						variant={filters.live ? "default" : "outline"}
						size="sm"
						aria-pressed={filters.live}
						onClick={() => void setFilters({ live: !filters.live })}
					>
						<Activity className="size-4" />
						{t("labels.live")}
					</Button>
				</div>
			</div>

			<RoutingQueryState loading={status.isLoading} error={status.error} retry={refresh} />
			{status.data?.persistence && !status.data.persistence.healthy && (
				<Alert variant="destructive">
					<AlertDescription>{t("adaptiveRouting.persistenceFailed")}</AlertDescription>
				</Alert>
			)}
			{status.data && !status.data.enabled && (
				<Alert>
					<AlertDescription>{t("adaptiveRouting.unconfiguredHelp")}</AlertDescription>
				</Alert>
			)}

			{status.data && (
				<AdaptiveIncidentHistory
					anchor={historyAnchor}
					range={filters.range}
					live={filters.live}
					setRange={(range) => {
						setHistoryAnchor(Date.now());
						void setFilters({ range });
					}}
					openIncident={openIncident}
				/>
			)}

			{status.data && (
				<section className="min-w-0 space-y-2" aria-labelledby="adaptive-routing-live-heading">
					<h2 id="adaptive-routing-live-heading" className="text-sm font-semibold">
						{t("adaptiveRouting.routeHealth")}
					</h2>
					{canFilter && (
						<div className="grid grid-cols-2 gap-2 sm:flex">
							<Input
								value={filters.q}
								onChange={(event) => routeFilter({ q: event.target.value })}
								placeholder={t("adaptiveRouting.search")}
								aria-label={t("adaptiveRouting.search")}
								className="col-span-2 min-w-0 sm:flex-1"
								data-testid="adaptive-routing-search"
							/>
							<ProviderSelector
								source="values"
								values={providers}
								value={filters.provider}
								onChange={(provider: string) => routeFilter({ provider })}
								allOption={{ value: "", label: t("labels.allProviders") }}
								placeholder={t("labels.allProviders")}
								ariaLabel={t("labels.provider")}
								className="min-w-0 sm:w-40"
							/>
							<Select value={filters.state} onValueChange={(state) => routeFilter({ state: state as typeof filters.state })}>
								<SelectTrigger className="w-full min-w-0 sm:w-36" aria-label={t("adaptiveRouting.state")}>
									<SelectValue />
								</SelectTrigger>
								<SelectContent>
									<SelectItem value="all">{t("adaptiveRouting.allStates")}</SelectItem>
									{ROUTE_STATES.map((state) => (
										<SelectItem key={state} value={state}>
											{t(`adaptiveRouting.states.${state}`)}
										</SelectItem>
									))}
								</SelectContent>
							</Select>
						</div>
					)}
					<div className="min-w-0 overflow-hidden rounded-md border" data-testid="adaptive-routing-table">
						{groups.length > 0 ? (
							<ul className="divide-y">
								{groups.slice(pageIndex * livePageSize, (pageIndex + 1) * livePageSize).map(([id, rows]) => (
									<RouteGroup
										key={id}
										rows={rows}
										expanded={expanded.has(id)}
										openHolds={() => setShowHolds(true)}
										toggle={() =>
											setExpanded((previous) => {
												const next = new Set(previous);
												if (next.has(id)) next.delete(id);
												else next.add(id);
												return next;
											})
										}
										now={now}
										openIncident={openIncident}
									/>
								))}
							</ul>
						) : (
							<p className="text-muted-foreground px-3 py-4 text-sm">
								{t(routes.length ? "adaptiveRouting.noMatches" : "adaptiveRouting.noRoutes")}
							</p>
						)}
					</div>
					{groups.length > 0 && (
						<div className="flex flex-wrap items-center justify-between gap-2 text-sm">
							<span className="text-muted-foreground">
								{t("adaptiveRouting.entries", { count: groups.length, formatted: groups.length.toLocaleString(locale) })}
							</span>
							<div className="flex items-center gap-2">
								<Button
									variant="outline"
									size="icon"
									className="size-8"
									aria-label={t("labels.previousPage")}
									disabled={pageIndex === 0}
									onClick={() => setRoutePage(pageIndex - 1)}
								>
									<ChevronLeft />
								</Button>
								<span className="tabular-nums">
									{t("adaptiveRouting.page", {
										current: (pageIndex + 1).toLocaleString(locale),
										total: (lastPage + 1).toLocaleString(locale),
									})}
								</span>
								<Button
									variant="outline"
									size="icon"
									className="size-8"
									aria-label={t("labels.nextPage")}
									disabled={pageIndex === lastPage}
									onClick={() => setRoutePage(pageIndex + 1)}
								>
									<ChevronRight />
								</Button>
							</div>
						</div>
					)}
				</section>
			)}
			{filters.incident && (
				<IncidentDetail
					key={filters.incident}
					id={filters.incident}
					live={filters.live}
					close={closeIncident}
					returnFocus={incidentTrigger}
				/>
			)}
		</div>
	);
}