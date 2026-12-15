import PageTitle from "@/components/pageTitle";
import { PIN_SHADOW_RIGHT } from "@/components/table/columnPinning";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { getProviderLabel } from "@/lib/constants/logs";
import { useLocale } from "@/lib/i18n/useLocale";
import { parseAsSafeString } from "@/lib/queryParamsParser";
import {
	useGetAdaptiveRoutingConfigQuery,
	useGetAdaptiveRoutingIncidentsQuery,
	useGetAdaptiveRoutingStatusQuery,
} from "@/lib/store/apis/adaptiveRoutingApi";
import { type AdaptiveRoutingIncidentQuery, INCIDENT_SCOPES, INCIDENT_SORTS, INCIDENT_STATUSES } from "@/lib/types/adaptiveRouting";
import { FilterSidebarTrigger } from "@/components/filters/filterSidebarTrigger";
import { Popover, PopoverTrigger, PopoverContent } from "@/components/ui/popover";
import { cn } from "@/lib/utils";
import { historyRanges } from "./adaptiveIncidentHistory";
import {
	AlignCenter,
	ArrowDown,
	ArrowUp,
	Calendar,
	ChevronLeft,
	ChevronRight,
	Info,
	PanelLeftClose,
	Radio,
	RefreshCw,
	RotateCcw,
	Search,
} from "lucide-react";
import { parseAsBoolean, parseAsStringLiteral, useQueryStates } from "nuqs";
import { useRef, useState } from "react";
import { useTranslation } from "react-i18next";
import { IncidentDetail } from "./incidentDetail";
import { IncidentEffect, IncidentCause, formatDuration, incidentDuration, IncidentStatus } from "./incidentDisplay";
import { RoutingQueryState } from "./routingQueryState";

export default function IncidentsView() {
	const { t } = useTranslation("observability");
	const locale = useLocale();
	const { t: shell } = useTranslation("shell");
	const [filters, setFilters] = useQueryStates({
		q: parseAsSafeString.withDefault(""),
		provider: parseAsSafeString.withDefault(""),
		model: parseAsSafeString.withDefault(""),
		key_id: parseAsSafeString.withDefault(""),
		status: parseAsStringLiteral(["", "ongoing", ...INCIDENT_STATUSES]).withDefault(""),
		scope: parseAsStringLiteral(["", ...INCIDENT_SCOPES]).withDefault(""),
		sort: parseAsStringLiteral(INCIDENT_SORTS).withDefault("attention"),
		period: parseAsStringLiteral(["all", ...historyRanges]).withDefault("7d"),
		from: parseAsSafeString.withDefault(""),
		to: parseAsSafeString.withDefault(""),
		overlap: parseAsBoolean.withDefault(false),
		live: parseAsBoolean.withDefault(true),
		incident: parseAsSafeString.withDefault(""),
	});
	const config = useGetAdaptiveRoutingConfigQuery();
	const status = useGetAdaptiveRoutingStatusQuery(undefined, { pollingInterval: filters.live ? 60_000 : 0, skipPollingIfUnfocused: true });
	const incompleteOverlap = filters.overlap && (!filters.from || !filters.to);
	const [showFilters, setShowFilters] = useState(false);
	const search = useRef<HTMLInputElement>(null);
	const closeFilters = () => {
		setShowFilters(false);
		search.current?.focus();
	};
	const filtered = [filters.provider, filters.model, filters.key_id, filters.scope, filters.status].filter(Boolean).length;
	const custom = !!(filters.overlap || filters.from || filters.to);
	const queryFilters: AdaptiveRoutingIncidentQuery = {
		q: filters.q || undefined,
		provider: filters.provider || undefined,
		model: filters.model || undefined,
		key_id: filters.key_id || undefined,
		status: filters.status || undefined,
		scope: filters.scope || undefined,
		sort: filters.sort,
		period: custom || filters.period === "all" ? undefined : filters.period,
		from: filters.from || undefined,
		to: filters.to || undefined,
		overlap: filters.overlap || undefined,
	};

	// Cursor and duration boundaries come from the server. Keep them on
	// refresh, discard them when changing the result set.
	const key = JSON.stringify(queryFilters);
	const [page, setPage] = useState({ key, cursors: [""] });
	const cursors = page.key === key ? page.cursors : [""];
	if (page.key !== key) setPage({ key, cursors });
	const query = useGetAdaptiveRoutingIncidentsQuery(
		{ ...queryFilters, limit: 25, cursor: cursors[cursors.length - 1] },
		{
			skip: incompleteOverlap,
			pollingInterval: filters.live ? 5000 : 0,
			skipPollingIfUnfocused: true,
		},
	);
	const data = query.currentData;
	const stats = data?.summary;
	const open = (incident: string) => void setFilters({ incident });
	const reset = { provider: "", model: "", key_id: "", status: "", scope: "" } as const;
	const day = new Intl.DateTimeFormat(locale, { month: "short", day: "numeric" });
	const clock = new Intl.DateTimeFormat(locale, { hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
	const fullClock = new Intl.DateTimeFormat(locale, { hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23" });
	const now = new Intl.RelativeTimeFormat(locale, { numeric: "auto" }).format(0, "second");
	const period = custom
		? [filters.from, filters.to]
				.map((value) => (value && Number.isFinite(Date.parse(value)) ? day.format(Date.parse(value)) : "…"))
				.join(" – ")
		: filters.period === "all"
			? t("adaptiveRouting.allTime")
			: t(`adaptiveRouting.historyRanges.${filters.period}`);
	const localDate = (value: string) => {
		if (!value) return "";
		const date = new Date(value);
		if (!Number.isFinite(date.getTime())) return "";
		return new Date(date.getTime() - date.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
	};
	const metrics = stats &&
		data && [
			{
				title: shell("nav.incidents"),
				value: data.total.toLocaleString(locale),
				hint: stats.window_total > data.total ? `${t("adaptiveRouting.outOf")} ${stats.window_total.toLocaleString(locale)}` : period,
				select: () => void setFilters({ ...reset, q: "" }),
			},
			{
				title: t("adaptiveRouting.needsAttention"),
				value: stats.needs_attention.toLocaleString(locale),
				danger: stats.needs_attention > 0,
				hint: t(stats.needs_attention ? "adaptiveRouting.checkAccess" : "adaptiveRouting.noAction"),
				select: () => void setFilters({ status: filters.status === "needs_attention" ? "" : "needs_attention" }),
			},
			{
				title: t("adaptiveRouting.medianResolution"),
				value: formatDuration(stats.median_resolved_ms, locale, true),
				hint: `${stats.resolved.toLocaleString(locale)} ${t("adaptiveRouting.confirmedResolved")}`,
			},
			{
				title: t("adaptiveRouting.longestOngoing"),
				value: formatDuration(stats.longest_ongoing_ms, locale, true),
				hint: `${stats.ongoing.toLocaleString(locale)} ${t("adaptiveRouting.stillOpen")}`,
				select: () => void setFilters({ status: "ongoing", sort: "longest" }),
			},
		];
	return (
		<div className="no-padding-parent flex min-h-0 min-w-0 flex-1 gap-3">
			<PageTitle
				breadcrumbs={[{ label: shell("nav.adaptiveRouting"), to: "/workspace/adaptive-routing" }, { label: shell("nav.incidents") }]}
			>
				{t("adaptiveRouting.incidentsHelp")}
			</PageTitle>
			{showFilters ? (
				<aside
					onKeyDown={(e) => {
						if (e.key === "Escape" && !e.defaultPrevented) closeFilters();
					}}
					className="bg-card fixed inset-y-2 left-2 z-40 flex w-[calc(100vw-1rem)] max-w-72 shrink-0 flex-col rounded-md border shadow-xl md:static md:w-64 md:max-w-none md:shadow-none"
				>
					<div className="flex h-11 items-center gap-1 border-b pr-2 pl-4">
						<span className="mr-auto text-sm font-semibold">{t("filters.filters")}</span>
						{filtered > 0 && (
							<Button variant="outline" size="sm" onClick={() => void setFilters(reset)}>
								<RotateCcw className="size-3" />
								{t("connectors.reset")}
							</Button>
						)}
						<Button variant="ghost" size="icon" className="size-7" aria-label={t("filters.hideFilters")} autoFocus onClick={closeFilters}>
							<PanelLeftClose />
						</Button>
					</div>
					<div className="space-y-4 overflow-auto p-4">
						{(["provider", "model", "key_id"] as const).map((key) => (
							<label key={key} className="block min-w-0 space-y-1 text-xs">
								<span className="text-muted-foreground">{t(`adaptiveRouting.filterFields.${key}`)}</span>
								<Input
									value={filters[key]}
									onChange={(event) => void setFilters({ [key]: event.target.value })}
									data-testid={`adaptive-incidents-${key}`}
								/>
							</label>
						))}
						<label className="block min-w-0 space-y-1 text-xs">
							<span className="text-muted-foreground">{t("adaptiveRouting.incidentStatus")}</span>
							<Select
								value={filters.status || "all"}
								onValueChange={(value) => void setFilters({ status: value === "all" ? "" : (value as typeof filters.status) })}
							>
								<SelectTrigger className="w-full" aria-label={t("adaptiveRouting.incidentStatus")}>
									<SelectValue />
								</SelectTrigger>
								<SelectContent>
									<SelectItem value="all">{t("adaptiveRouting.allStatuses")}</SelectItem>
									<SelectItem value="ongoing">{t("adaptiveRouting.ongoing")}</SelectItem>
									{INCIDENT_STATUSES.map((value) => (
										<SelectItem key={value} value={value}>
											{t(`adaptiveRouting.incidentStatuses.${value}`)}
										</SelectItem>
									))}
								</SelectContent>
							</Select>
						</label>
						<label className="block min-w-0 space-y-1 text-xs">
							<span className="text-muted-foreground">{t("adaptiveRouting.scope")}</span>
							<Select
								value={filters.scope || "all"}
								onValueChange={(value) => void setFilters({ scope: value === "all" ? "" : (value as typeof filters.scope) })}
							>
								<SelectTrigger className="w-full" aria-label={t("adaptiveRouting.scope")}>
									<SelectValue />
								</SelectTrigger>
								<SelectContent>
									<SelectItem value="all">{t("adaptiveRouting.allScopes")}</SelectItem>
									{INCIDENT_SCOPES.map((value) => (
										<SelectItem key={value} value={value}>
											{t(`adaptiveRouting.incidentScopes.${value}`)}
										</SelectItem>
									))}
								</SelectContent>
							</Select>
						</label>
					</div>
				</aside>
			) : (
				<FilterSidebarTrigger activeFilterCount={filtered} onClick={() => setShowFilters(true)} testId="adaptive-incidents-filters" />
			)}
			<section className="bg-card flex min-h-0 min-w-0 flex-1 flex-col gap-4 rounded-md border p-3 md:p-4">
				<div className="flex flex-wrap items-center gap-2 max-sm:[&>button]:grow">
					<Button
						variant="outline"
						size="sm"
						disabled={query.isFetching || query.isUninitialized}
						onClick={() => void query.refetch()}
						data-testid="adaptive-incidents-refresh"
					>
						<RefreshCw className="size-4" />
						{t("labels.refresh")}
					</Button>
					<Button
						size="sm"
						variant="outline"
						aria-pressed={filters.live}
						className={cn(
							filters.live &&
								"border-transparent bg-emerald-700 text-white hover:bg-emerald-800 hover:text-white dark:bg-emerald-700 dark:hover:bg-emerald-800",
						)}
						onClick={() => void setFilters({ live: !filters.live })}
					>
						<Radio className="size-4" />
						{t("labels.live")}
					</Button>
					<div className="relative order-last w-full sm:order-none sm:w-auto sm:min-w-48 sm:flex-1">
						<Search className="text-muted-foreground pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2" />
						<Input
							className="h-8 pl-8"
							ref={search}
							value={filters.q}
							onChange={(event) => void setFilters({ q: event.target.value })}
							placeholder={t("adaptiveRouting.search")}
							aria-label={t("adaptiveRouting.search")}
							data-testid="adaptive-incidents-search"
						/>
					</div>
					<Select value={filters.sort} onValueChange={(sort) => void setFilters({ sort: sort as typeof filters.sort })}>
						<SelectTrigger className="h-8 min-w-36 flex-1 sm:flex-none" aria-label={t("adaptiveRouting.sort")}>
							<SelectValue />
						</SelectTrigger>
						<SelectContent>
							{INCIDENT_SORTS.map((sort) => (
								<SelectItem key={sort} value={sort}>
									{t(`adaptiveRouting.incidentSorts.${sort}`)}
								</SelectItem>
							))}
						</SelectContent>
					</Select>

					<Popover>
						<PopoverTrigger asChild>
							<Button variant="outline" size="sm" data-testid="adaptive-incidents-period">
								<Calendar className="size-4" />
								{period}
							</Button>
						</PopoverTrigger>
						<PopoverContent align="end" className="max-w-[calc(100vw-2rem)] space-y-3">
							<div className="grid gap-1">
								{historyRanges.map((range) => (
									<Button
										variant={!custom && filters.period === range ? "secondary" : "ghost"}
										size="sm"
										className="justify-start"
										key={range}
										onClick={() => void setFilters({ period: range, from: "", to: "", overlap: false })}
									>
										{t(`adaptiveRouting.historyRanges.${range}`)}
									</Button>
								))}
							</div>
							{(["from", "to"] as const).map((key) => (
								<label key={key} className="block min-w-0 space-y-1 text-xs">
									<span className="text-muted-foreground">
										{t(`adaptiveRouting.filterFields.${filters.overlap ? "overlap_" : ""}${key}`)}
									</span>
									<Input
										type="datetime-local"
										value={localDate(filters[key])}
										onChange={(event) => void setFilters({ [key]: event.target.value ? new Date(event.target.value).toISOString() : "" })}
										data-testid={`adaptive-incidents-${key}`}
									/>
								</label>
							))}

							<Button variant="outline" size="sm" onClick={() => void setFilters({ period: "all", overlap: false, from: "", to: "" })}>
								{t(custom ? "adaptiveRouting.clearOverlap" : "adaptiveRouting.allTime")}
							</Button>
						</PopoverContent>
					</Popover>
				</div>
				{status.data?.persistence && !status.data.persistence.healthy && (
					<Alert variant="destructive">
						<AlertDescription>{t("adaptiveRouting.persistenceFailed")}</AlertDescription>
					</Alert>
				)}
				{config.data && !config.data.history_enabled && (
					<Alert>
						<AlertDescription>{t("adaptiveRouting.historyDisabled")}</AlertDescription>
					</Alert>
				)}

				{incompleteOverlap ? (
					<p role="status" className="text-muted-foreground text-sm">
						{t("adaptiveRouting.overlapIncomplete")}
					</p>
				) : (
					<RoutingQueryState loading={!data && query.isFetching} error={query.error} retry={() => void query.refetch()} />
				)}
				{metrics && (
					<div className="grid grid-cols-2 overflow-hidden rounded-sm border sm:grid-cols-4" data-testid="adaptive-incident-metrics">
						{metrics.map(({ title, value, hint, select, danger }) => {
							const Element = select ? "button" : "div";
							return (
								<Element
									key={title}
									className={cn(
										"flex min-w-0 flex-col items-start gap-2 border-r p-3 text-left last:border-r-0 max-sm:even:border-r-0 max-sm:[&:nth-child(-n+2)]:border-b md:p-4",
										select && "hover:bg-muted/50 cursor-pointer",
									)}
									onClick={select}
								>
									<span className="text-muted-foreground text-xs uppercase">{title}</span>
									<span
										className={cn(
											"inline-flex items-baseline gap-1 font-mono text-xl font-semibold tabular-nums md:text-2xl",
											danger && "text-destructive",
										)}
									>
										{value}
									</span>
									<span className="text-muted-foreground mt-auto font-mono text-xs">{hint}</span>
								</Element>
							);
						})}
					</div>
				)}
				{data && (
					<div className="min-h-36 min-w-0 flex-1 overflow-hidden rounded-sm border" data-testid="adaptive-incidents-table">
						<Table className="w-full table-fixed md:min-w-[980px]" containerClassName="h-full overflow-auto">
							<colgroup>
								<col className="max-md:hidden md:w-38" />
								<col className="max-md:hidden md:w-30" />
								<col className="max-md:w-2/5 md:w-44" />
								<col />
								<col className="max-md:hidden md:w-[18%]" />
								<col className="max-md:hidden md:w-[16%]" />
								<col className="w-12" />
							</colgroup>
							<TableHeader className="bg-muted sticky top-0 z-20">
								<TableRow>
									{(["opened", "duration"] as const).map((col) => {
										const [asc, desc] = col === "opened" ? (["oldest", "newest"] as const) : (["shortest", "longest"] as const);
										const up = filters.sort === asc;
										const active = up || filters.sort === desc;
										const Arrow = up ? ArrowUp : ArrowDown;
										return (
											<TableHead key={col} className="max-md:hidden" aria-sort={active ? (up ? "ascending" : "descending") : "none"}>
												<button
													className="inline-flex cursor-pointer items-center gap-1"
													onClick={() => void setFilters({ sort: filters.sort === desc ? asc : desc })}
												>
													{t(`adaptiveRouting.${col}`)}
													<Arrow className={cn("size-3.5", !active && "opacity-40")} />
												</button>
											</TableHead>
										);
									})}
									{(["incidentStatus", "where", "cause", "action"] as const).map((col) => (
										<TableHead
											key={col}
											className={cn("truncate", (col === "cause" || col === "action") && "max-md:hidden")}
											title={t(`adaptiveRouting.${col}`)}
										>
											{t(`adaptiveRouting.${col}`)}
										</TableHead>
									))}
									<TableHead className="bg-muted sticky right-0 w-12">
										<span className="sr-only">{t("adaptiveRouting.incidentDetails")}</span>
									</TableHead>
								</TableRow>
							</TableHeader>
							<TableBody>
								{data.incidents.map((incident) => {
									const start = Date.parse(incident.opened_at);
									const target =
										[getProviderLabel(incident.provider), incident.model].filter(Boolean).join(" · ") +
										(incident.key_id ? ` › ${incident.key_name || incident.key_id}` : "") +
										(incident.scope === "key" ? `, ${t("adaptiveRouting.everyModel")}` : "");
									return (
										<TableRow
											key={incident.id}
											data-testid="adaptive-incident-row"
											className="cursor-pointer"
											onClick={() => open(incident.id)}
										>
											<TableCell className="font-mono text-xs tabular-nums max-md:hidden">
												<time dateTime={incident.opened_at} title={new Date(start).toLocaleString(locale)}>
													{day.format(start)} {fullClock.format(start)}
												</time>
												<div className="text-muted-foreground text-[11px]">
													→{" "}
													{incident.closed_at ? (
														<time dateTime={incident.closed_at} title={new Date(incident.closed_at).toLocaleString(locale)}>
															{clock.format(Date.parse(incident.closed_at))}
														</time>
													) : (
														now
													)}
												</div>
											</TableCell>
											<TableCell className="font-mono text-xs tabular-nums max-md:hidden">{incidentDuration(incident, locale)}</TableCell>
											<TableCell>
												<div className="flex items-center gap-1 whitespace-normal max-md:text-xs">
													<IncidentStatus status={incident.status} />
													{incident.status === "needs_attention" && (
														<span title={t("adaptiveRouting.checkAccess")}>
															<Info className="text-muted-foreground size-3.5" />
														</span>
													)}
												</div>
												<time className="text-muted-foreground mt-1 block font-mono text-[11px] md:hidden" dateTime={incident.opened_at}>
													{day.format(start)} {clock.format(start)}
												</time>
											</TableCell>
											<TableCell className="min-w-0">
												<button
													className="block max-w-full cursor-pointer truncate text-left font-medium hover:underline max-md:text-xs"
													title={target}
													data-testid="adaptive-incident-open"
												>
													{target}
												</button>
												<div className="text-muted-foreground truncate text-xs max-md:hidden">
													{t(`adaptiveRouting.incidentScopes.${incident.scope}`)}
												</div>
												<div className="text-muted-foreground truncate text-xs md:hidden">
													<IncidentCause cause={incident.failure_class} incident={incident} />
												</div>
											</TableCell>
											<TableCell className="text-muted-foreground truncate text-[13px] max-md:hidden" data-testid="adaptive-incident-cause">
												<IncidentCause cause={incident.failure_class} incident={incident} />
											</TableCell>
											<TableCell className="text-muted-foreground truncate text-[13px] max-md:hidden">
												<IncidentEffect incident={incident} />
											</TableCell>
											<TableCell className={`bg-card sticky right-0 w-12 px-2 ${PIN_SHADOW_RIGHT}`}>
												<Button variant="ghost" size="icon" aria-label={t("adaptiveRouting.incidentDetails")}>
													<AlignCenter className="size-4" />
												</Button>
											</TableCell>
										</TableRow>
									);
								})}
								{!data.incidents.length && (
									<TableRow>
										<TableCell colSpan={7} className="text-muted-foreground h-36 text-center whitespace-normal">
											{t("adaptiveRouting.noIncidents")}
										</TableCell>
									</TableRow>
								)}
							</TableBody>
						</Table>
					</div>
				)}
				{(data || cursors.length > 1) && (
					<div className="text-muted-foreground flex flex-wrap items-center justify-end gap-2 text-xs">
						<span className="mr-auto tabular-nums" aria-live="polite">
							{data &&
								data.incidents.length > 0 &&
								`${25 * (cursors.length - 1) + 1}–${25 * (cursors.length - 1) + data.incidents.length} ${t("adaptiveRouting.outOf")} ${data.total.toLocaleString(locale)}`}
						</span>
						<Button
							variant="ghost"
							size="icon"
							className="size-7"
							aria-label={t("labels.previousPage")}
							disabled={cursors.length === 1}
							onClick={() => setPage({ key, cursors: cursors.slice(0, -1) })}
						>
							<ChevronLeft />
						</Button>
						<span className="tabular-nums" data-testid="adaptive-incidents-page">
							{t("adaptiveRouting.currentPage", { page: cursors.length.toLocaleString(locale) })}
						</span>
						{data && data.total > 0 && (
							<span>
								{t("adaptiveRouting.outOf")} {Math.ceil(data.total / 25).toLocaleString(locale)}
							</span>
						)}
						<Button
							variant="ghost"
							size="icon"
							className="size-7"
							aria-label={t("labels.nextPage")}
							disabled={!data?.next_cursor || query.isFetching}
							onClick={() => data?.next_cursor && setPage({ key, cursors: [...cursors, data.next_cursor] })}
						>
							<ChevronRight />
						</Button>
					</div>
				)}
			</section>
			{filters.incident && (
				<IncidentDetail key={filters.incident} id={filters.incident} live={filters.live} close={() => void setFilters({ incident: "" })} />
			)}
		</div>
	);
}