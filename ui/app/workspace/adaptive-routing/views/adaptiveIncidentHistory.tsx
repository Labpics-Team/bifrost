import { Button } from "@/components/ui/button";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { getProviderLabel } from "@/lib/constants/logs";
import { useLocale } from "@/lib/i18n/useLocale";
import { useGetAdaptiveRoutingConfigQuery, useGetAdaptiveRoutingIncidentsQuery } from "@/lib/store/apis/adaptiveRoutingApi";
import type { AdaptiveRoutingIncident } from "@/lib/types/adaptiveRouting";
import { cn } from "@/lib/utils";
import { withBasePath } from "@/lib/utils/basePath";
import { ArrowRight } from "lucide-react";
import { useState } from "react";
import { useTranslation } from "react-i18next";
import { IncidentStatus } from "./incidentDisplay";
import { RoutingQueryState } from "./routingQueryState";

export const historyRanges = ["6h", "24h", "7d"] as const;
const hoursInRange = { "6h": 6, "24h": 24, "7d": 168 } as const;
const historyPageSize = 5;
const hour = 60 * 60 * 1000;

type HistoryRange = (typeof historyRanges)[number];

function incidentBar(incident: AdaptiveRoutingIncident, from: number, to: number) {
	const opened = Date.parse(incident.opened_at);
	const closed = incident.closed_at ? Date.parse(incident.closed_at) : to;
	if (!Number.isFinite(opened) || !Number.isFinite(closed) || closed < opened || opened > to || closed < from) return undefined;

	const duration = to - from;
	const start = ((Math.max(opened, from) - from) / duration) * 100;
	const end = ((to - Math.min(closed, to)) / duration) * 100;
	return {
		insetInlineStart: `min(calc(100% - 2px), ${start}%)`,
		insetInlineEnd: `${end}%`,
	};
}

function HistoryBand({
	from,
	to,
	incidents,
	openIncident,
}: {
	from: number;
	to: number;
	incidents: AdaptiveRoutingIncident[];
	openIncident: (id: string) => void;
}) {
	const { t } = useTranslation("observability");
	const locale = useLocale();
	const time = new Intl.DateTimeFormat(
		locale,
		to - from > 24 * hour
			? { month: "short", day: "numeric" }
			: { ...(to - from >= 24 * hour ? { month: "short", day: "numeric" } : {}), hour: "numeric", minute: "2-digit" },
	);
	const axis = [from, from + (to - from) / 2, to];

	return (
		<div data-testid="adaptive-routing-history">
			<div aria-hidden className="bg-muted/30 border-b px-3 py-1.5 sm:grid sm:grid-cols-[minmax(12rem,1fr)_minmax(0,2fr)] sm:gap-4">
				<div className="text-muted-foreground flex justify-between gap-2 text-xs tabular-nums sm:col-start-2">
					{axis.map((tick) => (
						<time key={tick} dateTime={new Date(tick).toISOString()}>
							{time.format(tick)}
						</time>
					))}
				</div>
			</div>
			<ul className="divide-y">
				{incidents.map((incident) => {
					const bar = incidentBar(incident, from, to);
					const name = getProviderLabel(incident.provider);
					const target = incident.key_name || incident.key_id || incident.model || t("labels.allModels");
					const times = `${new Date(incident.opened_at).toLocaleString(locale)} — ${
						incident.closed_at ? new Date(incident.closed_at).toLocaleString(locale) : t("adaptiveRouting.historyOpen")
					}`;
					return (
						<li key={incident.id}>
							<button
								type="button"
								onClick={() => openIncident(incident.id)}
								title={times}
								className="hover:bg-muted/40 focus-visible:ring-ring grid w-full min-w-0 items-center gap-2 px-3 py-2 text-left text-sm focus-visible:ring-2 focus-visible:outline-none focus-visible:ring-inset sm:grid-cols-[minmax(12rem,1fr)_minmax(0,2fr)] sm:gap-4"
								data-testid="adaptive-routing-history-incident"
							>
								<div className="grid min-w-0 grid-cols-[minmax(0,1fr)_auto] items-center gap-2">
									<div className="min-w-0">
										<span className="block truncate font-medium">{target}</span>
										<span className="text-muted-foreground block truncate text-xs">
											{name}
											{incident.key_id && (
												<span className="ms-1.5">{incident.scope === "key" ? t("labels.allModels") : incident.model}</span>
											)}
										</span>
									</div>
									<IncidentStatus status={incident.status} />
								</div>
								<div aria-hidden className="border-border bg-muted/35 relative h-3 w-full overflow-hidden rounded-sm border">
									<span className="bg-border absolute inset-y-0 start-1/2 w-px" />
									{bar && (
										<span
											className={cn(
												"absolute inset-y-0 min-w-[2px]",
												incident.closed_at
													? "rounded-xs bg-muted-foreground/55"
													: "border-x border-amber-500/65 bg-amber-500/15 bg-[repeating-linear-gradient(135deg,transparent_0px,transparent_3px,var(--color-amber-500)_3px,var(--color-amber-500)_4px)]",
											)}
											style={bar}
											data-testid="adaptive-routing-incident-span"
										/>
									)}
								</div>
								<span className="sr-only">{times}</span>
							</button>
						</li>
					);
				})}
			</ul>
		</div>
	);
}

export function AdaptiveIncidentHistory({
	anchor,
	range,
	live,
	setRange,
	openIncident,
}: {
	anchor: number;
	range: HistoryRange;
	live: boolean;
	setRange: (range: HistoryRange) => void;
	openIncident: (id: string) => void;
}) {
	const { t } = useTranslation("observability");
	const { t: shell } = useTranslation("shell");
	const locale = useLocale();
	const config = useGetAdaptiveRoutingConfigQuery();
	const from = anchor - hoursInRange[range] * hour;
	const to = anchor;
	const history = useGetAdaptiveRoutingIncidentsQuery(
		{ from: new Date(from).toISOString(), to: new Date(to).toISOString(), overlap: true, sort: "attention", limit: historyPageSize },
		{ skip: !config.data, pollingInterval: live ? 10_000 : 0, skipPollingIfUnfocused: true },
	);
	// Retain one successful page together with the bounds used to request it.
	// Polling a new time window keeps the current rows and their focus mounted.
	const next = { page: history.currentData, from, to, range };
	const [accepted, setAccepted] = useState(next);
	if (next.page && (accepted.page !== next.page || accepted.from !== from || accepted.to !== to || accepted.range !== range)) {
		setAccepted(next);
	}
	const displayed = next.page || accepted.range !== range ? next : accepted;
	const observedHistory = displayed.page;
	const incidentsHref = withBasePath(
		`/workspace/adaptive-routing/incidents?${new URLSearchParams({
			from: new Date(displayed.from).toISOString(),
			to: new Date(displayed.to).toISOString(),
			overlap: "true",
			sort: "attention",
			live: String(live),
		})}`,
	);

	function retry() {
		if (config.error) void config.refetch();
		if (!history.isUninitialized) void history.refetch();
	}

	return (
		<section className="min-w-0 space-y-2" aria-labelledby="adaptive-routing-history-heading">
			<div className="flex flex-wrap items-center justify-between gap-x-3 gap-y-2">
				<h2 id="adaptive-routing-history-heading" className="text-sm font-semibold">
					{t("adaptiveRouting.historyTitle")}
				</h2>
				<Select value={range} onValueChange={(value) => setRange(value as HistoryRange)}>
					<SelectTrigger data-testid="adaptive-history-range" className="h-8 w-auto" aria-label={t("adaptiveRouting.historyRange")}>
						<SelectValue />
					</SelectTrigger>
					<SelectContent>
						{historyRanges.map((range) => (
							<SelectItem value={range} key={range} data-testid={`adaptive-history-range-${range}`}>
								{t(`adaptiveRouting.historyRanges.${range}`)}
							</SelectItem>
						))}
					</SelectContent>
				</Select>
			</div>
			<div className="overflow-hidden rounded-md border">
				<RoutingQueryState
					loading={config.isLoading || (history.isFetching && !observedHistory)}
					error={config.error || history.error}
					retry={retry}
				/>
				{config.data?.history_enabled === false && (
					<p className="text-muted-foreground px-3 py-4 text-sm">{t("adaptiveRouting.historyDisabled")}</p>
				)}
				{observedHistory && !observedHistory.incidents.length && (
					<p className="text-muted-foreground px-3 py-4 text-sm">{t("adaptiveRouting.historyEmpty")}</p>
				)}
				{observedHistory && observedHistory.incidents.length > 0 && (
					<HistoryBand from={displayed.from} to={displayed.to} incidents={observedHistory.incidents} openIncident={openIncident} />
				)}
				{observedHistory && observedHistory.total > 0 && (
					<div className="flex flex-wrap items-center justify-between gap-2 border-t px-3 py-1.5">
						<span className="text-muted-foreground text-xs">
							{t("adaptiveRouting.historyCount", {
								shown: observedHistory.incidents.length.toLocaleString(locale),
								total: observedHistory.total.toLocaleString(locale),
							})}
						</span>
						<Button asChild variant="ghost" size="sm">
							<a href={incidentsHref} data-testid="adaptive-routing-all-incidents">
								{shell("nav.incidents")}
								<ArrowRight className="size-4" />
							</a>
						</Button>
					</div>
				)}
			</div>
		</section>
	);
}