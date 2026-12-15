import { Button } from "@/components/ui/button";
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from "@/components/ui/sheet";
import { getProviderLabel } from "@/lib/constants/logs";
import { useLocale } from "@/lib/i18n/useLocale";
import { useGetAdaptiveRoutingIncidentQuery } from "@/lib/store/apis/adaptiveRoutingApi";
import { ChevronLeft, ChevronRight, FileText, CircleDot, Lock, Unlock, RefreshCw } from "lucide-react";
import { useState } from "react";
import { useTranslation } from "react-i18next";
import {
	IncidentAction,
	IncidentCause,
	incidentDuration,
	IncidentEventMessage,
	incidentRequestHref,
	IncidentStatus,
	IncidentSummary,
} from "./incidentDisplay";
import { RoutingQueryState } from "./routingQueryState";
import { ReleaseHoldButton } from "./releaseHoldButton";

function isLaterUpdate(next: string, previous: string) {
	const milliseconds = Date.parse(next) - Date.parse(previous);
	if (milliseconds !== 0) return milliseconds > 0;
	// Go emits RFC3339Nano; Date.parse alone loses updates within one millisecond.
	const fraction = (value: string) => (value.match(/\.(\d+)(?:Z|[+-]\d{2}:\d{2})$/)?.[1] ?? "").padEnd(9, "0");
	return fraction(next) > fraction(previous);
}

export function IncidentDetail({
	id,
	live,
	close,
	returnFocus,
}: {
	id: string;
	live: boolean;
	close: () => void;
	returnFocus?: HTMLElement | null;
}) {
	const { t } = useTranslation("observability");
	const locale = useLocale();
	const [cursors, setCursors] = useState([""]);
	const cursor = cursors[cursors.length - 1];
	const query = useGetAdaptiveRoutingIncidentQuery(
		{ id, cursor, limit: 25 },
		{
			pollingInterval: live ? 60_000 : 0,
			skipPollingIfUnfocused: true,
		},
	);
	const detail = query.currentData;
	const observedIncident = query.data?.incident;
	const [latestIncident, setLatestIncident] = useState(observedIncident);
	// Cached event pages may contain older metadata. Retain the newest observation
	// for this incident before rendering actions, counters and request evidence.
	if (
		observedIncident?.id === id &&
		observedIncident !== latestIncident &&
		(!latestIncident || latestIncident.id !== id || isLaterUpdate(observedIncident.updated_at, latestIncident.updated_at))
	) {
		setLatestIncident(observedIncident);
	}
	const incident = latestIncident?.id === id ? latestIncident : undefined;
	const date = (value: string) => new Date(value).toLocaleString(locale);
	const requestLinks = incident
		? [
				{ id: incident.first_request_id, time: incident.opened_at, label: "firstRequest" as const },
				...(incident.last_request_id !== incident.first_request_id
					? [{ id: incident.last_request_id, time: incident.last_seen, label: "lastRequest" as const }]
					: []),
			]
		: [];
	return (
		<Sheet
			open
			onOpenChange={(open) => {
				if (!open) close();
			}}
		>
			<SheetContent
				className="w-[calc(100%-1rem)] gap-0 overflow-hidden p-0"
				data-testid="adaptive-incident-detail"
				onCloseAutoFocus={(event) => {
					if (!returnFocus?.isConnected) return;
					event.preventDefault();
					returnFocus.focus();
				}}
			>
				<div className="border-b p-4">
					<SheetHeader headerClassName="mb-2">
						<SheetTitle>{t("adaptiveRouting.incidentDetails")}</SheetTitle>
					</SheetHeader>
					<SheetDescription>
						{incident ? `${getProviderLabel(incident.provider)} · ${incident.model || t("labels.allModels")}` : id}
					</SheetDescription>
				</div>
				<div className="min-h-0 flex-1 space-y-4 overflow-y-auto p-4">
					<RoutingQueryState loading={!detail && query.isFetching} error={query.error} retry={() => void query.refetch()} />
					{incident && (
						<>
							<div className="space-y-3 rounded-sm border p-4">
								<IncidentStatus status={incident.status} />
								<p className="font-medium">
									<IncidentSummary incident={incident} />
								</p>
								<p className="text-muted-foreground text-sm">
									{incident.status === "needs_attention" &&
									(incident.failure_class === "credential" || incident.failure_class === "quota") ? (
										t("adaptiveRouting.actions.check_credentials")
									) : (
										<IncidentAction incident={incident} />
									)}
								</p>
								{!incident.closed_at && incident.state === "held" && detail?.condition_id && (
									<div className="flex flex-wrap items-center justify-between gap-2 rounded-sm border p-3 text-sm">
										<span>
											{incident.key_name || incident.key_id} · <IncidentCause cause={incident.failure_class} />
										</span>
										<ReleaseHoldButton conditionId={detail.condition_id} modelScoped={incident.scope === "key_model"} />
									</div>
								)}
								<dl className="grid grid-cols-2 gap-4 border-t pt-3 text-sm sm:grid-cols-3">
									{(
										[
											["cause", <IncidentCause key="cause" cause={incident.failure_class} />],
											["scope", t(`adaptiveRouting.incidentScopes.${incident.scope}`)],
											["key", incident.key_name || incident.key_id || "—"],
											["opened", date(incident.opened_at)],
											["duration", incidentDuration(incident, locale)],
											["lastSeen", date(incident.last_seen)],
											["resolved", incident.resolved_at ? date(incident.resolved_at) : "—"],
											["state", t(`adaptiveRouting.states.${incident.state}`)],
											["worstState", t(`adaptiveRouting.states.${incident.worst_state}`)],
										] as const
									).map(([label, value]) => (
										<div key={label} className="min-w-0 space-y-1">
											<dt className="text-muted-foreground">{t(`adaptiveRouting.${label}`)}</dt>
											<dd className="break-words">{value}</dd>
										</div>
									))}
								</dl>
							</div>
							<div className="grid grid-cols-3 divide-x rounded-sm border">
								{(["checks", "failed_checks", "refused_again"] as const).map((key) => (
									<div key={key} className="space-y-2 p-3">
										<div className="text-muted-foreground text-xs">{t(`adaptiveRouting.${key}`)}</div>
										<div className="text-xl font-semibold tabular-nums">{incident[key].toLocaleString(locale)}</div>
									</div>
								))}
							</div>
							<section className="space-y-3">
								<h3 className="text-sm font-semibold">{t("adaptiveRouting.requestEvidence")}</h3>
								<div className="flex flex-wrap gap-2">
									{requestLinks
										.filter((link) => link.id)
										.map((link) => (
											<Button key={link.id} asChild variant="outline" size="sm">
												<a href={incidentRequestHref(link.id!, link.time)} data-testid="adaptive-incident-request">
													<FileText className="size-4" />
													{t(`adaptiveRouting.${link.label}`)}
												</a>
											</Button>
										))}
									{!requestLinks.some((link) => link.id) && (
										<p className="text-muted-foreground text-sm">{t("adaptiveRouting.noRequestEvidence")}</p>
									)}
								</div>
								<p className="text-muted-foreground text-xs">{t("adaptiveRouting.requestRetention")}</p>
							</section>
							<section className="rounded-sm border">
								<h3 className="border-b px-4 py-3 text-sm font-semibold">{t("adaptiveRouting.events")}</h3>
								<ol className="mx-5 my-2" data-testid="adaptive-incident-events">
									{detail?.events.map((event) => {
										const Icon =
											event.kind === "held" || event.kind === "held_again"
												? Lock
												: event.kind === "manual_release" || event.kind === "hold_released"
													? Unlock
													: event.kind === "check_started"
														? RefreshCw
														: CircleDot;
										const at = new Date(event.timestamp);
										const label = at.toLocaleTimeString(locale);
										return (
											<li
												key={event.id}
												className="relative ms-1 grid grid-cols-[1fr_auto] items-start gap-x-3 border-s py-2 ps-5 text-sm last:border-transparent"
											>
												<Icon aria-hidden className="text-muted-foreground bg-card absolute -start-2 top-2.5 size-4 p-0.5" />
												<div className="min-w-0">
													<div className="font-medium break-words">
														<IncidentEventMessage event={event} />
													</div>
													{event.failure_class && (
														<span className="text-muted-foreground text-xs" data-testid="adaptive-incident-event-cause">
															<span className="sr-only">{t("adaptiveRouting.cause")}: </span>
															<IncidentCause cause={event.failure_class} />
														</span>
													)}
												</div>
												<div className="text-muted-foreground flex items-center gap-2 text-xs tabular-nums">
													<time dateTime={event.timestamp} title={date(event.timestamp)}>
														{at.toLocaleDateString(locale) === new Date(incident.opened_at).toLocaleDateString(locale)
															? label
															: date(event.timestamp)}
													</time>
													{event.request_id && (
														<a
															href={incidentRequestHref(event.request_id, event.timestamp)}
															aria-label={t("adaptiveRouting.viewLogs") + " · " + label}
															title={event.request_id}
															className="hover:text-foreground rounded-sm p-1"
														>
															<FileText className="size-4" />
														</a>
													)}
												</div>
											</li>
										);
									})}
								</ol>
								{detail && !detail.events.length && <p className="text-muted-foreground text-sm">{t("adaptiveRouting.noEvents")}</p>}
							</section>
						</>
					)}
					{(detail || cursors.length > 1) && (
						<div className="flex items-center justify-end gap-3 text-sm">
							<Button
								variant="outline"
								size="icon"
								aria-label={t("labels.previousPage")}
								disabled={cursors.length === 1}
								onClick={() => setCursors((pages) => pages.slice(0, -1))}
							>
								<ChevronLeft />
							</Button>
							<span className="tabular-nums" data-testid="adaptive-incident-events-page">
								{t("adaptiveRouting.currentPage", { page: cursors.length.toLocaleString(locale) })}
							</span>
							<Button
								variant="outline"
								size="icon"
								aria-label={t("labels.nextPage")}
								disabled={!detail?.next_cursor || query.isFetching}
								onClick={() => detail?.next_cursor && setCursors((pages) => [...pages, detail.next_cursor!])}
							>
								<ChevronRight />
							</Button>
						</div>
					)}
				</div>
			</SheetContent>
		</Sheet>
	);
}