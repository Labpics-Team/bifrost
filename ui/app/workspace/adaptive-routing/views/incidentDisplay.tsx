import type { AdaptiveRoutingIncident, AdaptiveRoutingIncidentEvent } from "@/lib/types/adaptiveRouting";
import { withBasePath } from "@/lib/utils/basePath";
import { useTranslation } from "react-i18next";

const tones = {
	needs_attention: "text-destructive",
	mitigated: "text-amber-700 dark:text-amber-400",
	recovering: "text-blue-700 dark:text-blue-400",
	resolved: "text-emerald-700 dark:text-emerald-400",
	waiting_for_traffic: "text-muted-foreground",
	no_longer_observed: "text-muted-foreground",
};

export function IncidentStatus({ status }: { status: AdaptiveRoutingIncident["status"] }) {
	const { t } = useTranslation("observability");
	return <span className={`font-medium ${tones[status]}`}>{t(`adaptiveRouting.incidentStatuses.${status}`)}</span>;
}

export function IncidentCause({ cause }: { cause?: string }) {
	const { t } = useTranslation("observability");
	return <>{cause ? t(`adaptiveRouting.failureClasses.${cause}`, { defaultValue: cause }) : "—"}</>;
}

export function IncidentSummary({ incident }: { incident: AdaptiveRoutingIncident }) {
	const { t } = useTranslation("observability");
	if (incident.status === "no_longer_observed") return <>{t("adaptiveRouting.summaries.no_longer_observed")}</>;
	if (incident.status === "waiting_for_traffic") return <>{t("adaptiveRouting.summaries.waiting_for_traffic")}</>;
	const state = incident.state === "unknown" ? "degraded" : incident.state;
	return <>{t(`adaptiveRouting.summaries.${state}`)}</>;
}

export function IncidentAction({ incident }: { incident: AdaptiveRoutingIncident }) {
	const { t } = useTranslation("observability");
	if (incident.status === "needs_attention" && incident.failure_class !== "credential" && incident.failure_class !== "quota")
		return <>{t("adaptiveRouting.actions.noAlternative")}</>;
	if (incident.worst_state === "held")
		return (
			<>
				{t("adaptiveRouting.actions.held")}
				{incident.checks > 0 && ` · ${t("adaptiveRouting.checks")} ${incident.checks}`}
			</>
		);
	if (incident.worst_state === "failed" || incident.worst_state === "degraded")
		return <>{t(`adaptiveRouting.actions.${incident.worst_state}`)}</>;
	return <>—</>;
}

export function IncidentEventMessage({ event }: { event: AdaptiveRoutingIncidentEvent }) {
	const { t } = useTranslation("observability");
	// Only known system events are translated. Provider and future event text stays intact.
	switch (event.kind) {
		case "state_changed":
			return <>{t(`adaptiveRouting.states.${event.state || "unknown"}`)}</>;
		case "configuration_changed":
		case "manual_release":
		case "check_started":
		case "hold_released":
		case "held_again":
		case "held":
		case "telemetry_removed":
		case "history_disabled":
		case "waiting_for_traffic":
			return <>{t(`adaptiveRouting.eventMessages.${event.kind}`)}</>;
		default:
			return <>{event.message}</>;
	}
}

export function incidentDuration(incident: AdaptiveRoutingIncident, locale: string, now = Date.now()) {
	const end = incident.closed_at;
	const seconds = Math.max(0, Math.floor(((end ? Date.parse(end) : now) - Date.parse(incident.opened_at)) / 1000));
	if (!Number.isFinite(seconds)) return "—";
	return formatDuration(seconds * 1000, locale);
}

export function formatDuration(ms: number | null, locale: string) {
	if (ms == null) return "—";
	const seconds = Math.floor(ms / 1000);
	const unit = seconds >= 86400 ? "day" : seconds >= 3600 ? "hour" : seconds >= 60 ? "minute" : "second";
	const divisor = { day: 86400, hour: 3600, minute: 60, second: 1 }[unit];
	return new Intl.NumberFormat(locale, { style: "unit", unit, unitDisplay: "short", maximumFractionDigits: 1 }).format(seconds / divisor);
}

// Native logs fetch selected_log by its actual ID, independently of table pagination.
export function incidentRequestHref(id: string, timestamp: string) {
	const time = Math.floor(Date.parse(timestamp) / 1000);
	const query = new URLSearchParams({ selected_log: id, request_id: id, period: "", polling: "false" });
	if (Number.isFinite(time)) {
		query.set("start_time", String(time - 300));
		query.set("end_time", String(time + 300));
	}
	return withBasePath(`/workspace/logs?${query}`);
}