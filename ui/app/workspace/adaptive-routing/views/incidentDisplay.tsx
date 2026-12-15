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

export function IncidentCause({ cause, incident }: { cause?: string; incident?: AdaptiveRoutingIncident }) {
	const { t } = useTranslation("observability");
	if (cause) return <>{t(`adaptiveRouting.failureClasses.${cause}`, { defaultValue: cause })}</>;
	if (!incident) return <>—</>;
	// A provider summary describes the whole route, never the last key's error.
	if (incident.scope === "provider_model")
		return <>{t(incident.worst_state === "failed" ? "adaptiveRouting.routeFailed" : "adaptiveRouting.routeDegraded")}</>;
	return (
		<>{t(incident.worst_state === "degraded" ? "adaptiveRouting.failureClasses.performance" : "adaptiveRouting.failureClasses.unknown")}</>
	);
}

export function IncidentEffect({ incident }: { incident: AdaptiveRoutingIncident }) {
	const { t } = useTranslation("observability");
	if (incident.worst_state === "held" || incident.checks > 0)
		return (
			<>
				{t("adaptiveRouting.keyHeld")}
				{incident.checks > 0 && ` · ${t("adaptiveRouting.checkCount")} ${incident.checks}×`}
			</>
		);
	if (incident.worst_state === "degraded" || incident.worst_state === "failed") return <>{t("adaptiveRouting.lowerScore")}</>;
	return <IncidentSummary incident={incident} />;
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
	if (incident.closed_at || incident.state === "healthy") return null;
	if (incident.state === "held" && (incident.failure_class === "credential" || incident.failure_class === "quota")) {
		return <>{t("adaptiveRouting.actions.check_credentials")}</>;
	}
	const state = incident.state === "unknown" ? "degraded" : incident.state;
	return <>{t(`adaptiveRouting.actions.${state}`)}</>;
}

export function IncidentEventMessage({ event }: { event: AdaptiveRoutingIncidentEvent }) {
	const { t } = useTranslation("observability");
	// Only known system events are translated. Provider and future event text stays intact.
	switch (event.kind) {
		case "state_changed":
			return (
				<>
					{t("adaptiveRouting.eventMessages.state_changed", {
						state: event.state ? t(`adaptiveRouting.states.${event.state}`) : t("adaptiveRouting.states.unknown"),
					})}
				</>
			);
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
	return formatDuration((end ? Date.parse(end) : now) - Date.parse(incident.opened_at), locale);
}

export function formatDuration(ms: number | null, locale: string, compactUnits = false) {
	if (ms === null || !Number.isFinite(ms)) return "—";
	const seconds = Math.max(0, Math.floor(ms / 1000));
	const units = [
		["day", 86400],
		["hour", 3600],
		["minute", 60],
		["second", 1],
	] as const;
	const index = units.findIndex(([, size]) => seconds >= size || size === 1);
	let remainder = seconds;
	return units.slice(index, index + 2).map(([unit, size], i) => {
		const value = Math.floor(remainder / size);
		remainder %= size;
		if (i && !value) return null;
		const number = new Intl.NumberFormat(locale, { style: "unit", unit, unitDisplay: "narrow" });
		if (!compactUnits) return `${i ? " " : ""}${number.format(value)}`;
		return (
			<span key={unit}>
				{number.formatToParts(value).map(({ type, value }, part) =>
					type === "unit" || type === "literal" ? (
						<span key={part} className="text-sm font-normal">
							{value}
						</span>
					) : (
						value
					),
				)}
			</span>
		);
	});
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