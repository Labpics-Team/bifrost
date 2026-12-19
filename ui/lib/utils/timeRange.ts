import { tzOffset, TZDate } from "@date-fns/tz";
import { addDays, addMonths, addWeeks, startOfDay, startOfMonth, startOfWeek } from "date-fns";
import { millisecondsInDay, millisecondsInMinute } from "date-fns/constants";
import type { ParseKeys } from "i18next";
import { getPreferredTimezone } from "@/lib/timezones";

export const TIME_PERIODS: { label: string; value: string; labelKey: ParseKeys<"common"> }[] = [
	{ label: "Last hour", value: "1h", labelKey: "timePeriods.1h" },
	{ label: "Last 6 hours", value: "6h", labelKey: "timePeriods.6h" },
	{ label: "Last 24 hours", value: "24h", labelKey: "timePeriods.24h" },
	{ label: "Last 7 days", value: "7d", labelKey: "timePeriods.7d" },
	{ label: "Last 30 days", value: "30d", labelKey: "timePeriods.30d" },
	{ label: "Today", value: "today", labelKey: "timePeriods.today" },
	{ label: "This week", value: "this_week", labelKey: "timePeriods.this_week" },
	{ label: "This month", value: "this_month", labelKey: "timePeriods.this_month" },
];

export type TimePeriod = (typeof TIME_PERIODS)[number]["value"];

type CalendarPeriod = "today" | "this_week" | "this_month";

/** A named period's identity in the browser cache. Only its timezone is sent to the API. */
export interface CalendarWindowKey {
	startsAt: number; // Unix milliseconds at the start of this window
	timezone: string;
}

/**
 * Calendar periods (today, this week, this month) start at a wall-clock boundary,
 * so unlike the sliding periods they depend on the viewer's timezone. Requests
 * send them with a `timezone` param (see withPeriodTimezone) so the server can
 * find that midnight.
 */
export function isCalendarPeriod(period: string | undefined): period is CalendarPeriod {
	return period === "today" || period === "this_week" || period === "this_month";
}

function startOfCalendarPeriod(period: CalendarPeriod, timezone: string, now: Date): TZDate {
	const zoned = new TZDate(now.getTime(), timezone);
	const start = period === "today" ? startOfDay(zoned) : period === "this_week" ? startOfWeek(zoned, { weekStartsOn: 1 }) : startOfMonth(zoned);
	// Use the first midnight when the clock repeats it, as the API does. Moving
	// back by the offset difference gives the same wall time only in the old offset.
	const priorOffset = tzOffset(timezone, new Date(start.getTime() - millisecondsInDay));
	const repeatedMinutes = priorOffset - tzOffset(timezone, start);
	if (repeatedMinutes > 0) {
		const earlier = new TZDate(start.getTime() - repeatedMinutes * millisecondsInMinute, timezone);
		if (tzOffset(timezone, earlier) === priorOffset) return earlier;
	}
	return start;
}

export function getCalendarPeriodWindow(period: CalendarPeriod, timezone: string, now: Date = new Date()) {
	const start = startOfCalendarPeriod(period, timezone, now);
	const next = period === "today" ? addDays(start, 1) : period === "this_week" ? addWeeks(start, 1) : addMonths(start, 1);
	// Calendar addition can preserve 01:00 if this window started at a skipped midnight.
	return { startsAt: start.getTime(), endsAt: startOfCalendarPeriod(period, timezone, next).getTime() };
}

/**
 * Returns a fresh { from, to } Date pair for the given period string. Calendar
 * periods start at midnight of the current day, week (Monday) or month in
 * `timezone`, which defaults to the user's preferred timezone.
 */
export function getRangeForPeriod(period: string, timezone: string = getPreferredTimezone()): { from: Date; to: Date } {
	const to = new Date();
	if (isCalendarPeriod(period)) {
		return { from: new Date(startOfCalendarPeriod(period, timezone, to).getTime()), to };
	}
	const from = new Date(to.getTime());
	switch (period) {
		case "1h":
			from.setUTCHours(from.getUTCHours() - 1);
			break;
		case "6h":
			from.setUTCHours(from.getUTCHours() - 6);
			break;
		case "24h":
			from.setUTCHours(from.getUTCHours() - 24);
			break;
		case "7d":
			from.setUTCDate(from.getUTCDate() - 7);
			break;
		case "30d":
			from.setUTCDate(from.getUTCDate() - 30);
			break;
		default:
			from.setUTCHours(from.getUTCHours() - 1);
	}
	return { from, to };
}

/**
 * Returns the timezone to send with `period` so the server resolves a calendar
 * period from the same midnight the picker shows: the user's preferred zone for
 * calendar periods, undefined for sliding periods, which do not depend on it.
 */
export function getPeriodTimezone(period: string | undefined, timezone?: string): string | undefined {
	return isCalendarPeriod(period) ? (timezone ?? getPreferredTimezone()) : undefined;
}

/** Builds the existing JSON filter body without the browser-only calendar key. */
export function withPeriodTimezone<T extends { period?: string; calendarWindow?: CalendarWindowKey }>(
	filters: T,
): Omit<T, "calendarWindow"> & { timezone?: string } {
	const timezone = getPeriodTimezone(filters.period, filters.calendarWindow?.timezone);
	if (!filters.calendarWindow) return timezone ? { ...filters, timezone } : filters;
	const { calendarWindow: _, ...wire } = filters;
	return timezone ? { ...wire, timezone } : wire;
}

/** Returns unix timestamps (seconds) for the given relative period string. */
export function getUnixRangeForPeriod(period: string): { start: number; end: number } {
	const { from, to } = getRangeForPeriod(period);
	return {
		start: Math.floor(from.getTime() / 1000),
		end: Math.floor(to.getTime() / 1000),
	};
}

/**
 * URL state for flipping a page's Live toggle. Polling a fixed absolute range
 * whose end is already in the past re-fetches the same rows forever, so turning
 * Live on from an absolute range switches back to a sliding relative period.
 */
export function getLiveToggleState(
	enabled: boolean,
	currentPeriod: string,
	defaultPeriod = "1h",
): { polling: boolean; period?: string; offset?: number } {
	if (!enabled || currentPeriod) return { polling: enabled };
	return { polling: true, period: defaultPeriod, offset: 0 };
}