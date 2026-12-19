import { getCalendarPeriodWindow, getRangeForPeriod, isCalendarPeriod, type CalendarWindowKey } from "@/lib/utils/timeRange";
import { useCallback, useMemo, useSyncExternalStore } from "react";

// A month can exceed the largest delay accepted by a browser timer.
const MAX_TIMEOUT_MS = 2 ** 31 - 1;

export function useCalendarWindow(period: string, timezone: string): CalendarWindowKey | undefined {
	const calendarPeriod = isCalendarPeriod(period) ? period : undefined;
	const getSnapshot = useCallback(
		() => (calendarPeriod ? getRangeForPeriod(calendarPeriod, timezone).from.getTime() : undefined),
		[calendarPeriod, timezone],
	);
	const subscribe = useCallback(
		(onChange: () => void) => {
			if (!calendarPeriod) return () => {};
			let timer: number | undefined;
			const sync = () => {
				window.clearTimeout(timer);
				if (document.hidden) return;
				const { endsAt } = getCalendarPeriodWindow(calendarPeriod, timezone);
				timer = window.setTimeout(sync, Math.min(MAX_TIMEOUT_MS, Math.max(1, endsAt - Date.now())));
				onChange();
			};
			sync();
			document.addEventListener("visibilitychange", sync);
			window.addEventListener("pageshow", sync);
			return () => {
				window.clearTimeout(timer);
				document.removeEventListener("visibilitychange", sync);
				window.removeEventListener("pageshow", sync);
			};
		},
		[calendarPeriod, timezone],
	);
	const startsAt = useSyncExternalStore(subscribe, getSnapshot, () => undefined);
	return useMemo(() => (startsAt === undefined ? undefined : { startsAt, timezone }), [startsAt, timezone]);
}
