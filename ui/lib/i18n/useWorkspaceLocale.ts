import { useRouter } from "@tanstack/react-router";
import { useCallback, useSyncExternalStore } from "react";

import { changeLocale, getLocale, getLocaleSelection, subscribeLocaleSelection, type I18nNamespace, type SupportedLocale } from "./index";

export interface WorkspaceLocaleRouteData {
	localeNamespaces: readonly I18nNamespace[];
}

/** An explicit choice waits for the current route's visible copy, not every view's catalogs. */
export function useWorkspaceLocale() {
	const router = useRouter();
	const selection = useSyncExternalStore(subscribeLocaleSelection, getLocaleSelection, getLocale);

	const selectLocale = useCallback(
		(locale: SupportedLocale) => {
			if (locale === getLocaleSelection()) return;
			const namespaces = router.state.matches.flatMap(
				({ staticData }) => (staticData as Partial<WorkspaceLocaleRouteData>).localeNamespaces ?? [],
			);
			void changeLocale(locale, namespaces);
		},
		[router],
	);

	return { selection, selectLocale };
}