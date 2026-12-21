import { useRouter } from "@tanstack/react-router";
import { useCallback, useSyncExternalStore } from "react";

import { changeLocale, getLocale, getLocaleSelection, subscribeLocaleSelection, type I18nNamespace, type SupportedLocale } from "./index";

export interface WorkspaceLocaleRouteData {
	localeNamespaces: readonly I18nNamespace[];
	completeLocaleScope?: true;
}

/** An explicit choice waits for the current route's visible copy, not every view's catalogs. */
export function useWorkspaceLocale() {
	const router = useRouter();
	const selection = useSyncExternalStore(subscribeLocaleSelection, getLocaleSelection, getLocale);

	const selectLocale = useCallback(
		(locale: SupportedLocale) => {
			if (locale === getLocaleSelection()) return;
			void changeLocale(locale, {
				current: () => {
					const matches = router.state.matches.map(({ staticData }) => staticData as Partial<WorkspaceLocaleRouteData>);
					return {
						namespaces: matches.flatMap(({ localeNamespaces }) => localeNamespaces ?? []),
						complete: matches.at(-1)?.completeLocaleScope === true,
					};
				},
				subscribe: (notify) =>
					router.subscribe("onResolved", ({ pathChanged }) => {
						if (pathChanged) notify();
					}),
			});
		},
		[router],
	);

	return { selection, selectLocale };
}