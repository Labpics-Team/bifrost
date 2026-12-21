import i18n, { type BackendModule } from "i18next";
import LanguageDetector from "i18next-browser-languagedetector";
import { initReactI18next } from "react-i18next";

import { NAMESPACES, loadCatalog, resources, type I18nNamespace } from "./resources";

export const LOCALE_STORAGE_KEY = "bifrost.locale";

// A restored language never replaces a newer preference selected in another tab.
const localeDetector = new LanguageDetector(undefined, {
	order: ["localStorage", "navigator"],
	lookupLocalStorage: LOCALE_STORAGE_KEY,
	caches: [],
});

export const SUPPORTED_LOCALES = [
	{ code: "en", label: "English" },
	{ code: "zh-CN", label: "简体中文" },
	{ code: "zh-TW", label: "繁體中文" },
	{ code: "ja", label: "日本語" },
	{ code: "ko", label: "한국어" },
	{ code: "es", label: "Español" },
	{ code: "pt", label: "Português" },
	{ code: "fr", label: "Français" },
	{ code: "de", label: "Deutsch" },
	{ code: "it", label: "Italiano" },
	{ code: "ru", label: "Русский" },
] as const;

export type SupportedLocale = (typeof SUPPORTED_LOCALES)[number]["code"];

export const DEFAULT_LOCALE: SupportedLocale = "en";

const supportedLocaleCodes: readonly string[] = SUPPORTED_LOCALES.map((locale) => locale.code);

export function isSupportedLocale(value: string | null | undefined): value is SupportedLocale {
	return !!value && supportedLocaleCodes.includes(value);
}

export function getLocale(): SupportedLocale {
	const current = i18n.resolvedLanguage ?? i18n.language;
	return isSupportedLocale(current) ? current : DEFAULT_LOCALE;
}

interface LocaleChoice {
	locale: SupportedLocale;
	entered: boolean;
	pending: boolean;
	wake?: () => void;
}

interface VisibleCatalogScope {
	current(): { namespaces: readonly I18nNamespace[]; complete: boolean };
	subscribe?(notify: () => void): () => void;
}

let latestLocaleChoice: LocaleChoice | undefined;
const localeSelectionListeners = new Set<() => void>();

// Pickers track the requested choice while the page still uses its applied catalog.
export function getLocaleSelection(): SupportedLocale {
	return latestLocaleChoice?.pending ? latestLocaleChoice.locale : getLocale();
}

export function subscribeLocaleSelection(listener: () => void): () => void {
	localeSelectionListeners.add(listener);
	i18n.on("languageChanged", listener);
	return () => {
		localeSelectionListeners.delete(listener);
		i18n.off("languageChanged", listener);
	};
}

function publishLocaleSelection() {
	for (const listener of localeSelectionListeners) listener();
}

function applyVisibleLocale(locale: SupportedLocale, namespaces: readonly I18nNamespace[]) {
	// With an explicit locale, i18next starts loading synchronously from options.ns.
	// Use only the catalogs already prepared for this action, not the native list
	// accumulated by earlier views. Keep normal lazy registration after this call.
	const registered = i18n.options.ns;
	const scoped = [...namespaces];
	i18n.options.ns = scoped;
	try {
		return i18n.changeLanguage(locale);
	} finally {
		i18n.options.ns = registered;
		// Native events can synchronously mount consumers that call loadNamespaces.
		if (Array.isArray(registered)) {
			for (const namespace of scoped.slice(namespaces.length)) {
				if (!registered.includes(namespace)) registered.push(namespace);
			}
		}
	}
}

export async function changeLocale(locale: SupportedLocale, visibleScope?: VisibleCatalogScope): Promise<SupportedLocale> {
	const previous = latestLocaleChoice;
	const choice: LocaleChoice = { locale, entered: false, pending: true };
	latestLocaleChoice = choice;
	previous?.wake?.();
	localeDetector.cacheUserLanguage(locale, ["localStorage"]);
	publishLocaleSelection();

	try {
		if (latestLocaleChoice !== choice) return getLocale();
		if (!visibleScope) {
			choice.entered = true;
			await i18n.changeLanguage(locale);
			return getLocale();
		}

		// Invalidate an older native change without replacing the displayed language.
		if (changingLocale) void applyVisibleLocale(getLocale(), ["common"]);

		const required = () => {
			const { namespaces, complete } = visibleScope.current();
			return { namespaces: [...new Set<I18nNamespace>(["common", ...namespaces])], complete };
		};
		const unsubscribe = visibleScope.subscribe?.(() => {
			// A native change can still be waiting on registered catalogs. Invalidate
			// it at the navigation boundary before checking the new visible copy.
			if (latestLocaleChoice === choice && choice.entered && changingLocale) {
				choice.entered = false;
				void applyVisibleLocale(getLocale(), ["common"]);
			}
			choice.wake?.();
		});
		try {
			while (latestLocaleChoice === choice) {
				const changed = new Promise<false>((resolve) => {
					choice.wake = () => resolve(false);
				});
				const { namespaces, complete } = required();
				const missing = namespaces.filter((namespace) => !i18n.hasResourceBundle(locale, namespace));

				if (missing.length > 0) {
					const catalogs = Promise.all(
						missing.map(async (namespace) => {
							try {
								const catalog = await loadCatalog(locale, namespace);
								if (latestLocaleChoice === choice && !i18n.hasResourceBundle(locale, namespace)) {
									i18n.addResourceBundle(locale, namespace, catalog);
								}
							} catch (error) {
								if (latestLocaleChoice === choice && required().namespaces.includes(namespace)) throw error;
							}
						}),
					);
					// A route that left the screen no longer holds the choice. Its import can still finish.
					await Promise.race([catalogs, changed]);
					continue;
				}

				choice.entered = true;
				// Only a route that declares all of its mounted catalogs may bypass
				// the native registered namespace list. Other routes keep native readiness.
				const application = complete ? applyVisibleLocale(locale, namespaces) : i18n.changeLanguage(locale);
				const applied = await Promise.race([application.then(() => true), changed]);
				if (applied) break;
			}
		} catch {
			return getLocale();
		} finally {
			choice.wake = undefined;
			unsubscribe?.();
		}
		return getLocale();
	} finally {
		choice.pending = false;
		if (latestLocaleChoice === choice) publishLocaleSelection();
	}
}

const CATALOG_WAIT_MS = 3000;
let changingLocale = false;

const lazyCatalogBackend: BackendModule = {
	type: "backend",
	init: () => {},
	read: (language, namespace, callback) => {
		let expired = false;
		const deadline = setTimeout(() => {
			expired = true;
			callback(new Error("Translation catalog timed out"), false);
		}, CATALOG_WAIT_MS);
		loadCatalog(language, namespace).then(
			(catalog) => {
				clearTimeout(deadline);
				if (expired) {
					// The import can still return after the fallback is visible.
					i18n.addResourceBundle(language, namespace, catalog);
				} else {
					callback(null, catalog);
				}
				// Recover a locale that initially had only fallback resources without
				// undoing a different choice made while this catalog was in flight.
				const ownsLocale = !latestLocaleChoice || (latestLocaleChoice.entered && latestLocaleChoice.locale === language);
				if (ownsLocale && !changingLocale && i18n.language === language && i18n.resolvedLanguage !== language) {
					void i18n.changeLanguage(language);
				}
			},
			(error: Error) => {
				clearTimeout(deadline);
				if (!expired) callback(error, false);
			},
		);
	},
};

// Uses the resolved language, so a failed catalog load does not label English text with the requested language.
function syncDocumentLanguage() {
	if (typeof document !== "undefined") document.documentElement.lang = getLocale();
}

let ready: Promise<unknown> = Promise.resolve();

if (!i18n.isInitialized) {
	i18n.on("languageChanging", () => {
		changingLocale = true;
	});
	i18n.on("languageChanged", () => {
		changingLocale = false;
		syncDocumentLanguage();
	});
	ready = i18n
		.use(lazyCatalogBackend)
		.use(localeDetector)
		.use(initReactI18next)
		.init({
			resources,
			// English is bundled; other languages come from lazyCatalogBackend.
			partialBundledLanguages: true,
			ns: ["common"], // Views request their own catalogs through useTranslation.
			defaultNS: "common",
			// Namespaces are chosen via useTranslation(ns) or { ns }, never a "ns:key" prefix.
			// Keep in sync with CustomTypeOptions in i18next.d.ts.
			nsSeparator: false,
			fallbackLng: DEFAULT_LOCALE,
			supportedLngs: [...supportedLocaleCodes],
			nonExplicitSupportedLngs: false,
			load: "currentOnly",
			interpolation: {
				escapeValue: false,
			},
			react: {
				bindI18nStore: "added",
			},
		});
}

export const i18nReady = ready.catch(() => undefined);

export { NAMESPACES };
export type { I18nNamespace } from "./resources";
export default i18n;