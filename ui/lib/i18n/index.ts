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

let latestLocaleChoice: { locale: SupportedLocale; entered: boolean; pending: boolean } | undefined;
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

export async function changeLocale(locale: SupportedLocale, visibleNamespaces: readonly I18nNamespace[] = []): Promise<SupportedLocale> {
	const choice = { locale, entered: false, pending: true };
	latestLocaleChoice = choice;
	localeDetector.cacheUserLanguage(locale, ["localStorage"]);
	publishLocaleSelection();

	try {
		if (visibleNamespaces.length > 0) {
			// Invalidate an older native change without replacing the displayed language.
			if (changingLocale) void i18n.changeLanguage(getLocale());
			try {
				const namespaces = [...new Set<I18nNamespace>(["common", ...visibleNamespaces])];
				await Promise.all(
					namespaces.map(async (namespace) => {
						if (i18n.hasResourceBundle(locale, namespace)) return;
						const catalog = await loadCatalog(locale, namespace);
						if (latestLocaleChoice === choice && !i18n.hasResourceBundle(locale, namespace)) {
							i18n.addResourceBundle(locale, namespace, catalog);
						}
					}),
				);
			} catch {
				return getLocale();
			}
		}

		if (latestLocaleChoice === choice) {
			choice.entered = true;
			await i18n.changeLanguage(locale);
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