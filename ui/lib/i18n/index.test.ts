import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const documentElement = { lang: "" };

// Catalogs for "de" fail to load, so i18next falls back to English for that selection.
async function loadI18n(beforeLoad?: (lang: string, ns: string) => Promise<void>) {
	vi.resetModules();
	vi.doMock("i18next", async (importOriginal) => {
		const actual = await importOriginal<typeof import("i18next")>();
		return { ...actual, default: actual.default.createInstance() };
	});
	vi.stubGlobal("document", { documentElement });
	vi.doMock("./resources", async (importOriginal) => {
		const actual = await importOriginal<typeof import("./resources")>();
		return {
			...actual,
			loadCatalog: async (lang: string, ns: string) => {
				await beforeLoad?.(lang, ns);
				if (lang === "de") throw new Error("offline");
				return actual.loadCatalog(lang, ns);
			},
		};
	});
	return import("./index");
}

beforeEach(() => {
	documentElement.lang = "";
});

afterEach(() => {
	vi.useRealTimers();
	vi.doUnmock("i18next");
	vi.doUnmock("./resources");
	vi.unstubAllGlobals();
	vi.resetModules();
});

describe("document language", () => {
	it("follows the active language", async () => {
		const { changeLocale, i18nReady } = await loadI18n();
		await i18nReady;
		await changeLocale("ja");
		expect(documentElement.lang).toBe("ja");
	});

	it("stays on the displayed language when the requested catalogs fail to load", async () => {
		const { changeLocale, i18nReady } = await loadI18n();
		await i18nReady;
		await changeLocale("ja");
		await changeLocale("de");
		expect(documentElement.lang).toBe("en");
	});

	it("loads a view's translations without making them a startup dependency", async () => {
		const settingsRequested = Promise.withResolvers<"settings requested">();
		const settingsResponse = Promise.withResolvers<void>();
		const {
			default: i18n,
			changeLocale,
			i18nReady,
		} = await loadI18n(async (lang, ns) => {
			if (lang === "ru" && ns === "config") {
				settingsRequested.resolve("settings requested");
				await settingsResponse.promise;
			}
		});
		await i18nReady;
		try {
			expect(await Promise.race([changeLocale("ru"), settingsRequested.promise])).toBe("ru");
			const settingsReady = i18n.loadNamespaces("config");
			await settingsRequested.promise;
			expect(i18n.hasResourceBundle("ru", "config")).toBe(false);
			settingsResponse.resolve();
			await settingsReady;
			expect(i18n.t("saveChanges", { ns: "config" })).toBe("Сохранить изменения");
		} finally {
			settingsResponse.resolve();
		}
	});

	it("recovers a timed-out catalog without undoing a pending language choice", async () => {
		const ru = { requested: Promise.withResolvers<void>(), response: Promise.withResolvers<void>() };
		const fr = { requested: Promise.withResolvers<void>(), response: Promise.withResolvers<void>() };
		const {
			default: i18n,
			changeLocale,
			i18nReady,
		} = await loadI18n(async (lang, ns) => {
			if (ns !== "common" || (lang !== "ru" && lang !== "fr")) return;
			const catalog = lang === "ru" ? ru : fr;
			catalog.requested.resolve();
			await catalog.response.promise;
		});
		await i18nReady;
		vi.useFakeTimers();
		try {
			const stalled = changeLocale("ru");
			await ru.requested.promise;
			await vi.advanceTimersByTimeAsync(3000);
			await expect(stalled).resolves.toBe("en");

			const french = changeLocale("fr");
			await fr.requested.promise;
			const lateRussianReady = new Promise<void>((ready) =>
				i18n.store.on("added", (lang, ns) => {
					if (lang === "ru" && ns === "common") ready();
				}),
			);
			ru.response.resolve();
			await lateRussianReady;
			expect(i18n.hasResourceBundle("ru", "common")).toBe(true);
			expect(documentElement.lang).toBe("en");

			fr.response.resolve();
			await expect(french).resolves.toBe("fr");
			expect(documentElement.lang).toBe("fr");
		} finally {
			ru.response.resolve();
			fr.response.resolve();
		}
	});
});
