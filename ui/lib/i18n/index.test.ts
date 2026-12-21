import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const documentElement = { lang: "" };
// The real detector checks storage support once. Keep the fake available across cases.
const saved = new Map<string, string>();
const writes: string[] = [];
const localStorage = {
	getItem: (key: string) => saved.get(key) ?? null,
	setItem: (key: string, value: string) => {
		saved.set(key, value);
		if (key === "bifrost.locale") writes.push(value);
	},
	removeItem: (key: string) => saved.delete(key),
};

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
	saved.clear();
	writes.length = 0;
	vi.stubGlobal("window", { localStorage });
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

	it("restores the native catalog list when a listener registers another view and changes the choice", async () => {
		const french = Promise.withResolvers<void>();
		const {
			default: i18n,
			changeLocale,
			i18nReady,
		} = await loadI18n(async (lang, ns) => {
			if (lang === "fr" && ns === "common") await french.promise;
		});
		await i18nReady;
		await i18n.loadNamespaces(["config", "shell"]);
		const registered = i18n.options.ns;
		const shell = { current: () => ({ namespaces: ["shell"] as const, complete: true }) };
		let newer!: ReturnType<typeof changeLocale>;
		const replaceRussian = (language: string) => {
			if (language !== "ru") return;
			i18n.off("languageChanging", replaceRussian);
			void i18n.loadNamespaces("mcp");
			newer = changeLocale("fr", shell);
			throw new Error("interrupted language listener");
		};
		i18n.on("languageChanging", replaceRussian);

		try {
			await expect(changeLocale("ru", shell)).resolves.toBe("en");
			expect(i18n.options.ns).toBe(registered);
			expect(i18n.options.ns).toEqual(["common", "config", "shell", "mcp"]);
			expect(documentElement.lang).toBe("en");

			french.resolve();
			await expect(newer).resolves.toBe("fr");
			expect(i18n.options.ns).toBe(registered);
			expect(documentElement.lang).toBe("fr");
			expect(writes).toEqual(["ru", "fr"]);
		} finally {
			i18n.off("languageChanging", replaceRussian);
			french.resolve();
		}
	});

	it("keeps the previous Settings language while the latest choice loads", async () => {
		const russianRequested = Promise.withResolvers<void>();
		const russianResponse = Promise.withResolvers<void>();
		let russianReads = 0;
		const {
			default: i18n,
			changeLocale,
			getLocale,
			i18nReady,
		} = await loadI18n(async (lang, ns) => {
			if (lang !== "ru" || ns !== "config") return;
			russianReads++;
			russianRequested.resolve();
			await russianResponse.promise;
		});
		await i18nReady;
		await changeLocale("fr");
		await i18n.loadNamespaces("config");
		const heading = () => i18n.t("clientSettings.title", { ns: "config" });

		vi.useFakeTimers();
		try {
			const russian = changeLocale("ru", { current: () => ({ namespaces: ["shell", "config"], complete: true }) });
			await russianRequested.promise;
			await vi.advanceTimersByTimeAsync(3000);
			expect(getLocale()).toBe("fr");
			expect(heading()).toBe("Paramètres client");

			await expect(changeLocale("en", { current: () => ({ namespaces: ["shell", "config"], complete: true }) })).resolves.toBe("en");
			russianResponse.resolve();
			await expect(russian).resolves.toBe("en");
			expect(heading()).toBe("Client Settings");
			expect(russianReads).toBe(1);
		} finally {
			russianResponse.resolve();
		}
	});

	it("preserves the most recent language choice across tabs", async () => {
		saved.set("bifrost.locale", "fr");
		const russianRequested = Promise.withResolvers<void>();
		const russianResponse = Promise.withResolvers<void>();
		const older = await loadI18n(async (lang, ns) => {
			if (lang !== "ru" || ns !== "config") return;
			russianRequested.resolve();
			await russianResponse.promise;
		});
		await older.i18nReady;
		await older.default.loadNamespaces("config");
		const newer = await loadI18n();
		await newer.i18nReady;
		await newer.default.loadNamespaces("config");
		expect([older.getLocale(), newer.getLocale()]).toEqual(["fr", "fr"]);
		writes.length = 0;

		vi.useFakeTimers();
		try {
			const slower = older.changeLocale("ru", { current: () => ({ namespaces: ["shell", "config"], complete: true }) });
			await russianRequested.promise;
			await expect(newer.changeLocale("en", { current: () => ({ namespaces: ["shell", "config"], complete: true }) })).resolves.toBe("en");
			await vi.advanceTimersByTimeAsync(3000);
			expect(older.getLocale()).toBe("fr");
			russianResponse.resolve();
			await expect(slower).resolves.toBe("ru");
			expect(newer.getLocale()).toBe("en");
			expect(saved.get("bifrost.locale")).toBe("en");
			expect(writes).toEqual(["ru", "en"]);
		} finally {
			russianResponse.resolve();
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