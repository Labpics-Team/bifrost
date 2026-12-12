import { describe, expect, it } from "vitest";
import { matchesProviderKey } from "./providerKeyFilter";

describe("Provider key filters", () => {
	it("combines availability and model discovery independently", () => {
		const key = { name: "Primary", enabled: false, status: "list_models_failed" } as const;
		expect(matchesProviderKey(key, "", "disabled", "list_models_failed")).toBe(true);
		expect(matchesProviderKey(key, "", "enabled", "list_models_failed")).toBe(false);
		expect(matchesProviderKey(key, "", "disabled", "success")).toBe(false);
	});

	it("finds keys and models without overriding either filter", () => {
		const key = { name: "Primary", models: ["GPT-5"], status: "success" as const };
		expect(matchesProviderKey(key, " gpt ", "enabled", "success")).toBe(true);
		expect(matchesProviderKey(key, "PRIMARY", "all", "all")).toBe(true);
		expect(matchesProviderKey(key, "gpt", "disabled", "all")).toBe(false);
		expect(matchesProviderKey(key, "other", "all", "all")).toBe(false);
	});

	it("treats a missing discovery result as unchecked, not failed", () => {
		expect(matchesProviderKey({ name: "New" }, "", "enabled", "unknown")).toBe(true);
		expect(matchesProviderKey({ name: "New" }, "", "all", "list_models_failed")).toBe(false);
		expect(matchesProviderKey({ name: "New", status: "unknown" }, "", "all", "unknown")).toBe(true);
	});
});
