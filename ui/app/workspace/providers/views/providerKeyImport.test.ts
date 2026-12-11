import { describe, expect, it } from "vitest";
import { MAX_PROVIDER_KEY_BATCH_SIZE, MAX_PROVIDER_KEY_IMPORT_BYTES, maskedImportValue, parseProviderKeyImport } from "./providerKeyImport";

const defaults = { weight: 1, models: ["*"], enabled: true };

describe("provider key import", () => {
	it("reads 100 keys without manual names", () => {
		const rows = Array.from({ length: 100 }, (_, i) => "synthetic-" + i);
		const keys = parseProviderKeyImport(rows.join("\r\n"), "text", defaults);
		expect(keys).toHaveLength(100);
		expect(keys[99]).toEqual({ ...defaults, value: "synthetic-99" });
	});
	it("supports quoted CSV and explicit field precedence", () => {
		const csv = 'value,config,name,models,weight\r\nsynthetic,"{""weight"":0.5}","name, with ""quotes""",a|b,0.3';
		expect(parseProviderKeyImport(csv, "csv", defaults)).toEqual([
			{ ...defaults, value: "synthetic", name: 'name, with "quotes"', models: ["a", "b"], weight: 0.3 },
		]);
	});
	it("retains provider-specific native JSON", () => {
		const config = { vertex_key_config: { project_id: "example" }, weight: 0.4 };
		expect(parseProviderKeyImport(JSON.stringify({ defaults: { enabled: false }, keys: [config] }), "json", defaults)).toEqual([
			{ ...defaults, ...config, enabled: false },
		]);
	});
	it("accepts the batch limit and rejects one extra row", () => {
		const entries = Array.from({ length: MAX_PROVIDER_KEY_BATCH_SIZE }, (_, i) => `synthetic-${i}`);
		expect(parseProviderKeyImport(entries.join("\r"), "text", defaults)).toHaveLength(MAX_PROVIDER_KEY_BATCH_SIZE);
		expect(() => parseProviderKeyImport(entries.join("\n") + "\nextra", "text", defaults)).toThrow("count");
	});
	it("enforces the import limit in UTF-8 bytes", () => {
		expect(() => parseProviderKeyImport("é".repeat(MAX_PROVIDER_KEY_IMPORT_BYTES / 2 + 1), "text", defaults)).toThrow("size");
	});
	it("keeps the difference between an empty allowlist and the default wildcard", () => {
		const input = JSON.stringify([{ value: "first", models: [] }, { value: "second" }]);
		expect(parseProviderKeyImport(input, "json", defaults).map((key) => key.models)).toEqual([[], ["*"]]);
	});
	it("rejects duplicate, invalid or identity-bearing rows", () => {
		expect(() => parseProviderKeyImport("same\nsame", "text", defaults)).toThrow();
		expect(() => parseProviderKeyImport('value,name\nsecret,"unterminated', "csv", defaults)).toThrow();
		expect(() => parseProviderKeyImport('[{"value":"secret","id":"existing"}]', "json", defaults)).toThrow();
		expect(() => parseProviderKeyImport('[{"value":"secret","weight":-2}]', "json", defaults)).toThrow();
	});
	it("never previews the full secret", () => {
		expect(maskedImportValue("short")).not.toContain("short");
		expect(maskedImportValue("synthetic-secret-1234")).toBe("••••1234");
	});
});
