import { describe, expect, it } from "vitest";
import { maskedImportValue, parseProviderKeyImport } from "./providerKeyImport";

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