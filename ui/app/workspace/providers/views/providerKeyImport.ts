// Keep parsing local to the browser. The server validates the native key
// configuration and commits the entire import, or none of it.
type KeyInput = Record<string, unknown>;
export type ImportFormat = "text" | "csv" | "json";
export const MAX_PROVIDER_KEY_BATCH_SIZE = 1000;
export const MAX_PROVIDER_KEY_IMPORT_BYTES = 2 * 1024 * 1024;

function isObject(value: unknown): value is KeyInput {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

// CSV fields may be quoted, including escaped quotes and embedded newlines.
function csvRows(text: string): string[][] {
	const rows: string[][] = [];
	let row: string[] = [],
		field = "",
		quoted = false,
		closed = false;
	for (let i = 0; i < text.length; i++) {
		const char = text[i];
		if (quoted) {
			if (char === '"') {
				if (text[i + 1] === '"') {
					field += '"';
					i++;
				} else {
					quoted = false;
					closed = true;
				}
			} else field += char;
		} else if (char === "," || char === "\n" || char === "\r") {
			row.push(field);
			field = "";
			closed = false;
			if (char !== ",") {
				if (row.some((cell) => cell.trim())) rows.push(row);
				row = [];
				if (char === "\r" && text[i + 1] === "\n") i++;
			}
		} else if (char === '"' && !field && !closed) {
			quoted = true;
		} else {
			if (closed || char === '"') throw new Error("csv");
			field += char;
		}
	}
	if (quoted) throw new Error("csv");
	row.push(field);
	if (row.some((cell) => cell.trim())) rows.push(row);
	return rows;
}

function readCsv(text: string): KeyInput[] {
	const [header, ...rows] = csvRows(text);
	if (!header) return [];
	const columns = header.map((name) => name.trim().toLowerCase());
	const allowed = new Set([
		"value",
		"name",
		"weight",
		"enabled",
		"models",
		"blacklisted_models",
		"use_for_batch_api",
		"service_tier",
		"config",
	]);
	if (!columns.includes("value") || columns.some((column) => !allowed.has(column)) || new Set(columns).size !== columns.length)
		throw new Error("csv");
	return rows.map((row) => {
		if (row.length !== columns.length) throw new Error("csv");
		const result: KeyInput = {};
		let nested: KeyInput = {};
		for (let i = 0; i < columns.length; i++) {
			const name = columns[i],
				value = row[i].trim();
			if (!value) continue;
			switch (name) {
				case "config": {
					const config: unknown = JSON.parse(value);
					if (!isObject(config)) throw new Error("csv");
					nested = config;
					break;
				}
				case "weight":
					result[name] = Number(value);
					break;
				case "enabled":
				case "use_for_batch_api":
					if (value !== "true" && value !== "false") throw new Error("csv");
					result[name] = value === "true";
					break;
				case "models":
				case "blacklisted_models":
					result[name] = value
						.split("|")
						.map((model) => model.trim())
						.filter(Boolean);
					break;
				default:
					result[name] = value;
			}
		}
		return { ...nested, ...result };
	});
}

export function parseProviderKeyImport(text: string, format: ImportFormat, defaults: KeyInput): KeyInput[] {
	if (text.length > MAX_PROVIDER_KEY_IMPORT_BYTES || new TextEncoder().encode(text).length > MAX_PROVIDER_KEY_IMPORT_BYTES)
		throw new Error("size");
	const source = text.replace(/^\uFEFF/, "").trim();
	if (!source) return [];
	let entries: unknown[],
		fileDefaults: KeyInput = {};
	if (format === "text")
		entries = source
			.split(/\r\n|\n|\r/)
			.map((value) => value.trim())
			.filter(Boolean);
	else if (format === "csv") entries = readCsv(source);
	else {
		const data: unknown = JSON.parse(source);
		if (Array.isArray(data)) entries = data;
		else if (isObject(data) && Array.isArray(data.keys)) {
			if (data.defaults !== undefined && !isObject(data.defaults)) throw new Error("json");
			entries = data.keys;
			fileDefaults = isObject(data.defaults) ? data.defaults : {};
		} else throw new Error("json");
	}
	if (!entries.length || entries.length > MAX_PROVIDER_KEY_BATCH_SIZE) throw new Error("count");
	const result = entries.map((entry) => {
		if (typeof entry !== "string" && !isObject(entry)) throw new Error("entry");
		const row = { ...defaults, ...fileDefaults, ...(typeof entry === "string" ? { value: entry.trim() } : entry) };
		if ("id" in row || "config_hash" in row || "status" in row || "description" in row) throw new Error("entry");
		if (row.name !== undefined && typeof row.name !== "string") throw new Error("entry");
		if (typeof row.weight !== "number" || !Number.isFinite(row.weight) || row.weight < 0) throw new Error("entry");
		if (row.enabled !== undefined && typeof row.enabled !== "boolean") throw new Error("entry");
		if (typeof row.value === "string" && !row.value.trim()) throw new Error("entry");
		return row;
	});
	const names = new Set<string>(),
		configs = new Set<string>();
	for (const row of result) {
		const { name, ...config } = row;
		const explicit = typeof name === "string" ? name.trim() : "";
		// Exact duplicate detection is authoritative on the server, including
		// nested credential configurations. Here only reject repeated text keys.
		if (explicit && names.has(explicit)) throw new Error("duplicate");
		if (explicit) names.add(explicit);
		if (typeof config.value === "string" && Object.values(config).every((v) => typeof v !== "object" || Array.isArray(v))) {
			const signature = JSON.stringify(Object.entries(config).sort(([a], [b]) => a.localeCompare(b)));
			if (configs.has(signature)) throw new Error("duplicate");
			configs.add(signature);
		}
	}
	return result;
}

export function maskedImportValue(value: unknown): string {
	const secret = typeof value === "string" ? value : isObject(value) && typeof value.value === "string" ? value.value : "";
	return secret.length > 8 ? "••••" + secret.slice(-4) : "••••";
}
