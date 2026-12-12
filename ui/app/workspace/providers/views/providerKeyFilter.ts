import type { ModelProviderKey } from "@/lib/types/config";

export type KeyAvailability = "all" | "enabled" | "disabled";
export type KeyDiscovery = "all" | "success" | "list_models_failed" | "unknown";

export function matchesProviderKey(
	key: Pick<ModelProviderKey, "name" | "models" | "enabled" | "status">,
	search: string,
	availability: KeyAvailability,
	discovery: KeyDiscovery,
): boolean {
	const query = search.trim().toLowerCase();
	const matches = !query || [key.name, ...(key.models ?? [])].some((value) => value.toLowerCase().includes(query));
	const enabled = key.enabled !== false;
	return (
		matches &&
		(availability === "all" || (availability === "enabled" ? enabled : !enabled)) &&
		(discovery === "all" || (key.status ?? "unknown") === discovery)
	);
}
