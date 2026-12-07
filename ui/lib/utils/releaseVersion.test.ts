import { describe, expect, it } from "vitest";
import { hasNewerRelease } from "./releaseVersion";

describe("hasNewerRelease", () => {
	it.each([
		["v2.8.0", "v2.8.0+labpics.abcdef", false],
		["v2.8.1", "v2.8.0+labpics.abcdef", true],
		["v2.7.9", "v2.8.0+labpics.abcdef", false],
		["v2.8.0", "v2.8.0-rc.1", true],
		["v2.8.0-rc.2", "v2.8.0", false],
		["v2.8.0-rc.10", "v2.8.0-rc.2", true],
		["v2.8.0+another", "v2.8.0+labpics.abcdef", false],
		["not a release", "v2.8.0", false],
		["v2.8.0", "unknown", false],
	] as const)("compares %s against %s", (latest, running, expected) => {
		expect(hasNewerRelease(latest, running)).toBe(expected);
	});
});
