import { describe, expect, it } from "vitest";
import { hasNewerRelease } from "./releaseVersion";

const tree = "0123456789abcdef0123456789abcdef01234567";

describe("hasNewerRelease", () => {
	it.each([
		["v2.8.0", "v2.8.0-labpics-" + tree, false],
		["v2.8.1", "v2.8.0-labpics-" + tree, true],
		["v2.7.9", "v2.8.0-labpics-" + tree, false],
		["v2.8.0", "v2.8.0-rc.1-labpics-" + tree, true],
		["v2.8.0", "v2.8.0-labpics-preview", true],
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
