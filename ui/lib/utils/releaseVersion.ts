import { gt, valid } from "semver";

export function hasNewerRelease(latestVersion: string, runningVersion: string): boolean {
	const latest = valid(latestVersion);
	// Infra appends the source tree to the upstream version. The tree
	// identifies the build, not a prerelease of the upstream version.
	const running = valid(runningVersion.replace(/-labpics-[0-9a-f]{40}$/, ""));
	return latest !== null && running !== null && gt(latest, running);
}
