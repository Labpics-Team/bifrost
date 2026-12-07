import { gt, valid } from "semver";

export function hasNewerRelease(latestVersion: string, runningVersion: string): boolean {
	const latest = valid(latestVersion);
	const running = valid(runningVersion);
	return latest !== null && running !== null && gt(latest, running);
}
