import { createFileRoute } from "@tanstack/react-router";
import type { WorkspaceLocaleRouteData } from "@/lib/i18n/useWorkspaceLocale";
import ClientSettingsPage from "./page";

export const Route = createFileRoute("/workspace/config/client-settings")({
	staticData: { localeNamespaces: ["config"], completeLocaleScope: true } satisfies WorkspaceLocaleRouteData,
	component: ClientSettingsPage,
});