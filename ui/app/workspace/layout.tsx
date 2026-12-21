import { createFileRoute, Outlet, redirect } from "@tanstack/react-router";
import type { WorkspaceLocaleRouteData } from "@/lib/i18n/useWorkspaceLocale";
import { IS_ENTERPRISE } from "@/lib/constants/config";
import { ClientLayout } from "../clientLayout";

function WorkspaceLayout({ children }: { children: React.ReactNode }) {
	return <ClientLayout>{children}</ClientLayout>;
}

function RouteComponent() {
	return (
		<WorkspaceLayout>
			<Outlet />
		</WorkspaceLayout>
	);
}

export const Route = createFileRoute("/workspace")({
	// The mounted notification trigger uses governance labels even with its tray closed.
	staticData: { localeNamespaces: ["shell", "governance"] } satisfies WorkspaceLocaleRouteData,
	beforeLoad: ({ location }) => {
		if (location.pathname === "/workspace" || location.pathname === "/workspace/") {
			// Enterprise lands on the personal Home page; OSS keeps the dashboard.
			throw redirect({ to: IS_ENTERPRISE ? "/workspace/home" : "/workspace/dashboard", replace: true });
		}
	},
	component: RouteComponent,
});