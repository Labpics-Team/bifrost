import {
	AlertDialog,
	AlertDialogAction,
	AlertDialogCancel,
	AlertDialogContent,
	AlertDialogDescription,
	AlertDialogFooter,
	AlertDialogHeader,
	AlertDialogTitle,
	AlertDialogTrigger,
} from "@/components/ui/alertDialog";
import { Sheet, SheetContent, SheetHeader, SheetTitle, SheetDescription } from "@/components/ui/sheet";
import { getProviderLabel } from "@/lib/constants/logs";
import { useLocale } from "@/lib/i18n/useLocale";
import type { AdaptiveRouteStatus } from "@/lib/types/adaptiveRouting";
import { IncidentCause } from "./incidentDisplay";
import { Button } from "@/components/ui/button";
import { useClearAdaptiveRoutingConditionMutation } from "@/lib/store/apis/adaptiveRoutingApi";
import { getErrorMessage } from "@/lib/store/apis/baseApi";
import { RbacOperation, RbacResource, useRbac } from "@enterprise/lib";
import { Unlock } from "lucide-react";
import { useTranslation } from "react-i18next";
import { toast } from "sonner";

type ReleaseTarget = { conditionId: string; modelScoped: boolean } | { all: true };
export function ReleaseHoldButton(target: ReleaseTarget) {
	const { t } = useTranslation("observability");
	const { t: common } = useTranslation("common");
	const canUpdate = useRbac(RbacResource.AdaptiveRouter, RbacOperation.Update);
	const [release, { isLoading }] = useClearAdaptiveRoutingConditionMutation();
	async function clearHold() {
		try {
			await release("all" in target ? target : { condition_id: target.conditionId }).unwrap();
			toast.success(t("adaptiveRouting.released"));
		} catch (error) {
			toast.error(getErrorMessage(error));
		}
	}
	if (!canUpdate) return null;
	if ("all" in target) {
		return (
			<AlertDialog>
				<AlertDialogTrigger asChild>
					<Button size="sm" variant="outline" disabled={isLoading} data-testid="adaptive-release-all">
						{t("adaptiveRouting.releaseAll")}
					</Button>
				</AlertDialogTrigger>
				<AlertDialogContent>
					<AlertDialogHeader>
						<AlertDialogTitle>{t("adaptiveRouting.releaseAll")}</AlertDialogTitle>
						<AlertDialogDescription>{t("adaptiveRouting.releaseAllHelp")}</AlertDialogDescription>
					</AlertDialogHeader>
					<AlertDialogFooter>
						<AlertDialogCancel>{common("cancel")}</AlertDialogCancel>
						<AlertDialogAction onClick={() => void clearHold()}>{common("confirm")}</AlertDialogAction>
					</AlertDialogFooter>
				</AlertDialogContent>
			</AlertDialog>
		);
	}
	return (
		<Button
			variant="outline"
			onClick={() => void clearHold()}
			disabled={isLoading}
			data-testid="adaptive-routing-release"
			size="sm"
			title={t(target.modelScoped ? "adaptiveRouting.releaseModel" : "adaptiveRouting.releaseKey")}
		>
			<Unlock className="size-3.5" />
			{t("adaptiveRouting.release")}
		</Button>
	);
}
export function HeldKeys({ routes, now, close }: { routes: AdaptiveRouteStatus[]; now: number; close: () => void }) {
	const { t } = useTranslation("observability");
	const locale = useLocale();
	// A key-wide hold is projected onto every affected model in route status.
	const holds = new Map(routes.flatMap((row) => (row.condition_id ? [[row.condition_id, row] as const] : [])));
	return (
		<Sheet
			open
			onOpenChange={(open) => {
				if (!open) close();
			}}
		>
			<SheetContent className="gap-0 p-0" data-testid="adaptive-held-keys">
				<SheetHeader headerClassName="border-b p-4">
					<SheetTitle>
						{t("adaptiveRouting.heldKeys")} · {holds.size}
					</SheetTitle>
					<SheetDescription>{t("adaptiveRouting.heldHelp")}</SheetDescription>
				</SheetHeader>
				<ul className="min-h-0 flex-1 divide-y overflow-y-auto">
					{Array.from(holds, ([id, row]) => (
						<li key={id} className="flex flex-wrap items-center justify-between gap-3 px-4 py-3 text-sm">
							<div className="min-w-0 space-y-1">
								<div className="font-medium break-words">
									{getProviderLabel(row.provider)} · {row.key_name || row.key_id}
								</div>
								<div>
									{row.hold_scope === "key" ? t("labels.allModels") : row.model} · <IncidentCause cause={row.failure_class} />
								</div>
								{row.held_at && (
									<div className="text-muted-foreground text-xs">
										{t("adaptiveRouting.opened")} · {new Date(row.held_at).toLocaleString(locale)}
									</div>
								)}
								<div className="text-muted-foreground text-xs">
									{row.check_in_progress
										? t("adaptiveRouting.checking")
										: row.hold_until && Date.parse(row.hold_until) > now
											? t("adaptiveRouting.checkAfter", { time: new Date(row.hold_until).toLocaleString(locale) })
											: t("adaptiveRouting.checkEligible")}
								</div>
							</div>
							<ReleaseHoldButton conditionId={id} modelScoped={row.hold_scope === "key_model"} />
						</li>
					))}
					{!holds.size && <li className="text-muted-foreground p-4 text-sm">{t("adaptiveRouting.noHolds")}</li>}
				</ul>
				{holds.size > 0 && (
					<div className="flex justify-end border-t p-4">
						<ReleaseHoldButton all />
					</div>
				)}
			</SheetContent>
		</Sheet>
	);
}