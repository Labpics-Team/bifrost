import { Button } from "@/components/ui/button";
import { useClearAdaptiveRoutingConditionMutation } from "@/lib/store/apis/adaptiveRoutingApi";
import { getErrorMessage } from "@/lib/store/apis/baseApi";
import { RbacOperation, RbacResource, useRbac } from "@enterprise/lib";
import { Unlock } from "lucide-react";
import { useTranslation } from "react-i18next";
import { toast } from "sonner";

export function ReleaseHoldButton({ conditionId, modelScoped }: { conditionId: string; modelScoped: boolean }) {
	const { t } = useTranslation("observability");
	const canUpdate = useRbac(RbacResource.AdaptiveRouter, RbacOperation.Update);
	const [release, { isLoading }] = useClearAdaptiveRoutingConditionMutation();
	async function clearHold() {
		try {
			await release({ condition_id: conditionId }).unwrap();
			toast.success(t("adaptiveRouting.released"));
		} catch (error) {
			toast.error(getErrorMessage(error));
		}
	}
	if (!canUpdate) return null;
	return (
		<Button
			variant="outline"
			onClick={() => void clearHold()}
			disabled={isLoading}
			data-testid="adaptive-routing-release"
			title={t(modelScoped ? "adaptiveRouting.releaseModel" : "adaptiveRouting.releaseKey")}
		>
			<Unlock className="size-3.5" />
			{t("adaptiveRouting.release")}
		</Button>
	);
}