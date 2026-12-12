import { Button } from "@/components/ui/button";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { ModelProvider } from "@/lib/types/config";
import { RbacOperation, RbacResource, useRbac } from "@enterprise/lib";
import { SettingsIcon, Trash } from "lucide-react";
import { useMemo, useState } from "react";
import { useTranslation } from "react-i18next";
import ProviderConfigSheet from "../dialogs/providerConfigSheet";
import ModelProviderKeysTableView from "./modelProviderKeysTableView";

interface Props {
	provider: ModelProvider;
	onRequestDelete?: () => void;
}

export default function ModelProviderConfig({ provider, onRequestDelete }: Props) {
	const { t } = useTranslation("models");
	const [showConfigSheet, setShowConfigSheet] = useState(false);
	const hasDeleteProviderAccess = useRbac(RbacResource.ModelProvider, RbacOperation.Delete);
	const hasUpdateProviderAccess = useRbac(RbacResource.ModelProvider, RbacOperation.Update);

	const showApiKeys = useMemo(() => {
		if (provider.custom_provider_config) {
			return !(provider.custom_provider_config?.is_key_less ?? false);
		}
		return true;
	}, [provider.name, provider.custom_provider_config?.is_key_less]);

	const editConfigButton = (
		<div className="flex shrink-0 items-center gap-2">
			{onRequestDelete && hasDeleteProviderAccess && (
				<Tooltip>
					<TooltipTrigger asChild>
						<Button
							variant="outline"
							size="icon-sm"
							onClick={onRequestDelete}
							className="text-destructive hover:bg-destructive/10 hover:text-destructive"
							aria-label={t("providers.deleteProviderAria")}
							data-testid="provider-delete-btn"
						>
							<Trash className="size-4" />
						</Button>
					</TooltipTrigger>
					<TooltipContent>{t("providers.deleteProviderAria")}</TooltipContent>
				</Tooltip>
			)}
			<Tooltip>
				<TooltipTrigger asChild>
					<Button
						variant="outline"
						size="icon-sm"
						onClick={() => setShowConfigSheet(true)}
						aria-label={hasUpdateProviderAccess ? t("providers.editConfigAria") : t("providers.viewConfigAria")}
					>
						<SettingsIcon className="h-4 w-4" />
					</Button>
				</TooltipTrigger>
				<TooltipContent>{hasUpdateProviderAccess ? t("providers.editConfig") : t("providers.viewConfig")}</TooltipContent>
			</Tooltip>
		</div>
	);

	return (
		<div className="flex w-full flex-col gap-2">
			<ProviderConfigSheet show={showConfigSheet} onCancel={() => setShowConfigSheet(false)} provider={provider} />
			<ModelProviderKeysTableView key={provider.name} provider={provider} headerActions={editConfigButton} isKeyless={!showApiKeys} />
		</div>
	);
}
