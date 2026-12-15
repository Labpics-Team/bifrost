import {
	AlertDialog,
	AlertDialogCancel,
	AlertDialogContent,
	AlertDialogDescription,
	AlertDialogFooter,
	AlertDialogHeader,
	AlertDialogTitle,
} from "@/components/ui/alertDialog";
import { useLocale } from "@/lib/i18n/useLocale";
import { useGetLogsStatsQuery } from "@/lib/store/apis/logsApi";
import { getErrorMessage, useDeleteProviderMutation } from "@/lib/store";
import { ModelProvider, type ModelProviderKey } from "@/lib/types/config";
import { RbacOperation, RbacResource, useRbac } from "@enterprise/lib";
import { Button } from "@/components/ui/button";
import { Link } from "@tanstack/react-router";
import { toast } from "sonner";
import { useTranslation } from "react-i18next";

export function RemovalImpact({ provider, keys }: { provider: string; keys?: ModelProviderKey[] }) {
	const { t } = useTranslation("models");
	const { t: logs } = useTranslation("observability");
	const locale = useLocale();
	const canReadLogs = useRbac(RbacResource.Logs, RbacOperation.View);
	const multiple = keys && keys.length > 1;
	const filters = { providers: [provider], period: "24h" };
	const { currentData } = useGetLogsStatsQuery(
		{ filters: { ...filters, selected_key_ids: keys?.map((key) => key.id) } },
		{ skip: !canReadLogs || multiple, refetchOnMountOrArgChange: true },
	);
	const count = currentData?.total_requests;
	// Each link stays usable even for a batch of hundreds of keys.
	const viewLogs = (key?: ModelProviderKey) =>
		canReadLogs && (
			<Link
				to="/workspace/logs"
				search={{ ...filters, selected_key_ids: key && [key.id], grouped: true, polling: false }}
				className="shrink-0 underline underline-offset-4"
				target="_blank"
				rel="noopener noreferrer"
			>
				{t("virtualKeys.viewLogs")}
			</Link>
		);
	return (
		<div className="space-y-2 text-sm">
			<p className="font-medium break-all">{provider}</p>
			{keys && (
				<ul className="max-h-40 overflow-y-auto rounded-md border text-left">
					{keys.map((key) => (
						<li key={key.id} className="flex items-center justify-between gap-2 border-b px-3 py-1.5 break-all last:border-b-0">
							{key.name || key.id}
							{multiple && viewLogs(key)}
						</li>
					))}
				</ul>
			)}
			<p className="text-muted-foreground">{t("providers.sessionAccess")}</p>
			{canReadLogs && !multiple && (
				<div className="flex items-center justify-between gap-2">
					<span className="truncate">
						{logs("adaptiveRouting.historyRanges.24h")}
						{!!count && ` · ${logs("dashboard.rankings.requestsCount", { count, formattedCount: count.toLocaleString(locale) })}`}
					</span>
					{viewLogs(keys?.[0])}
				</div>
			)}
		</div>
	);
}

interface Props {
	onCancel: () => void;
	onDelete: () => void;
	provider: ModelProvider;
}

export default function ConfirmDeleteProviderDialog({ onCancel, onDelete, provider }: Props) {
	const { t } = useTranslation("models");
	const { t: tc } = useTranslation("common");
	const [deleteProvider, { isLoading: isDeletingProvider }] = useDeleteProviderMutation();
	const hasDeleteAccess = useRbac(RbacResource.ModelProvider, RbacOperation.Delete);

	const onDeleteHandler = () => {
		deleteProvider(provider.name)
			.unwrap()
			.then(() => {
				onDelete();
			})
			.catch((err) => {
				toast.error(t("providers.failedToDelete"), {
					description: getErrorMessage(err),
				});
			});
	};

	return (
		<AlertDialog
			open
			onOpenChange={(open) => {
				if (!open && !isDeletingProvider) onCancel();
			}}
		>
			<AlertDialogContent>
				<AlertDialogHeader>
					<AlertDialogTitle>{t("providers.deleteTitle")}</AlertDialogTitle>
					<AlertDialogDescription>{t("providers.deleteDescription")}</AlertDialogDescription>
					<RemovalImpact provider={provider.name} />
				</AlertDialogHeader>
				<AlertDialogFooter>
					<AlertDialogCancel disabled={isDeletingProvider}>{tc("cancel")}</AlertDialogCancel>
					<Button variant="destructive" onClick={onDeleteHandler} disabled={isDeletingProvider || !hasDeleteAccess}>
						{isDeletingProvider ? t("providers.deleting") : tc("delete")}
					</Button>
				</AlertDialogFooter>
			</AlertDialogContent>
		</AlertDialog>
	);
}