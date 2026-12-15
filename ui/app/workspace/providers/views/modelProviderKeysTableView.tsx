import {
	AlertDialog,
	AlertDialogCancel,
	AlertDialogContent,
	AlertDialogDescription,
	AlertDialogFooter,
	AlertDialogHeader,
	AlertDialogTitle,
} from "@/components/ui/alertDialog";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Button } from "@/components/ui/button";
import { CardHeader, CardTitle } from "@/components/ui/card";
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from "@/components/ui/dropdownMenu";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Switch } from "@/components/ui/switch";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { getErrorMessage } from "@/lib/store";
import {
	useBatchProviderKeysMutation,
	type ProviderKeyBatchChange,
	useDeleteProviderKeyMutation,
	useGetProviderKeysQuery,
	useRefreshProviderKeyModelsMutation,
	useRefreshProviderModelsMutation,
	useUpdateProviderKeyMutation,
} from "@/lib/store/apis/providersApi";
import { ModelProvider, type ModelProviderKey } from "@/lib/types/config";
import { cn } from "@/lib/utils";
import { RbacOperation, RbacResource, useRbac } from "@enterprise/lib";
import { AlertCircle, CheckCircle2, EllipsisIcon, PencilIcon, PlusIcon, RefreshCwIcon, TrashIcon, UploadIcon, XIcon } from "lucide-react";
import { ReactNode, useEffect, useRef, useState } from "react";
import { toast } from "sonner";
import { RemovalImpact } from "../dialogs/confirmDeleteProviderDialog";
import { BulkProviderKeySheet } from "../dialogs/bulkProviderKeySheet";
import AddNewKeySheet from "../dialogs/addNewKeySheet";
import { useTranslation } from "react-i18next";
import { MAX_PROVIDER_KEY_BATCH_SIZE } from "./providerKeyImport";
import { matchesProviderKey, type KeyAvailability, type KeyDiscovery } from "./providerKeyFilter";

interface Props {
	className?: string;
	provider: ModelProvider;
	headerActions?: ReactNode;
	isKeyless?: boolean;
}

function ProviderKeyActionsMenu({
	keyId,
	hasUpdateAccess,
	hasDeleteAccess,
	onEdit,
	onDelete,
}: {
	keyId: string;
	hasUpdateAccess: boolean;
	hasDeleteAccess: boolean;
	onEdit: (keyId: string) => void;
	onDelete: (keyId: string) => void;
}) {
	const { t } = useTranslation("models");
	const { t: tc } = useTranslation("common");
	const [isOpen, setIsOpen] = useState(false);

	return (
		<DropdownMenu open={isOpen} onOpenChange={setIsOpen}>
			<DropdownMenuTrigger asChild>
				<Button
					onClick={(e) => e.stopPropagation()}
					variant="ghost"
					size="icon-sm"
					aria-label={t("providers.keyActions")}
					data-testid="key-actions-trigger"
				>
					<EllipsisIcon className="h-5 w-5" aria-hidden="true" />
				</Button>
			</DropdownMenuTrigger>
			<DropdownMenuContent align="end">
				<DropdownMenuItem
					onSelect={(e) => {
						e.preventDefault();
						onEdit(keyId);
						setIsOpen(false);
					}}
					disabled={!hasUpdateAccess}
				>
					<PencilIcon className="mr-1 h-4 w-4" />
					{tc("edit")}
				</DropdownMenuItem>
				<DropdownMenuItem
					variant="destructive"
					onSelect={(e) => {
						e.preventDefault();
						onDelete(keyId);
						setIsOpen(false);
					}}
					disabled={!hasDeleteAccess}
				>
					<TrashIcon className="mr-1 h-4 w-4" />
					{tc("delete")}
				</DropdownMenuItem>
			</DropdownMenuContent>
		</DropdownMenu>
	);
}

export default function ModelProviderKeysTableView({ provider, className, headerActions, isKeyless }: Props) {
	const { t } = useTranslation("models");
	const { t: tc } = useTranslation("common");
	const providerName = provider.name?.toLowerCase() ?? "";
	const isVLLM = providerName === "vllm";
	const isOllamaOrSGL = providerName === "ollama" || providerName === "sgl";
	const entityLabel = t(isVLLM ? "providers.entityModel" : isOllamaOrSGL ? "providers.entityServer" : "providers.entityKey");
	const entityLabelPlural = t(isVLLM ? "providers.entityModels" : isOllamaOrSGL ? "providers.entityServers" : "providers.entityKeys");
	const EntityLabel = t(isVLLM ? "providers.entityModelCap" : isOllamaOrSGL ? "providers.entityServerCap" : "providers.entityKeyCap");
	const hasCreateProviderAccess = useRbac(RbacResource.ModelProvider, RbacOperation.Create);
	const hasUpdateProviderAccess = useRbac(RbacResource.ModelProvider, RbacOperation.Update);
	const hasDeleteProviderAccess = useRbac(RbacResource.ModelProvider, RbacOperation.Delete);
	const [updateProviderKey, { isLoading: isUpdatingProviderKey }] = useUpdateProviderKeyMutation();
	const [deleteProviderKey, { isLoading: isDeletingProviderKey }] = useDeleteProviderKeyMutation();
	const [refreshProviderModels, { isLoading: isRefreshingProvider }] = useRefreshProviderModelsMutation();
	const [refreshProviderKeyModels] = useRefreshProviderKeyModelsMutation();
	const { currentData: keys = [] } = useGetProviderKeysQuery(provider.name);
	const isMutatingProviderKey = isUpdatingProviderKey || isDeletingProviderKey;
	const [togglingKeyIds, setTogglingKeyIds] = useState<Set<string>>(new Set());
	const [refreshingKeyIds, setRefreshingKeyIds] = useState<Set<string>>(new Set());
	const [showAddNewKeyDialog, setShowAddNewKeyDialog] = useState<{ show: boolean; keyId: string | null } | undefined>(undefined);
	const [deleteKey, setDeleteKey] = useState<ModelProviderKey>();

	const [batchProviderKeys, { isLoading: isBatchPending }] = useBatchProviderKeysMutation();
	const [selected, setSelected] = useState<Set<string>>(new Set());
	const [search, setSearch] = useState("");
	const [availability, setAvailability] = useState<KeyAvailability>("all");
	const [discovery, setDiscovery] = useState<KeyDiscovery>("all");
	const [batchSheet, setBatchSheet] = useState<{ mode: "import" } | { mode: "edit"; keys: ModelProviderKey[] } | null>(null);
	const [deleteSelection, setDeleteSelection] = useState<ModelProviderKey[] | null>(null);
	const batchInFlight = useRef(false);
	const drag = useRef<{ order: string[]; last: number; checked: boolean; y: number; pointerId: number } | null>(null);
	const anchor = useRef<string | null>(null);
	const visible = keys.filter((key) => matchesProviderKey(key, search, availability, discovery));
	const filtersActive = Boolean(search.trim() || availability !== "all" || discovery !== "all");
	const visibleIds = visible.map((key) => key.id);
	const selectedKeys = visible.filter((key) => selected.has(key.id));
	const ids = selectedKeys.map((key) => key.id);
	const selectionOverLimit = ids.length > MAX_PROVIDER_KEY_BATCH_SIZE;
	const canSelect = hasCreateProviderAccess || hasUpdateProviderAccess || hasDeleteProviderAccess;
	const clearSelection = () => {
		setSelected(new Set());
		anchor.current = null;
		drag.current = null;
	};
	const applyRange = (from: number, to: number, checked: boolean) => {
		const range = visibleIds.slice(Math.min(from, to), Math.max(from, to) + 1);
		setSelected((previous) => {
			const next = new Set(previous);
			for (const id of range) {
				if (checked) next.add(id);
				else next.delete(id);
			}
			return next;
		});
	};
	useEffect(() => {
		const stop = () => {
			drag.current = null;
		};
		window.addEventListener("pointerup", stop);
		window.addEventListener("pointercancel", stop);
		window.addEventListener("blur", stop);
		return () => {
			window.removeEventListener("pointerup", stop);
			window.removeEventListener("pointercancel", stop);
			window.removeEventListener("blur", stop);
		};
	}, []);
	const runBatch = async (change: ProviderKeyBatchChange) => {
		if (batchInFlight.current) return false;
		batchInFlight.current = true;
		try {
			await batchProviderKeys({ provider: provider.name, change }).unwrap();
			toast.success(t("providers.bulk.completed"));
			return true;
		} catch (error) {
			toast.error(t("providers.bulk.failed"), { description: getErrorMessage(error) });
			return false;
		} finally {
			batchInFlight.current = false;
		}
	};

	function handleAddKey() {
		setShowAddNewKeyDialog({ show: true, keyId: null });
	}

	// The server serialises refreshes per provider and answers 409 while one is
	// running, so the whole group is disabled during either kind of refresh
	// rather than letting a second click bounce off the backend.
	const isRefreshing = isRefreshingProvider || refreshingKeyIds.size > 0;
	const busy = isBatchPending || isMutatingProviderKey || isRefreshing;
	const batchActionsDisabled = busy || selectionOverLimit;

	async function handleRefreshProviderModels() {
		try {
			await refreshProviderModels(provider.name).unwrap();
			toast.success(t("providers.modelListRefreshed"), {
				description: t("providers.recheckedEvery", { entity: entityLabel, provider: provider.name }),
			});
		} catch (err) {
			toast.error(t("providers.failedRefreshModelList"), { description: getErrorMessage(err) });
		}
	}

	async function handleRefreshKeyModels(keyId: string, keyName: string) {
		setRefreshingKeyIds((prev) => new Set(prev).add(keyId));
		try {
			await refreshProviderKeyModels({ provider: provider.name, keyId }).unwrap();
			toast.success(t("providers.modelListRefreshed"), { description: t("providers.recheckedKey", { name: keyName }) });
		} catch (err) {
			toast.error(t("providers.failedRefreshModelList"), { description: getErrorMessage(err) });
		} finally {
			setRefreshingKeyIds((prev) => {
				const next = new Set(prev);
				next.delete(keyId);
				return next;
			});
		}
	}

	return (
		<div className={cn("w-full", className)}>
			{batchSheet && (
				<BulkProviderKeySheet
					mode={batchSheet.mode}
					provider={provider}
					selected={batchSheet.mode === "edit" ? batchSheet.keys : []}
					busy={isBatchPending}
					onClose={() => {
						if (!batchInFlight.current) setBatchSheet(null);
					}}
					onSubmit={async (change) => {
						const ok = await runBatch(change);
						if (ok) {
							setBatchSheet(null);
							clearSelection();
						}
					}}
				/>
			)}
			<AlertDialog
				open={deleteSelection !== null}
				onOpenChange={(open) => {
					if (!open && !batchInFlight.current) setDeleteSelection(null);
				}}
			>
				<AlertDialogContent>
					<AlertDialogHeader>
						<AlertDialogTitle>{t("providers.bulk.deleteTitle", { count: deleteSelection?.length ?? 0 })}</AlertDialogTitle>
						<AlertDialogDescription>{t("providers.bulk.deleteDescription")}</AlertDialogDescription>
						{deleteSelection && <RemovalImpact provider={provider.name} keys={deleteSelection} />}
					</AlertDialogHeader>
					<AlertDialogFooter>
						<AlertDialogCancel data-testid="cancel-provider-key-delete" disabled={isBatchPending}>
							{tc("cancel")}
						</AlertDialogCancel>
						<Button
							data-testid="submit-provider-key-delete"
							variant="destructive"
							isLoading={isBatchPending}
							aria-label={tc("delete")}
							disabled={isBatchPending || !hasDeleteProviderAccess}
							onClick={async () => {
								if (deleteSelection && (await runBatch({ action: "delete", ids: deleteSelection.map((key) => key.id) }))) {
									setDeleteSelection(null);
									clearSelection();
								}
							}}
						>
							{tc("delete")}
						</Button>
					</AlertDialogFooter>
				</AlertDialogContent>
			</AlertDialog>

			{deleteKey && (
				<AlertDialog
					open
					onOpenChange={(open) => {
						if (!open && !isMutatingProviderKey) setDeleteKey(undefined);
					}}
				>
					<AlertDialogContent onClick={(e) => e.stopPropagation()}>
						<AlertDialogHeader>
							<AlertDialogTitle>{t("providers.deleteEntityTitle", { entity: EntityLabel })}</AlertDialogTitle>
							<AlertDialogDescription>{t("providers.deleteEntityDesc", { entity: entityLabel })}</AlertDialogDescription>
							<RemovalImpact provider={provider.name} keys={[deleteKey]} />
						</AlertDialogHeader>
						<AlertDialogFooter className="pt-4">
							<AlertDialogCancel disabled={isMutatingProviderKey}>{tc("cancel")}</AlertDialogCancel>
							<Button
								variant="destructive"
								disabled={isMutatingProviderKey || !hasDeleteProviderAccess}
								onClick={() => {
									deleteProviderKey({
										provider: provider.name,
										keyId: deleteKey.id,
									})
										.unwrap()
										.then(() => {
											toast.success(t("providers.entityDeleted", { entity: EntityLabel }));
											setDeleteKey(undefined);
										})
										.catch((err) => {
											toast.error(t("providers.failedDeleteEntity", { entity: entityLabel }), {
												description: getErrorMessage(err),
											});
										});
								}}
							>
								{tc("delete")}
							</Button>
						</AlertDialogFooter>
					</AlertDialogContent>
				</AlertDialog>
			)}
			{showAddNewKeyDialog && (
				<AddNewKeySheet
					show={showAddNewKeyDialog.show}
					onCancel={() => setShowAddNewKeyDialog(undefined)}
					provider={provider}
					keyId={showAddNewKeyDialog.keyId}
					providerName={providerName}
				/>
			)}
			<CardHeader className="mb-4 flex flex-wrap items-center justify-between gap-3 px-0">
				<CardTitle>{t("providers.configuredEntities", { entities: entityLabelPlural })}</CardTitle>
				<div className="flex flex-wrap items-center justify-end gap-2" data-testid="provider-header-actions">
					<div className="flex shrink-0 items-center gap-2">
						{headerActions}
						{hasCreateProviderAccess && (
							<Tooltip>
								<TooltipTrigger asChild>
									<Button
										variant="outline"
										size="icon-sm"
										disabled={isRefreshing}
										data-testid="provider-refresh-models"
										aria-label={isRefreshingProvider ? t("providers.refreshingModelList") : t("providers.refreshModelList")}
										onClick={handleRefreshProviderModels}
									>
										<RefreshCwIcon className={cn("size-4", isRefreshingProvider && "animate-spin")} />
									</Button>
								</TooltipTrigger>
								<TooltipContent className="max-w-xs">{t("providers.refreshTooltip")}</TooltipContent>
							</Tooltip>
						)}
					</div>
					{!isKeyless && hasCreateProviderAccess && (
						<div className="flex flex-wrap items-center gap-2">
							<Button
								variant="outline"
								size="sm"
								disabled={busy}
								onClick={() => setBatchSheet({ mode: "import" })}
								data-testid="import-provider-keys"
							>
								<UploadIcon className="size-4" />
								{t("providers.bulk.import")}
							</Button>
							<Button
								size="sm"
								disabled={busy}
								data-testid="add-key-btn"
								aria-label={t("providers.addEntity", { entity: entityLabel })}
								onClick={handleAddKey}
							>
								<PlusIcon className="size-4" />
								{t("providers.addEntity", { entity: entityLabel })}
							</Button>
						</div>
					)}
				</div>
			</CardHeader>
			{isKeyless ? (
				<div className="text-muted-foreground flex flex-col items-center justify-center gap-2 rounded-sm border py-10 text-center text-sm">
					<p>{t("providers.keylessProvider")}</p>
					<p>{t("providers.editConfigHint")}</p>
				</div>
			) : (
				<div className="flex w-full flex-col rounded-sm border">
					<div className="flex flex-wrap items-center gap-2 border-b px-3 py-2">
						<Input
							data-testid="provider-key-search"
							disabled={busy}
							className="h-8 min-w-0 flex-1 basis-44"
							placeholder={t("providers.bulk.search")}
							aria-label={t("providers.bulk.search")}
							value={search}
							onChange={(event) => {
								clearSelection();
								setSearch(event.target.value);
							}}
						/>
						<Select
							value={availability}
							disabled={busy}
							onValueChange={(value) => {
								clearSelection();
								setAvailability(value as KeyAvailability);
							}}
						>
							<SelectTrigger size="sm" className="min-w-32" aria-label={t("providers.bulk.availability")} data-testid="provider-key-filter">
								<SelectValue />
							</SelectTrigger>
							<SelectContent>
								<SelectItem value="all">{t("providers.bulk.allKeys")}</SelectItem>
								<SelectItem value="enabled">{t("providers.enabled")}</SelectItem>
								<SelectItem value="disabled">{t("providers.bulk.disabled")}</SelectItem>
							</SelectContent>
						</Select>
						<Select
							value={discovery}
							disabled={busy}
							onValueChange={(value) => {
								clearSelection();
								setDiscovery(value as KeyDiscovery);
							}}
						>
							<SelectTrigger
								size="sm"
								className="w-52 max-w-full"
								aria-label={t("providers.bulk.discovery")}
								data-testid="provider-key-discovery-filter"
							>
								<SelectValue />
							</SelectTrigger>
							<SelectContent>
								<SelectItem value="all">{t("providers.bulk.allResults")}</SelectItem>
								<SelectItem value="success">{t("providers.bulk.discoverySuccess")}</SelectItem>
								<SelectItem value="list_models_failed">{t("providers.bulk.discoveryFailed")}</SelectItem>
								<SelectItem value="unknown">{t("providers.bulk.discoveryUnknown")}</SelectItem>
							</SelectContent>
						</Select>
						{filtersActive && (
							<Button
								variant="ghost"
								size="icon-sm"
								aria-label={t("providers.bulk.resetFilters")}
								title={t("providers.bulk.resetFilters")}
								data-testid="reset-provider-key-filters"
								disabled={busy}
								onClick={() => {
									clearSelection();
									setSearch("");
									setAvailability("all");
									setDiscovery("all");
								}}
							>
								<XIcon className="size-4" />
							</Button>
						)}
					</div>
					<Table className="w-full min-w-[560px] table-fixed" data-testid="keys-table">
						<colgroup>
							{canSelect && <col className="w-12" />}
							<col className="w-auto" />
							<col className="w-[12%]" />
							<col className="w-[12%]" />
							<col className="w-[12%]" />
						</colgroup>
						<TableHeader className="w-full">
							<TableRow>
								{canSelect && (
									<TableHead className="w-12">
										<Checkbox
											aria-label={t("providers.bulk.selectAll")}
											data-testid="select-all-provider-keys"
											disabled={busy || visible.length === 0}
											checked={ids.length > 0 && (ids.length === visible.length ? true : "indeterminate")}
											onCheckedChange={(checked) => {
												setSelected(checked === true ? new Set(visibleIds) : new Set());
												anchor.current = null;
											}}
										/>
									</TableHead>
								)}

								<TableHead>{isVLLM ? t("providers.colModel") : isOllamaOrSGL ? t("providers.colServer") : t("providers.apiKey")}</TableHead>
								<TableHead>{t("providers.weight")}</TableHead>
								<TableHead>{t("providers.enabled")}</TableHead>
								<TableHead className="text-right"></TableHead>
							</TableRow>
						</TableHeader>
						<TableBody>
							{visible.length === 0 && (
								<TableRow data-testid="keys-table-empty-state">
									<TableCell colSpan={canSelect ? 5 : 4} className="py-6 text-center">
										{t("providers.noEntitiesFound", { entities: entityLabelPlural })}
									</TableCell>
								</TableRow>
							)}
							{visible.map((key, index) => {
								const isKeyEnabled = key.enabled ?? true;
								return (
									<TableRow
										key={key.id}
										data-testid={`key-row-${key.name}`}
										className="text-sm"
										data-state={selected.has(key.id) ? "selected" : undefined}
									>
										{canSelect && (
											<TableCell
												className="w-12 cursor-pointer select-none"
												onPointerDown={(event) => {
													if (busy || event.pointerType !== "mouse" || event.button !== 0) return;
													event.preventDefault();
													event.currentTarget.querySelector("button")?.focus({ preventScroll: true });
													const checked = !selected.has(key.id);
													const previous = anchor.current === null ? -1 : visibleIds.indexOf(anchor.current);
													const start = event.shiftKey && previous >= 0 ? previous : index;
													applyRange(start, index, checked);
													anchor.current = key.id;
													drag.current = { order: visibleIds, last: index, checked, y: event.clientY, pointerId: event.pointerId };
												}}
												onPointerMove={(event) => {
													if (!drag.current || event.buttons !== 1 || busy) return;
													const gesture = drag.current;
													// Layout changes can move a row under a stationary pointer.
													if (gesture.pointerId !== event.pointerId || gesture.last === index || gesture.y === event.clientY) return;
													if (gesture.order.length !== visibleIds.length || gesture.order.some((id, i) => id !== visibleIds[i])) {
														drag.current = null;
														return;
													}
													applyRange(gesture.last, index, gesture.checked);
													gesture.last = index;
													gesture.y = event.clientY;
												}}
												onClickCapture={(event) => {
													if (event.nativeEvent instanceof PointerEvent && event.nativeEvent.pointerType === "mouse") {
														event.preventDefault();
														event.stopPropagation();
													}
												}}
											>
												<Checkbox
													aria-label={t("providers.bulk.selectKey", { name: key.name })}
													data-testid="select-provider-key"
													disabled={busy}
													checked={selected.has(key.id)}
													onCheckedChange={(checked) => {
														applyRange(index, index, checked === true);
														anchor.current = key.id;
													}}
												/>
											</TableCell>
										)}

										<TableCell className="overflow-hidden">
											<div className="flex min-w-0 items-center space-x-2">
												{key.status === "success" && (
													<Tooltip>
														<TooltipTrigger asChild>
															<button
																type="button"
																aria-label={t("providers.keyStatusWorking")}
																data-testid={`key-status-success-${key.name}`}
																className="inline-flex"
															>
																<CheckCircle2 aria-hidden className="h-4 w-4 flex-shrink-0 text-green-600" />
															</button>
														</TooltipTrigger>
														<TooltipContent>{t("providers.listModelsWorking")}</TooltipContent>
													</Tooltip>
												)}
												{key.status === "list_models_failed" &&
													(() => {
														// Check if the failure might be due to an env var that the server couldn't resolve
														const hasSecretVarConfig =
															(key.azure_key_config?.endpoint?.type && key.azure_key_config.endpoint.type !== "plain_text") ||
															(key.vertex_key_config?.project_id?.type && key.vertex_key_config.project_id.type !== "plain_text") ||
															(key.vertex_key_config?.region?.type && key.vertex_key_config.region.type !== "plain_text") ||
															(key.bedrock_key_config?.region?.type && key.bedrock_key_config.region.type !== "plain_text") ||
															(key.bedrock_mantle_key_config?.region?.type && key.bedrock_mantle_key_config.region.type !== "plain_text") ||
															(key.sagemaker_key_config?.region?.type && key.sagemaker_key_config.region.type !== "plain_text") ||
															(key.vllm_key_config?.url?.type && key.vllm_key_config.url.type !== "plain_text") ||
															(key.value?.type && key.value.type !== "plain_text");
														const isEnvResolutionError =
															hasSecretVarConfig && key.description && /not set|empty|missing/i.test(key.description);

														return isEnvResolutionError ? (
															<Tooltip>
																<TooltipTrigger asChild>
																	<button
																		type="button"
																		aria-label={t("providers.keyStatusUnresolved")}
																		data-testid={`key-status-warning-${key.name}`}
																		className="inline-flex"
																	>
																		<AlertCircle aria-hidden className="h-4 w-4 flex-shrink-0 text-orange-500" />
																	</button>
																</TooltipTrigger>
																<TooltipContent className="max-w-xs break-words">
																	{t("providers.secretReferenceHelp", { error: key.description })}
																</TooltipContent>
															</Tooltip>
														) : (
															<Tooltip>
																<TooltipTrigger asChild>
																	<button
																		type="button"
																		aria-label={t("providers.keyStatusFailed")}
																		data-testid={`key-status-error-${key.name}`}
																		className="inline-flex"
																	>
																		<AlertCircle aria-hidden className="text-destructive h-4 w-4 flex-shrink-0" />
																	</button>
																</TooltipTrigger>
																<TooltipContent className="max-w-xs break-words">
																	{key.description || t("providers.modelDiscoveryFailedKey")}
																</TooltipContent>
															</Tooltip>
														);
													})()}
												<span className="truncate font-mono text-sm">{key.name}</span>
											</div>
										</TableCell>
										<TableCell data-testid="key-weight-value">
											<div className="flex items-center space-x-2">
												<span className="font-mono text-sm">{key.weight}</span>
											</div>
										</TableCell>
										<TableCell>
											<Switch
												aria-label={t("providers.enableKeyAria", { name: key.name })}
												data-testid="key-enabled-switch"
												checked={isKeyEnabled}
												size="md"
												disabled={isBatchPending || !hasUpdateProviderAccess || togglingKeyIds.has(key.id)}
												onAsyncCheckedChange={async (checked) => {
													setTogglingKeyIds((prev) => new Set(prev).add(key.id));
													await updateProviderKey({
														provider: provider.name,
														keyId: key.id,
														key: { ...key, enabled: checked },
													})
														.unwrap()
														.then(() => {
															toast.success(
																checked
																	? t("providers.entityEnabled", { entity: EntityLabel })
																	: t("providers.entityDisabled", { entity: EntityLabel }),
															);
														})
														.catch((err) => {
															toast.error(t("providers.failedUpdateEntity", { entity: entityLabel }), {
																description: getErrorMessage(err),
															});
														})
														.finally(() => {
															setTogglingKeyIds((prev) => {
																const next = new Set(prev);
																next.delete(key.id);
																return next;
															});
														});
												}}
											/>
										</TableCell>
										<TableCell className="text-right">
											<div className="flex items-center justify-end space-x-2">
												{hasCreateProviderAccess ? (
													<Tooltip>
														<TooltipTrigger asChild>
															{/* A disabled button receives no hover or focus events, so the
															    tooltip is triggered from a focusable wrapper instead. */}
															<span tabIndex={!isKeyEnabled ? 0 : undefined}>
																<Button
																	variant="ghost"
																	size="icon-sm"
																	// A disabled key is never fetched, so refreshing it
																	// would report a failure the user cannot act on.
																	disabled={isRefreshing || !isKeyEnabled}
																	data-testid={`key-refresh-models-${key.name}`}
																	aria-label={t("providers.refreshForName", { name: key.name })}
																	onClick={(e) => {
																		e.stopPropagation();
																		handleRefreshKeyModels(key.id, key.name);
																	}}
																>
																	<RefreshCwIcon className={cn("h-4 w-4", refreshingKeyIds.has(key.id) && "animate-spin")} />
																</Button>
															</span>
														</TooltipTrigger>
														<TooltipContent>
															{isKeyEnabled
																? t("providers.refreshForEntity", { entity: entityLabel })
																: t("providers.enableToRefresh", { entity: entityLabel })}
														</TooltipContent>
													</Tooltip>
												) : null}
												{hasUpdateProviderAccess || hasDeleteProviderAccess ? (
													<ProviderKeyActionsMenu
														keyId={key.id}
														hasUpdateAccess={hasUpdateProviderAccess}
														hasDeleteAccess={hasDeleteProviderAccess}
														onEdit={(keyId) => setShowAddNewKeyDialog({ show: true, keyId })}
														onDelete={() => setDeleteKey(key)}
													/>
												) : null}
											</div>
										</TableCell>
									</TableRow>
								);
							})}
						</TableBody>
					</Table>
					{ids.length > 0 && (
						<div className="bg-card sticky bottom-0 z-10 flex min-h-11 flex-wrap items-center justify-between gap-2 border-t px-3 py-2">
							<div className="flex items-center gap-2 text-sm">
								<span role="status" className="font-medium">
									{t("providers.bulk.selected", { count: ids.length })}
								</span>
								<Button
									variant="ghost"
									data-testid="clear-provider-key-selection"
									size="icon"
									className="size-7"
									aria-label={t("providers.bulk.clear")}
									onClick={clearSelection}
									disabled={busy}
								>
									<XIcon className="size-4" />
								</Button>
								{selectionOverLimit && (
									<span role="status" className="text-muted-foreground">
										{t("providers.bulk.selectionLimit", { limit: MAX_PROVIDER_KEY_BATCH_SIZE })}
									</span>
								)}
							</div>
							<div className="flex flex-wrap items-center gap-1">
								{hasUpdateProviderAccess && (
									<Button
										variant="outline"
										size="sm"
										disabled={batchActionsDisabled}
										onClick={() => setBatchSheet({ mode: "edit", keys: selectedKeys })}
										data-testid="edit-provider-keys"
									>
										<PencilIcon className="size-4" />
										{tc("edit")}
									</Button>
								)}
								{(hasCreateProviderAccess || hasUpdateProviderAccess) && (
									<DropdownMenu>
										<DropdownMenuTrigger asChild>
											<Button variant="outline" size="sm" disabled={batchActionsDisabled} data-testid="provider-key-batch-actions">
												{t("providers.bulk.actions")}
											</Button>
										</DropdownMenuTrigger>
										<DropdownMenuContent align="end">
											{hasUpdateProviderAccess && (
												<>
													<DropdownMenuItem
														data-testid="enable-provider-key-selection"
														onSelect={() => void runBatch({ action: "update", ids, patch: { enabled: true } })}
													>
														{t("providers.bulk.enable")}
													</DropdownMenuItem>
													<DropdownMenuItem
														data-testid="disable-provider-key-selection"
														onSelect={() => void runBatch({ action: "update", ids, patch: { enabled: false } })}
													>
														{t("providers.bulk.disable")}
													</DropdownMenuItem>
												</>
											)}
											{hasCreateProviderAccess && (
												<DropdownMenuItem
													data-testid="refresh-provider-key-selection"
													disabled={!selectedKeys.some((key) => key.enabled !== false)}
													onSelect={() => void runBatch({ action: "refresh", ids })}
												>
													{t("providers.refreshModelList")}
												</DropdownMenuItem>
											)}
										</DropdownMenuContent>
									</DropdownMenu>
								)}
								{hasDeleteProviderAccess && (
									<Button
										variant="outline"
										size="sm"
										disabled={batchActionsDisabled}
										onClick={() => setDeleteSelection(selectedKeys)}
										data-testid="delete-provider-keys"
									>
										<TrashIcon className="size-4" />
										{tc("delete")}
									</Button>
								)}
							</div>
						</div>
					)}
				</div>
			)}
		</div>
	);
}