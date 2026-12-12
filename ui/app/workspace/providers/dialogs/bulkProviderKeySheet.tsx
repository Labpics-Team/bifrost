import Provider from "@/components/provider";
import { isWildcardList, ModelAccessSelector, summarizeModelAccess } from "@/components/modelAccess";
import { Button } from "@/components/ui/button";
import { FileDropzone } from "@/components/ui/fileDropzone";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Sheet, SheetBody, SheetContent, SheetFooter, SheetHeader, SheetTitle, SheetDescription } from "@/components/ui/sheet";
import { Switch } from "@/components/ui/switch";
import { Textarea } from "@/components/ui/textarea";
import { PROVIDER_SERVICE_TIERS } from "@/lib/constants/config";
import type { ProviderKeyBatchChange, ProviderKeyBatchPatch, ProviderKeyModelListEdit } from "@/lib/store/apis/providersApi";
import type { ModelProvider, ModelProviderKey, ServiceTier } from "@/lib/types/config";
import { providerKeyBatchPatchSchema, providerKeyImportDefaultsSchema } from "@/lib/types/schemas";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useTranslation } from "react-i18next";
import { BATCH_SUPPORTED_PROVIDERS } from "../fragments/apiKeysFormFragment";
import {
	MAX_PROVIDER_KEY_BATCH_SIZE,
	MAX_PROVIDER_KEY_IMPORT_BYTES,
	maskedImportValue,
	parseProviderKeyImport,
	type ImportFormat,
} from "../views/providerKeyImport";

interface Props {
	mode: "import" | "edit";
	provider: ModelProvider;
	selected: ModelProviderKey[];
	busy: boolean;
	onClose: () => void;
	onSubmit: (change: ProviderKeyBatchChange) => Promise<void>;
}

function commonValue<T>(values: T[]): T | undefined {
	return values.length && values.every((value) => JSON.stringify(value) === JSON.stringify(values[0])) ? values[0] : undefined;
}

function Choice({
	label,
	testId,
	value,
	onChange,
	options,
	disabled,
}: {
	label: string;
	testId: string;
	value: string;
	onChange: (value: string) => void;
	options: [string, string][];
	disabled?: boolean;
}) {
	return (
		<div className="space-y-2">
			<Label htmlFor={testId}>{label}</Label>
			<Select value={value} onValueChange={onChange} disabled={disabled}>
				<SelectTrigger id={testId} className="w-full" aria-label={label} data-testid={testId}>
					<SelectValue />
				</SelectTrigger>
				<SelectContent>
					{options.map(([id, title]) => (
						<SelectItem key={id} value={id}>
							{title}
						</SelectItem>
					))}
				</SelectContent>
			</Select>
		</div>
	);
}

function ModelListField({
	provider,
	mode,
	current,
	edit,
	onChange,
	disabled,
	hasWildcard,
}: {
	provider: string;
	mode: "allow" | "block";
	current: string[] | undefined;
	edit?: ProviderKeyModelListEdit;
	onChange: (edit: ProviderKeyModelListEdit | undefined) => void;
	disabled: boolean;
	hasWildcard: boolean;
}) {
	const { t } = useTranslation("models");
	const { t: tc } = useTranslation("common");
	const removingFromWildcard = edit?.operation === "remove" && hasWildcard;
	return (
		<div className="space-y-3">
			<Choice
				label={t(mode === "allow" ? "providers.keys.allowedModels" : "providers.keys.blockedModels")}
				testId={`bulk-edit-${mode}-operation`}
				disabled={disabled}
				value={edit?.operation ?? "keep"}
				onChange={(operation) =>
					onChange(
						operation === "keep"
							? undefined
							: { operation: operation as ProviderKeyModelListEdit["operation"], values: operation === "replace" ? (current ?? []) : [] },
					)
				}
				options={[
					["keep", t("providers.bulk.keep")],
					["replace", t("providers.bulk.replace")],
					["add", t("providers.bulk.add")],
					["remove", t("providers.bulk.remove")],
				]}
			/>
			{edit ? (
				<>
					<ModelAccessSelector
						data-testid={`bulk-edit-${mode}-models`}
						mode={mode}
						provider={provider}
						unfiltered
						disabled={disabled}
						emptyPlaceholder={edit.operation === "replace" ? undefined : tc("modelAccess.searchModels")}
						value={edit.values}
						onChange={(values) => onChange({ ...edit, values })}
					/>
					{removingFromWildcard && <p className="text-muted-foreground text-xs">{t("providers.bulk.removeWildcard")}</p>}
				</>
			) : (
				<p className="text-muted-foreground text-xs break-words">
					{current === undefined
						? t("providers.bulk.mixed")
						: !current.length || isWildcardList(current)
							? summarizeModelAccess(current, mode)
							: current.join(", ")}
				</p>
			)}
		</div>
	);
}

function hasBlockedWildcardRemoval(edit: ProviderKeyModelListEdit | undefined, hasWildcard: boolean) {
	return edit?.operation === "remove" && hasWildcard && edit.values.length > 0 && !isWildcardList(edit.values);
}

function BulkEdit({ provider, selected, busy, onClose, onSubmit }: Omit<Props, "mode">) {
	const { t } = useTranslation("models");
	const { t: tc } = useTranslation("common");
	const [patch, setPatch] = useState<ProviderKeyBatchPatch>({});
	const [weight, setWeight] = useState("");
	const commonEnabled = commonValue(selected.map((key) => key.enabled !== false));
	const commonBatch = commonValue(selected.map((key) => key.use_for_batch_api === true));
	const commonWeight = commonValue(selected.map((key) => key.weight));
	const commonModels = commonValue(selected.map((key) => key.models ?? []));
	const commonBlocked = commonValue(selected.map((key) => key.blacklisted_models ?? []));
	const commonTier = commonValue(selected.map((key) => key.service_tier ?? null));
	const hasAllowedWildcard = selected.some((key) => isWildcardList(key.models));
	const hasBlockedWildcard = selected.some((key) => isWildcardList(key.blacklisted_models));
	const base = provider.custom_provider_config?.base_provider_type ?? provider.name;
	const tiers = PROVIDER_SERVICE_TIERS[base as keyof typeof PROVIDER_SERVICE_TIERS] ?? [];
	const booleanOptions: [string, string][] = [
		["keep", t("providers.bulk.keep")],
		["true", t("providers.bulk.enable")],
		["false", t("providers.bulk.disable")],
	];
	const boolValue = (value: boolean | undefined) => (value === undefined ? "keep" : String(value));
	const summary = (value: boolean | undefined) =>
		value === undefined ? t("providers.bulk.mixed") : t(value ? "providers.enabled" : "providers.bulk.disabled");
	const applicableListEdit = (edit: ProviderKeyModelListEdit | undefined) =>
		edit && (edit.operation === "replace" || edit.values.length > 0) ? edit : undefined;
	const changes = {
		...patch,
		models: applicableListEdit(patch.models),
		blacklisted_models: applicableListEdit(patch.blacklisted_models),
		weight: weight.trim() ? Number(weight) : undefined,
	};
	const changed = Object.values(changes).some((value) => value !== undefined);
	const validated = providerKeyBatchPatchSchema.safeParse(changes);
	const weightError = validated.error?.issues.find((issue) => issue.path[0] === "weight")?.message;
	const invalidListEdit =
		hasBlockedWildcardRemoval(patch.models, hasAllowedWildcard) || hasBlockedWildcardRemoval(patch.blacklisted_models, hasBlockedWildcard);
	return (
		<>
			<SheetBody>
				<Choice
					label={t("providers.enabled") + ": " + summary(commonEnabled)}
					testId="bulk-edit-enabled"
					disabled={busy}
					value={boolValue(patch.enabled)}
					options={booleanOptions}
					onChange={(value) => setPatch({ ...patch, enabled: value === "keep" ? undefined : value === "true" })}
				/>
				<div className="space-y-2">
					<Label htmlFor="bulk-key-weight">{t("providers.weight")}</Label>
					<Input
						id="bulk-key-weight"
						data-testid="bulk-key-weight"
						inputMode="decimal"
						value={weight}
						disabled={busy}
						onChange={(event) => setWeight(event.target.value)}
						placeholder={commonWeight === undefined ? t("providers.bulk.mixed") : String(commonWeight)}
						aria-invalid={!!weightError}
						aria-describedby={weightError ? "bulk-key-weight-error" : undefined}
					/>
					{weightError && (
						<p id="bulk-key-weight-error" className="text-destructive text-xs">
							{weightError}
						</p>
					)}
				</div>
				<ModelListField
					provider={provider.name}
					mode="allow"
					current={commonModels}
					edit={patch.models}
					disabled={busy}
					hasWildcard={hasAllowedWildcard}
					onChange={(models) => setPatch({ ...patch, models })}
				/>
				<ModelListField
					provider={provider.name}
					mode="block"
					current={commonBlocked}
					edit={patch.blacklisted_models}
					disabled={busy}
					hasWildcard={hasBlockedWildcard}
					onChange={(blacklisted_models) => setPatch({ ...patch, blacklisted_models })}
				/>
				{BATCH_SUPPORTED_PROVIDERS.includes(base) && (
					<Choice
						label={t("providers.bulk.batchApi") + ": " + summary(commonBatch)}
						testId="bulk-edit-batch-api"
						disabled={busy}
						value={boolValue(patch.use_for_batch_api)}
						options={booleanOptions}
						onChange={(value) => setPatch({ ...patch, use_for_batch_api: value === "keep" ? undefined : value === "true" })}
					/>
				)}
				{tiers.length > 0 && (
					<Choice
						testId="bulk-edit-service-tier"
						disabled={busy}
						label={
							t("providers.bulk.serviceTier") +
							": " +
							(commonTier === undefined ? t("providers.bulk.mixed") : (commonTier ?? t("providers.bulk.emptyList")))
						}
						value={patch.service_tier === undefined ? "keep" : (patch.service_tier ?? "unset")}
						options={[
							["keep", t("providers.bulk.keep")],
							["unset", t("providers.bulk.clear")],
							...tiers.map((tier): [string, string] => [tier, tier]),
						]}
						onChange={(value) =>
							setPatch({ ...patch, service_tier: value === "keep" ? undefined : value === "unset" ? null : (value as ServiceTier) })
						}
					/>
				)}
			</SheetBody>
			<SheetFooter className="bg-card shrink-0 flex-row justify-end border-t px-4 py-4 md:px-6">
				<Button variant="outline" data-testid="cancel-provider-key-edit" disabled={busy} onClick={onClose}>
					{tc("cancel")}
				</Button>
				<Button
					data-testid="submit-provider-key-edit"
					isLoading={busy}
					aria-label={tc("save")}
					disabled={busy || !changed || !validated.success || invalidListEdit || !selected.length}
					onClick={() =>
						validated.success &&
						onSubmit({
							action: "update",
							ids: selected.map((key) => key.id),
							patch: validated.data,
						})
					}
				>
					{tc("save")}
				</Button>
			</SheetFooter>
		</>
	);
}

function BulkImport({ provider, busy, onClose, onSubmit }: Omit<Props, "mode">) {
	const { t } = useTranslation("models");
	const { t: tc } = useTranslation("common");
	const [format, setFormat] = useState<ImportFormat>("text");
	const [source, setSource] = useState("");
	const [file, setFile] = useState<{ name: string; reading: boolean } | null>(null);
	const [fileError, setFileError] = useState(false);
	const fileRead = useRef<FileReader | null>(null);
	const [enabled, setEnabled] = useState(true);
	const [weight, setWeight] = useState("1");
	const [models, setModels] = useState<string[]>(["*"]);
	const [blocked, setBlocked] = useState<string[]>([]);
	const cancelFileRead = useCallback(() => {
		const reader = fileRead.current;
		fileRead.current = null;
		reader?.abort();
	}, []);
	useEffect(() => cancelFileRead, [cancelFileRead]);
	const readFile = (next: File) => {
		cancelFileRead();
		const name = next.name.toLowerCase();
		if (next.size > MAX_PROVIDER_KEY_IMPORT_BYTES || !/\.(txt|csv|json)$/.test(name)) {
			setFile((previous) => (previous?.reading ? null : previous));
			setFileError(true);
			return;
		}
		setSource("");
		setFile(null);
		setFileError(false);

		const reader = new FileReader();
		fileRead.current = reader;
		setFile({ name: next.name, reading: true });
		reader.onloadend = () => {
			if (fileRead.current !== reader) return;
			fileRead.current = null;
			if (typeof reader.result !== "string") {
				setFile(null);
				setFileError(true);
				return;
			}
			setSource(reader.result);
			setFile({ name: next.name, reading: false });
			setFormat(name.endsWith(".json") ? "json" : name.endsWith(".csv") ? "csv" : "text");
		};
		reader.readAsText(next);
	};
	const parsed = useMemo(() => {
		const defaults = providerKeyImportDefaultsSchema.safeParse({
			weight: weight.trim() ? Number(weight) : undefined,
			enabled,
			models,
			blacklisted_models: blocked,
		});
		if (!defaults.success) return { keys: [], error: true };
		try {
			return {
				keys: parseProviderKeyImport(source, format, defaults.data),
				error: false,
			};
		} catch {
			return { keys: [], error: true };
		}
	}, [source, format, weight, enabled, models, blocked]);
	return (
		<>
			<SheetBody>
				<div className="space-y-4">
					<FileDropzone
						inputId="bulk-key-file"
						inputTestId="bulk-key-file"
						testId="bulk-key-dropzone"
						accept=".txt,.csv,.json"
						label={t("providers.bulk.upload")}
						hint={t("providers.bulk.dropHelp")}
						disabled={busy}
						onFile={readFile}
						onReject={() => setFileError(true)}
						selected={
							file
								? {
										name: file.name,
										status: file.reading ? tc("loading") : undefined,
										clearLabel: t("providers.bulk.clear"),
										clearTestId: "clear-provider-key-file",
										onClear: () => {
											cancelFileRead();
											setFile(null);
											setFileError(false);
											setSource("");
										},
									}
								: undefined
						}
					/>
					<div className="space-y-2">
						<div className="flex flex-wrap items-center justify-between gap-2">
							{!file || file.reading ? (
								<Label htmlFor="bulk-key-source">{t("providers.bulk.pasteAlternative")}</Label>
							) : (
								<Label htmlFor="bulk-import-format">{t("providers.bulk.format")}</Label>
							)}
							<Select
								value={format}
								disabled={busy}
								onValueChange={(value) => {
									cancelFileRead();
									if (file?.reading) setFile(null);
									setFormat(value as ImportFormat);
									setFileError(false);
								}}
							>
								<SelectTrigger
									id="bulk-import-format"
									size="sm"
									className="min-w-24"
									aria-label={t("providers.bulk.format")}
									data-testid="bulk-import-format"
								>
									<SelectValue />
								</SelectTrigger>
								<SelectContent>
									<SelectItem value="text">TXT</SelectItem>
									<SelectItem value="csv">CSV</SelectItem>
									<SelectItem value="json">JSON</SelectItem>
								</SelectContent>
							</Select>
						</div>
						{(!file || file.reading) && (
							<Textarea
								id="bulk-key-source"
								data-testid="bulk-key-source"
								value={source}
								onChange={(event) => {
									cancelFileRead();
									setFile(null);
									setFileError(false);
									setSource(event.target.value);
								}}
								autoComplete="off"
								spellCheck={false}
								rows={4}
								disabled={busy}
								className="font-mono text-xs"
							/>
						)}
						{(!file || file.reading || parsed.error) && (
							<p className="text-muted-foreground text-xs">
								{t(format === "text" ? "providers.bulk.textHelp" : format === "csv" ? "providers.bulk.csvHelp" : "providers.bulk.jsonHelp")}
							</p>
						)}
					</div>
					{(fileError || parsed.error) && (
						<p role="alert" className="text-destructive text-sm">
							{t("providers.bulk.invalidImport", {
								limit: MAX_PROVIDER_KEY_BATCH_SIZE,
								megabytes: MAX_PROVIDER_KEY_IMPORT_BYTES / (1024 * 1024),
							})}
						</p>
					)}
				</div>
				<div className="space-y-4 border-t pt-4">
					<div className="space-y-1">
						<h3 className="text-sm font-medium">{t("providers.bulk.defaults")}</h3>
						<p className="text-muted-foreground text-xs">{t("providers.bulk.defaultsHelp")}</p>
					</div>
					<div className="grid grid-cols-2 items-end gap-4">
						<div className="space-y-2">
							<Label htmlFor="bulk-import-weight">{t("providers.weight")}</Label>
							<Input
								id="bulk-import-weight"
								data-testid="bulk-import-weight"
								inputMode="decimal"
								value={weight}
								onChange={(event) => setWeight(event.target.value)}
								disabled={busy}
							/>
						</div>
						<div className="flex h-9 items-center gap-2">
							<Switch
								id="bulk-import-enabled"
								data-testid="bulk-import-enabled"
								checked={enabled}
								onCheckedChange={setEnabled}
								disabled={busy}
							/>
							<Label htmlFor="bulk-import-enabled">{t("providers.enabled")}</Label>
						</div>
					</div>
					<ModelAccessSelector
						data-testid="bulk-import-allowed-models"
						mode="allow"
						provider={provider.name}
						unfiltered
						disabled={busy}
						label={<Label>{t("providers.keys.allowedModels")}</Label>}
						value={models}
						onChange={setModels}
					/>
					<ModelAccessSelector
						data-testid="bulk-import-blocked-models"
						mode="block"
						provider={provider.name}
						unfiltered
						disabled={busy}
						label={<Label>{t("providers.keys.blockedModels")}</Label>}
						value={blocked}
						onChange={setBlocked}
					/>
				</div>
				{parsed.keys.length > 0 && (
					<div className="space-y-2 border-t pt-4">
						<h3 className="text-sm font-medium">{t("providers.bulk.preview", { count: parsed.keys.length })}</h3>
						<div className="max-h-40 overflow-auto rounded-sm border">
							{parsed.keys.map((key, index) => (
								<div key={index} className="flex items-center justify-between gap-3 border-b px-3 py-2 text-sm last:border-b-0">
									<span className="truncate">
										{typeof key.name === "string" && key.name.trim() ? key.name : t("providers.bulk.autoName")}
									</span>
									<span className="text-muted-foreground font-mono">{maskedImportValue(key.value)}</span>
								</div>
							))}
						</div>
					</div>
				)}
			</SheetBody>
			<SheetFooter className="bg-card shrink-0 flex-row justify-end border-t px-4 py-4 md:px-6">
				<Button variant="outline" data-testid="cancel-provider-key-import" disabled={busy} onClick={onClose}>
					{tc("cancel")}
				</Button>
				<Button
					data-testid="submit-provider-key-import"
					disabled={busy || file?.reading || parsed.error || fileError || !parsed.keys.length}
					isLoading={busy}
					aria-label={t("providers.bulk.import")}
					onClick={() => onSubmit({ action: "import", keys: parsed.keys })}
				>
					{t("providers.bulk.import")}
				</Button>
			</SheetFooter>
		</>
	);
}

export function BulkProviderKeySheet(props: Props) {
	const { t } = useTranslation("models");
	return (
		<Sheet
			open
			onOpenChange={(open) => {
				if (!open && !props.busy) props.onClose();
			}}
		>
			<SheetContent className="overflow-hidden" onInteractOutside={(event) => event.preventDefault()} data-testid="provider-key-bulk-sheet">
				<SheetHeader
					className="flex-col items-start gap-1"
					headerClassName="mb-0 shrink-0 px-4 pt-5 pb-2 md:px-6"
					showCloseButton={!props.busy}
				>
					<SheetTitle>
						{props.mode === "import" ? t("providers.bulk.import") : t("providers.bulk.editTitle", { count: props.selected.length })}
					</SheetTitle>
					<SheetDescription asChild>
						<div className="flex flex-wrap items-center gap-x-2 gap-y-1">
							<Provider provider={props.provider.name} size={16} />
							{props.mode === "edit" && <span>{t("providers.bulk.editDescription")}</span>}
						</div>
					</SheetDescription>
				</SheetHeader>
				{props.mode === "edit" ? <BulkEdit {...props} /> : <BulkImport {...props} />}
			</SheetContent>
		</Sheet>
	);
}