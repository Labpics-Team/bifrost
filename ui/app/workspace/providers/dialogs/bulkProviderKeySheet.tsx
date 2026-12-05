import Provider from "@/components/provider";
import { ModelAccessSelector } from "@/components/modelAccess";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Sheet, SheetContent, SheetHeader, SheetTitle, SheetDescription } from "@/components/ui/sheet";
import { Switch } from "@/components/ui/switch";
import { Textarea } from "@/components/ui/textarea";
import { PROVIDER_SERVICE_TIERS } from "@/lib/constants/config";
import type { ProviderKeyBatchChange, ProviderKeyBatchPatch, ProviderKeyModelListEdit } from "@/lib/store/apis/providersApi";
import type { ModelProvider, ModelProviderKey, ServiceTier } from "@/lib/types/config";
import { useMemo, useState } from "react";
import { useTranslation } from "react-i18next";
import { BATCH_SUPPORTED_PROVIDERS } from "../fragments/apiKeysFormFragment";
import { maskedImportValue, parseProviderKeyImport, type ImportFormat } from "../views/providerKeyImport";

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
	value,
	onChange,
	options,
}: {
	label: string;
	value: string;
	onChange: (value: string) => void;
	options: [string, string][];
}) {
	return (
		<div className="space-y-2">
			<Label>{label}</Label>
			<Select value={value} onValueChange={onChange}>
				<SelectTrigger className="w-full" aria-label={label}>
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
}: {
	provider: string;
	mode: "allow" | "block";
	current: string[] | undefined;
	edit?: ProviderKeyModelListEdit;
	onChange: (edit: ProviderKeyModelListEdit | undefined) => void;
}) {
	const { t } = useTranslation("models");
	return (
		<div className="space-y-3">
			<Choice
				label={t(mode === "allow" ? "providers.keys.allowedModels" : "providers.keys.blockedModels")}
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
				<ModelAccessSelector
					mode={mode}
					provider={provider}
					unfiltered
					value={edit.values}
					onChange={(values) => onChange({ ...edit, values })}
				/>
			) : (
				<p className="text-muted-foreground text-xs break-words">
					{current === undefined ? t("providers.bulk.mixed") : current.length ? current.join(", ") : t("providers.bulk.emptyList")}
				</p>
			)}
		</div>
	);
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
	const validWeight = !weight.trim() || (Number.isFinite(Number(weight)) && Number(weight) >= 0);
	const changed = Object.values(patch).some((value) => value !== undefined) || !!weight.trim();
	return (
		<>
			<div className="grow space-y-5 overflow-y-auto px-4 py-4 md:px-8">
				<Choice
					label={t("providers.enabled") + " · " + summary(commonEnabled)}
					value={boolValue(patch.enabled)}
					options={booleanOptions}
					onChange={(value) => setPatch({ ...patch, enabled: value === "keep" ? undefined : value === "true" })}
				/>
				<div className="space-y-2">
					<Label htmlFor="bulk-key-weight">{t("providers.weight")}</Label>
					<Input
						id="bulk-key-weight"
						inputMode="decimal"
						value={weight}
						onChange={(event) => setWeight(event.target.value)}
						placeholder={commonWeight === undefined ? t("providers.bulk.mixed") : String(commonWeight)}
						aria-invalid={!validWeight}
					/>
				</div>
				<ModelListField
					provider={provider.name}
					mode="allow"
					current={commonModels}
					edit={patch.models}
					onChange={(models) => setPatch({ ...patch, models })}
				/>
				<ModelListField
					provider={provider.name}
					mode="block"
					current={commonBlocked}
					edit={patch.blacklisted_models}
					onChange={(blacklisted_models) => setPatch({ ...patch, blacklisted_models })}
				/>
				{BATCH_SUPPORTED_PROVIDERS.includes(base) && (
					<Choice
						label={t("providers.bulk.batchApi") + " · " + summary(commonBatch)}
						value={boolValue(patch.use_for_batch_api)}
						options={booleanOptions}
						onChange={(value) => setPatch({ ...patch, use_for_batch_api: value === "keep" ? undefined : value === "true" })}
					/>
				)}
				{tiers.length > 0 && (
					<Choice
						label={
							t("providers.bulk.serviceTier") +
							" · " +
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
			</div>
			<div className="bg-card flex justify-end gap-2 border-t px-4 py-4 md:px-8">
				<Button variant="outline" disabled={busy} onClick={onClose}>
					{tc("cancel")}
				</Button>
				<Button
					isLoading={busy}
					disabled={!changed || !validWeight || !selected.length}
					onClick={() =>
						onSubmit({
							action: "update",
							ids: selected.map((key) => key.id),
							patch: { ...patch, weight: weight.trim() ? Number(weight) : undefined },
						})
					}
				>
					{tc("save")}
				</Button>
			</div>
		</>
	);
}

function BulkImport({ provider, busy, onClose, onSubmit }: Omit<Props, "mode">) {
	const { t } = useTranslation("models");
	const { t: tc } = useTranslation("common");
	const [format, setFormat] = useState<ImportFormat>("text");
	const [source, setSource] = useState("");
	const [filename, setFilename] = useState("");
	const [fileError, setFileError] = useState(false);
	const [enabled, setEnabled] = useState(true);
	const [weight, setWeight] = useState("1");
	const [models, setModels] = useState<string[]>(["*"]);
	const [blocked, setBlocked] = useState<string[]>([]);
	const parsed = useMemo(() => {
		try {
			if (!weight.trim()) throw new Error("weight");
			return {
				keys: parseProviderKeyImport(source, format, { weight: Number(weight), enabled, models, blacklisted_models: blocked }),
				error: false,
			};
		} catch {
			return { keys: [], error: true };
		}
	}, [source, format, weight, enabled, models, blocked]);
	return (
		<>
			<div className="grow space-y-5 overflow-y-auto px-4 py-4 md:px-8">
				<div className="space-y-2">
					<Choice
						label={t("providers.bulk.format")}
						value={format}
						onChange={(value) => {
							setFormat(value as ImportFormat);
							setFilename("");
							setFileError(false);
						}}
						options={[
							["text", "TXT"],
							["csv", "CSV"],
							["json", "JSON"],
						]}
					/>
					<p className="text-muted-foreground text-xs">
						{t(format === "text" ? "providers.bulk.textHelp" : format === "csv" ? "providers.bulk.csvHelp" : "providers.bulk.jsonHelp")}
					</p>
					<Label htmlFor="bulk-key-file">{t("providers.bulk.upload")}</Label>
					<Input
						id="bulk-key-file"
						type="file"
						accept=".txt,.csv,.json"
						disabled={busy}
						onChange={async (event) => {
							const file = event.target.files?.[0];
							event.target.value = "";
							if (!file) return;
							setFileError(false);
							if (file.size > 2 * 1024 * 1024) {
								setFileError(true);
								return;
							}
							try {
								const next = await file.text();
								setSource(next);
								setFilename(file.name);
								setFormat(file.name.toLowerCase().endsWith(".json") ? "json" : file.name.toLowerCase().endsWith(".csv") ? "csv" : "text");
							} catch {
								setFileError(true);
							}
						}}
					/>
					{filename && (
						<div className="flex items-center justify-between gap-2 text-sm">
							<span className="truncate">{filename}</span>
							<Button
								variant="ghost"
								size="sm"
								onClick={() => {
									setFilename("");
									setSource("");
								}}
							>
								{t("providers.bulk.clear")}
							</Button>
						</div>
					)}
					{!filename && (
						<>
							<Label htmlFor="bulk-key-source">{t("providers.bulk.paste")}</Label>
							<Textarea
								id="bulk-key-source"
								value={source}
								onChange={(event) => setSource(event.target.value)}
								autoComplete="off"
								spellCheck={false}
								rows={6}
								disabled={busy}
								className="font-mono text-xs"
							/>
						</>
					)}
					{(fileError || parsed.error) && (
						<p role="alert" className="text-destructive text-sm">
							{t("providers.bulk.invalidImport")}
						</p>
					)}
				</div>
				<div className="space-y-4 border-t pt-4">
					<h3 className="text-sm font-medium">{t("providers.bulk.defaults")}</h3>
					<p className="text-muted-foreground text-xs">{t("providers.bulk.defaultsHelp")}</p>
					<div className="flex items-center gap-3">
						<Switch id="bulk-import-enabled" checked={enabled} onCheckedChange={setEnabled} />
						<Label htmlFor="bulk-import-enabled">{t("providers.enabled")}</Label>
					</div>
					<div className="space-y-2">
						<Label htmlFor="bulk-import-weight">{t("providers.weight")}</Label>
						<Input id="bulk-import-weight" inputMode="decimal" value={weight} onChange={(event) => setWeight(event.target.value)} />
					</div>
					<ModelAccessSelector
						mode="allow"
						provider={provider.name}
						unfiltered
						label={<Label>{t("providers.keys.allowedModels")}</Label>}
						value={models}
						onChange={setModels}
					/>
					<ModelAccessSelector
						mode="block"
						provider={provider.name}
						unfiltered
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
			</div>
			<div className="bg-card flex justify-end gap-2 border-t px-4 py-4 md:px-8">
				<Button variant="outline" disabled={busy} onClick={onClose}>
					{tc("cancel")}
				</Button>
				<Button
					disabled={parsed.error || fileError || !parsed.keys.length}
					isLoading={busy}
					onClick={() => onSubmit({ action: "import", keys: parsed.keys })}
				>
					{t("providers.bulk.import")} {parsed.keys.length || ""}
				</Button>
			</div>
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
			<SheetContent
				className="overflow-hidden p-0 pt-4"
				onInteractOutside={(event) => event.preventDefault()}
				data-testid="provider-key-bulk-sheet"
			>
				<SheetHeader className="flex flex-col items-start py-4" headerClassName="mb-0 px-4 md:px-8">
					<SheetTitle className="flex items-center gap-2">
						<Provider provider={props.provider.name} size={24} />
						{props.mode === "import" ? t("providers.bulk.import") : t("providers.bulk.editTitle", { count: props.selected.length })}
					</SheetTitle>
					<SheetDescription>
						{t(props.mode === "import" ? "providers.bulk.importDescription" : "providers.bulk.editDescription")}
					</SheetDescription>
				</SheetHeader>
				{props.mode === "edit" ? <BulkEdit {...props} /> : <BulkImport {...props} />}
			</SheetContent>
		</Sheet>
	);
}