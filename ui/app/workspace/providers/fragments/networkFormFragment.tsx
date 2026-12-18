import { Accordion, AccordionContent, AccordionItem, AccordionTrigger } from "@/components/ui/accordion";
import { Button } from "@/components/ui/button";
import { SecretVarInput } from "@/components/ui/secretVarInput";
import { Form, FormControl, FormDescription, FormField, FormItem, FormLabel, FormMessage } from "@/components/ui/form";
import { HeadersTable } from "@/components/ui/headersTable";
import { Input } from "@/components/ui/input";
import { Switch } from "@/components/ui/switch";
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from "@/components/ui/tooltip";
import { DefaultNetworkConfig } from "@/lib/constants/config";
import { getErrorMessage, setProviderFormDirtyState, useAppDispatch } from "@/lib/store";
import { useUpdateProviderMutation } from "@/lib/store/apis/providersApi";
import { ModelProvider, NetworkConfig, isKnownProvider } from "@/lib/types/config";
import { networkOnlyFormSchema, type SecretVar, type NetworkOnlyFormSchema } from "@/lib/types/schemas";
import {
	clearUnrestorableMaskedHeaders,
	headerSecretVarsEqual,
	toEnvRefString,
	toExtraHeadersPayload,
	toOptionalSecretVarPayload,
	toSecretVarFormValue,
	toSecretVarMapFormValue,
} from "@/lib/utils/secretVarForm";
import { RbacOperation, RbacResource, useRbac } from "@enterprise/lib";
import { zodResolver } from "@hookform/resolvers/zod";
import { TFunction } from "i18next";
import { useCallback, useEffect, useMemo, useRef } from "react";
import { useForm, type DeepPartial, type Resolver, useWatch } from "react-hook-form";
import { Trans, useTranslation } from "react-i18next";
import { toast } from "sonner";
import { buildProviderUpdatePayload } from "../views/utils";

interface NetworkFormFragmentProps {
	provider: ModelProvider;
}

// seconds to human readable time
const secondsToHumanReadable = (seconds: number, t: TFunction<"models">) => {
	// Handle edge cases
	if (!seconds || seconds < 0 || isNaN(seconds)) {
		return t("providers.network.zeroSeconds");
	}
	seconds = Math.floor(seconds);
	const unit = (key: "second" | "minute" | "hour" | "day", count: number) => t(`providers.network.${key}`, { count });
	if (seconds < 60) {
		return unit("second", seconds);
	}
	if (seconds < 3600) {
		const minutes = Math.floor(seconds / 60);
		const remainingSeconds = seconds % 60;
		const parts: string[] = [unit("minute", minutes)];
		if (remainingSeconds > 0) parts.push(unit("second", remainingSeconds));
		return parts.join(" ");
	}
	if (seconds < 86400) {
		const hours = Math.floor(seconds / 3600);
		const minutes = Math.floor((seconds % 3600) / 60);
		const remainingSeconds = seconds % 60;
		const parts: string[] = [unit("hour", hours)];
		if (minutes > 0) parts.push(unit("minute", minutes));
		if (remainingSeconds > 0) parts.push(unit("second", remainingSeconds));
		return parts.join(" ");
	}
	// For >= 1 day, only show non-zero components
	const days = Math.floor(seconds / 86400);
	const hours = Math.floor((seconds % 86400) / 3600);
	const minutes = Math.floor((seconds % 3600) / 60);
	const remainingSeconds = seconds % 60;
	const parts: string[] = [];
	parts.push(unit("day", days));
	if (hours > 0) parts.push(unit("hour", hours));
	if (minutes > 0) parts.push(unit("minute", minutes));
	if (remainingSeconds > 0) parts.push(unit("second", remainingSeconds));
	return parts.join(" ");
};

type NetworkFields = Partial<NonNullable<NetworkOnlyFormSchema["network_config"]>>;

function changedNetworkFields(draft?: DeepPartial<NetworkFields>, baseline?: DeepPartial<NetworkFields>): (keyof NetworkFields)[] {
	const keys = new Set([...Object.keys(draft ?? {}), ...Object.keys(baseline ?? {})] as (keyof NetworkFields)[]);
	return [...keys].filter((key) => {
		if (key === "extra_headers") return !headerSecretVarsEqual(draft?.extra_headers, baseline?.extra_headers);
		if (key === "ca_cert_pem") return toEnvRefString(draft?.ca_cert_pem) !== toEnvRefString(baseline?.ca_cert_pem);
		return !Object.is(draft?.[key], baseline?.[key]);
	});
}

function rebaseHeaderEdits(
	draft: Record<string, SecretVar> = {},
	editedFrom: Record<string, SecretVar> = {},
	snapshot: Record<string, SecretVar> = {},
): Record<string, SecretVar> {
	const changedNames = new Set(
		[...new Set([...Object.keys(draft), ...Object.keys(editedFrom)])]
			.filter((name) => Object.hasOwn(draft, name) !== Object.hasOwn(editedFrom, name) ||
				toEnvRefString(draft[name]) !== toEnvRefString(editedFrom[name]))
			.map((name) => name.toLowerCase()),
	);
	return Object.fromEntries([
		...Object.entries(snapshot).filter(([name]) => !changedNames.has(name.toLowerCase())),
		...Object.entries(draft).filter(([name]) => changedNames.has(name.toLowerCase())),
	]);
}

function networkFormValues(config: ModelProvider["network_config"]): NetworkOnlyFormSchema {
	return {
		network_config: {
			base_url: config?.base_url || undefined,
			extra_headers: toSecretVarMapFormValue(
				config?.extra_headers_secret_vars ?? config?.extra_headers,
			),
			default_request_timeout_in_seconds:
				config?.default_request_timeout_in_seconds ?? DefaultNetworkConfig.default_request_timeout_in_seconds,
			max_retries: config?.max_retries ?? DefaultNetworkConfig.max_retries,
			retry_backoff_initial: config?.retry_backoff_initial ?? DefaultNetworkConfig.retry_backoff_initial,
			retry_backoff_max: config?.retry_backoff_max ?? DefaultNetworkConfig.retry_backoff_max,
			insecure_skip_verify: config?.insecure_skip_verify ?? DefaultNetworkConfig.insecure_skip_verify,
			ca_cert_pem: toSecretVarFormValue(config?.ca_cert_pem as SecretVar | string | undefined),
			stream_idle_timeout_in_seconds:
				config?.stream_idle_timeout_in_seconds ?? DefaultNetworkConfig.stream_idle_timeout_in_seconds,
			keep_alive_timeout_in_seconds:
				config?.keep_alive_timeout_in_seconds ?? DefaultNetworkConfig.keep_alive_timeout_in_seconds,
			max_conns_per_host: config?.max_conns_per_host ?? DefaultNetworkConfig.max_conns_per_host,
			enforce_http2: config?.enforce_http2 ?? DefaultNetworkConfig.enforce_http2,
			http2_ping_interval_in_seconds:
				config?.http2_ping_interval_in_seconds ?? DefaultNetworkConfig.http2_ping_interval_in_seconds,
			allow_private_network: config?.allow_private_network ?? DefaultNetworkConfig.allow_private_network,
		},
	};
}

export function NetworkFormFragment({ provider }: NetworkFormFragmentProps) {
	return <ProviderNetworkForm key={provider.name} provider={provider} />;
}

function ProviderNetworkForm({ provider }: NetworkFormFragmentProps) {
	const { t } = useTranslation("models");
	const dispatch = useAppDispatch();
	const hasUpdateProviderAccess = useRbac(RbacResource.ModelProvider, RbacOperation.Update);
	const [updateProvider, { isLoading: isUpdatingProvider }] = useUpdateProviderMutation();
	const isCustomProvider = !isKnownProvider(provider.name as string);
	const storedHeaderNames = useMemo(
		() => new Set(Object.keys(provider.network_config?.extra_headers ?? {})),
		[provider.network_config?.extra_headers],
	);

	const networkValues = useMemo(() => networkFormValues(provider.network_config), [provider.network_config]);
	const lastSnapshot = useRef(networkValues.network_config);
	const form = useForm<NetworkOnlyFormSchema, any, NetworkOnlyFormSchema>({
		resolver: zodResolver(networkOnlyFormSchema) as Resolver<NetworkOnlyFormSchema, any, NetworkOnlyFormSchema>,
		mode: "onChange",
		reValidateMode: "onChange",
		defaultValues: networkValues,
	});

	const { getValues, reset, setValue, trigger } = form;
	const draftValues = useWatch({ control: form.control, name: "network_config" });
	const isDirty = changedNetworkFields(draftValues, form.formState.defaultValues?.network_config).length > 0;
	const loadNetworkValues = useCallback(
		(snapshot: NetworkOnlyFormSchema, editedFrom: NetworkFields | undefined = lastSnapshot.current) => {
			const draft = getValues("network_config");
			// React Hook Form ignores SecretVar refs when comparing dirty fields.
			const pending = changedNetworkFields(draft, editedFrom);
			const differsFromServer = new Set(changedNetworkFields(draft, snapshot.network_config));
			lastSnapshot.current = snapshot.network_config;
			reset(snapshot);
			for (const key of pending) {
				if (!differsFromServer.has(key)) continue;
				if (key === "extra_headers") {
					const names = new Set(Object.keys(snapshot.network_config?.extra_headers ?? {}));
					const headers = rebaseHeaderEdits(draft?.extra_headers, editedFrom?.extra_headers, snapshot.network_config?.extra_headers);
					setValue("network_config.extra_headers", clearUnrestorableMaskedHeaders(headers, names), { shouldDirty: true });
				} else {
					setValue(`network_config.${key}`, draft?.[key], { shouldDirty: true });
				}
			}
			if (pending.length) void trigger("network_config");
		},
		[getValues, reset, setValue, trigger],
	);

	useEffect(() => {
		dispatch(setProviderFormDirtyState(isDirty));
	}, [isDirty, dispatch]);

	const onSubmit = (data: NetworkOnlyFormSchema) => {
		const requiresBaseUrl = isCustomProvider;
		if (requiresBaseUrl && (data.network_config?.base_url ?? "").trim() === "") {
			if ((provider.network_config?.base_url ?? "").trim() !== "") {
				toast.error(t("providers.cannotRemoveNetwork"));
			} else {
				toast.error(t("providers.baseUrlRequired"));
			}
			return;
		}
		const extraHeaders = data.network_config?.extra_headers
			? toExtraHeadersPayload(data.network_config.extra_headers, storedHeaderNames)
			: undefined;
		if (extraHeaders && extraHeaders.missingValues.length > 0) {
			toast.error(t("providers.extraHeaderValueRequired", { names: extraHeaders.missingValues.join(", ") }));
			return;
		}
		// extra_headers_secret_vars is response-only, so it is not sent back
		const { extra_headers_secret_vars: _headerSecretVars, ...storedNetworkConfig }: Partial<NetworkConfig> = provider.network_config ?? {};
		// Create updated provider configuration
		const updatedProvider = buildProviderUpdatePayload(provider, {
			network_config: {
				...storedNetworkConfig,
				base_url: data.network_config?.base_url || undefined,
				extra_headers: extraHeaders?.headers,
				default_request_timeout_in_seconds:
					data.network_config?.default_request_timeout_in_seconds ?? DefaultNetworkConfig.default_request_timeout_in_seconds,
				max_retries: data.network_config?.max_retries ?? 0,
				retry_backoff_initial: data.network_config?.retry_backoff_initial ?? 500,
				retry_backoff_max: data.network_config?.retry_backoff_max ?? 10000,
				insecure_skip_verify: data.network_config?.insecure_skip_verify ?? false,
				ca_cert_pem: toOptionalSecretVarPayload(data.network_config?.ca_cert_pem),
				stream_idle_timeout_in_seconds:
					data.network_config?.stream_idle_timeout_in_seconds ?? DefaultNetworkConfig.stream_idle_timeout_in_seconds,
				keep_alive_timeout_in_seconds:
					data.network_config?.keep_alive_timeout_in_seconds ?? DefaultNetworkConfig.keep_alive_timeout_in_seconds,
				max_conns_per_host: data.network_config?.max_conns_per_host ?? DefaultNetworkConfig.max_conns_per_host,
				enforce_http2: data.network_config?.enforce_http2 ?? DefaultNetworkConfig.enforce_http2,
				http2_ping_interval_in_seconds:
					data.network_config?.http2_ping_interval_in_seconds ?? DefaultNetworkConfig.http2_ping_interval_in_seconds,
				allow_private_network: data.network_config?.allow_private_network ?? DefaultNetworkConfig.allow_private_network,
			},
		});
		updateProvider(updatedProvider)
			.unwrap()
			.then((saved) => {
				toast.success(t("providers.configUpdated"));
				loadNetworkValues(networkFormValues(saved.network_config), data.network_config);
			})
			.catch((err) => {
				toast.error(t("providers.failedUpdateConfig"), {
					description: getErrorMessage(err),
				});
			});
	};

	useEffect(() => {
		loadNetworkValues(networkValues);
	}, [loadNetworkValues, networkValues]);

	// HTTP/2 PING keepalives only apply when HTTP/2 is enforced
	const enforceHTTP2 = form.watch("network_config.enforce_http2");

	const baseURLRequired = isCustomProvider;
	const hideBaseURL = provider.name === "vllm" || provider.name === "ollama" || provider.name === "sgl";

	return (
		<Form {...form}>
			<form onSubmit={form.handleSubmit(onSubmit)}>
				{/* Network Configuration */}
				<div className="space-y-4 px-4 pb-6 md:px-6">
					<div className="grid grid-cols-1 gap-4">
						{!hideBaseURL && (
							<FormField
								control={form.control}
								name="network_config.base_url"
								render={({ field }) => (
									<FormItem>
										<FormLabel>
											{baseURLRequired ? t("providers.network.baseUrlRequired") : t("providers.network.baseUrlOptional")}
										</FormLabel>
										<FormControl>
											<Input
												placeholder={
													isCustomProvider ? t("providers.network.baseUrlCustomPlaceholder") : t("providers.network.baseUrlPlaceholder")
												}
												{...field}
												value={field.value || ""}
												disabled={!hasUpdateProviderAccess}
											/>
										</FormControl>
										<FormMessage />
									</FormItem>
								)}
							/>
						)}
						<div className="flex w-full flex-row items-start gap-4">
							<FormField
								control={form.control}
								name="network_config.default_request_timeout_in_seconds"
								render={({ field }) => (
									<FormItem className="flex-1">
										<FormLabel>{t("providers.network.timeoutSeconds")}</FormLabel>
										<FormControl>
											<Input
												placeholder="30"
												{...field}
												value={field.value === undefined || Number.isNaN(field.value) ? "" : field.value}
												disabled={!hasUpdateProviderAccess}
												onChange={(e) => {
													const value = e.target.value;
													if (value === "") {
														field.onChange(undefined);
														return;
													}
													const parsed = Number(value);
													if (!Number.isNaN(parsed)) {
														field.onChange(parsed);
													}
													form.trigger("network_config");
												}}
											/>
										</FormControl>
										<FormDescription>{secondsToHumanReadable(field.value, t)}</FormDescription>
										<FormMessage />
									</FormItem>
								)}
							/>
							<FormField
								control={form.control}
								name="network_config.stream_idle_timeout_in_seconds"
								render={({ field }) => (
									<FormItem className="flex-1">
										<FormLabel>{t("providers.network.streamIdleTimeout")}</FormLabel>
										<FormControl>
											<Input
												placeholder="60"
												data-testid="network-config-stream-idle-timeout-input"
												{...field}
												value={field.value === undefined || Number.isNaN(field.value) ? "" : field.value}
												disabled={!hasUpdateProviderAccess}
												onChange={(e) => {
													const value = e.target.value;
													if (value === "") {
														field.onChange(undefined);
														return;
													}
													const parsed = Number(value);
													if (!Number.isNaN(parsed)) {
														field.onChange(parsed);
													}
													form.trigger("network_config");
												}}
											/>
										</FormControl>
										<FormDescription>
											{field.value ? secondsToHumanReadable(field.value, t) : ""} {t("providers.network.streamIdleHelp")}
										</FormDescription>
										<FormMessage />
									</FormItem>
								)}
							/>
							<FormField
								control={form.control}
								name="network_config.max_retries"
								render={({ field }) => (
									<FormItem className="flex-1">
										<FormLabel>{t("providers.network.maxRetries")}</FormLabel>
										<FormControl>
											<Input
												placeholder="0"
												{...field}
												value={field.value === undefined || Number.isNaN(field.value) ? "" : field.value}
												disabled={!hasUpdateProviderAccess}
												onChange={(e) => {
													const value = e.target.value;
													if (value === "") {
														field.onChange(undefined);
														return;
													}
													const parsed = Number(value);
													if (!Number.isNaN(parsed)) {
														field.onChange(parsed);
													}
													form.trigger("network_config");
												}}
											/>
										</FormControl>
										<FormMessage />
									</FormItem>
								)}
							/>
						</div>
						<div className="flex w-full flex-row items-start gap-4">
							<FormField
								control={form.control}
								name="network_config.retry_backoff_initial"
								render={({ field }) => (
									<FormItem className="flex-1">
										<FormLabel>{t("providers.network.initialBackoff")}</FormLabel>
										<FormControl>
											<Input
												placeholder={t("providers.network.placeholderInitialBackoff")}
												{...field}
												value={field.value === undefined || Number.isNaN(field.value) ? "" : field.value}
												disabled={!hasUpdateProviderAccess}
												onChange={(e) => {
													const value = e.target.value;
													if (value === "") {
														field.onChange(undefined);
														return;
													}
													const parsed = Number(value);
													if (!Number.isNaN(parsed)) {
														field.onChange(parsed);
													}
													form.trigger("network_config");
												}}
											/>
										</FormControl>
										<FormMessage />
									</FormItem>
								)}
							/>
							<FormField
								control={form.control}
								name="network_config.retry_backoff_max"
								render={({ field }) => (
									<FormItem className="flex-1">
										<FormLabel>{t("providers.network.maxBackoff")}</FormLabel>
										<FormControl>
											<Input
												placeholder={t("providers.network.placeholderMaxBackoff")}
												{...field}
												value={field.value === undefined || Number.isNaN(field.value) ? "" : field.value}
												disabled={!hasUpdateProviderAccess}
												onChange={(e) => {
													const value = e.target.value;
													if (value === "") {
														field.onChange(undefined);
														return;
													}
													const parsed = Number(value);
													if (!Number.isNaN(parsed)) {
														field.onChange(parsed);
													}
													form.trigger("network_config");
												}}
											/>
										</FormControl>
										<FormMessage />
									</FormItem>
								)}
							/>
						</div>
						<div className="flex w-full flex-row items-start gap-4">
							<FormField
								control={form.control}
								name="network_config.max_conns_per_host"
								render={({ field }) => (
									<FormItem className="flex-1">
										<FormLabel>{t("providers.network.maxConnsPerHost")}</FormLabel>
										<FormControl>
											<Input
												data-testid="network-config-max-conns-per-host-input"
												placeholder="5000"
												{...field}
												value={field.value === undefined || Number.isNaN(field.value) ? "" : field.value}
												disabled={!hasUpdateProviderAccess}
												onChange={(e) => {
													const value = e.target.value;
													if (value === "") {
														field.onChange(undefined);
														return;
													}
													const parsed = Number(value);
													if (!Number.isNaN(parsed)) {
														field.onChange(parsed);
													}
													form.trigger("network_config");
												}}
											/>
										</FormControl>
										<FormDescription>{t("providers.network.maxConnsHelp")}</FormDescription>
										<FormMessage />
									</FormItem>
								)}
							/>
							<FormField
								control={form.control}
								name="network_config.keep_alive_timeout_in_seconds"
								render={({ field }) => (
									<FormItem className="flex-1">
										<FormLabel>{t("providers.network.keepAliveTimeout")}</FormLabel>
										<FormControl>
											<Input
												data-testid="network-config-keep-alive-timeout-input"
												placeholder="30"
												{...field}
												value={field.value === undefined || Number.isNaN(field.value) ? "" : field.value}
												disabled={!hasUpdateProviderAccess}
												onChange={(e) => {
													const value = e.target.value;
													if (value === "") {
														field.onChange(undefined);
														return;
													}
													const parsed = Number(value);
													if (!Number.isNaN(parsed)) {
														field.onChange(parsed);
													}
													form.trigger("network_config");
												}}
											/>
										</FormControl>
										<FormDescription>
											{field.value ? secondsToHumanReadable(field.value, t) : ""} {t("providers.network.keepAliveHelp")}
										</FormDescription>
										<FormMessage />
									</FormItem>
								)}
							/>
						</div>
						<FormField
							control={form.control}
							name="network_config.enforce_http2"
							render={({ field }) => (
								<FormItem className="flex flex-row items-center justify-between">
									<div className="space-y-0.5">
										<FormLabel>{t("providers.network.enforceHttp2")}</FormLabel>
										<FormDescription>{t("providers.network.enforceHttp2Help")}</FormDescription>
									</div>
									<FormControl>
										<Switch
											checked={field.value ?? false}
											onCheckedChange={field.onChange}
											disabled={!hasUpdateProviderAccess}
											data-testid="network-config-enforce-http2"
										/>
									</FormControl>
								</FormItem>
							)}
						/>
						<FormField
							control={form.control}
							name="network_config.http2_ping_interval_in_seconds"
							render={({ field }) => (
								<FormItem>
									<FormLabel>{t("providers.network.http2PingInterval")}</FormLabel>
									<FormControl>
										<Input
											data-testid="network-config-http2-ping-interval-input"
											placeholder="0"
											{...field}
											value={field.value === undefined || Number.isNaN(field.value) ? "" : field.value}
											disabled={!hasUpdateProviderAccess || !enforceHTTP2}
											onChange={(e) => {
												const value = e.target.value;
												if (value === "") {
													field.onChange(undefined);
													return;
												}
												const parsed = Number(value);
												if (!Number.isNaN(parsed)) {
													field.onChange(parsed);
												}
												form.trigger("network_config");
											}}
										/>
									</FormControl>
									<FormDescription>
										{field.value ? secondsToHumanReadable(field.value, t) : ""} {t("providers.network.http2PingHelp")}
									</FormDescription>
									<FormMessage />
								</FormItem>
							)}
						/>
						<FormField
							control={form.control}
							name="network_config.allow_private_network"
							render={({ field }) => (
								<FormItem className="flex flex-row items-center justify-between">
									<div className="space-y-0.5">
										<FormLabel>{t("providers.allowPrivateNetwork")}</FormLabel>
										<FormDescription>
											<Trans t={t} i18nKey="providers.network.allowPrivateHelp" components={{ code: <code /> }} />
										</FormDescription>
									</div>
									<FormControl>
										<Switch
											checked={field.value ?? false}
											onCheckedChange={field.onChange}
											disabled={!hasUpdateProviderAccess}
											data-testid="network-config-allow-private-network"
										/>
									</FormControl>
								</FormItem>
							)}
						/>
						<FormField
							control={form.control}
							name="network_config.extra_headers"
							render={({ field }) => (
								<FormItem>
									<FormControl>
										<HeadersTable
											value={field.value || {}}
											onChange={(headers) => field.onChange(clearUnrestorableMaskedHeaders(headers, storedHeaderNames))}
											keyPlaceholder={t("providers.headerName")}
											valuePlaceholder={t("providers.headerValue")}
											label={t("providers.extraHeaders")}
											disabled={!hasUpdateProviderAccess}
											useSecretVarInput
										/>
									</FormControl>
									<FormDescription>
										<Trans t={t} i18nKey="providers.extraHeadersSecretHelp" components={{ code: <code /> }} />
									</FormDescription>
									<FormMessage />
								</FormItem>
							)}
						/>
						<Accordion type="single" collapsible className="w-full">
							<AccordionItem value="tls-config" className="border-b-0">
								<AccordionTrigger className="py-0" data-testid="tls-config-trigger">
									<span className="text-sm font-medium">{t("providers.network.tlsCertificate")}</span>
								</AccordionTrigger>
								<AccordionContent className="space-y-4 pt-4 pb-0">
									<FormField
										control={form.control}
										name="network_config.insecure_skip_verify"
										render={({ field }) => (
											<FormItem className="flex flex-row items-center justify-between rounded-lg border p-4">
												<div className="space-y-0.5">
													<FormLabel>{t("providers.network.skipTls")}</FormLabel>
													<FormDescription>{t("providers.network.skipTlsHelp")}</FormDescription>
												</div>
												<FormControl>
													<Switch
														checked={field.value ?? false}
														onCheckedChange={field.onChange}
														disabled={!hasUpdateProviderAccess}
														data-testid="network-config-insecure-skip-verify"
													/>
												</FormControl>
											</FormItem>
										)}
									/>
									<FormField
										control={form.control}
										name="network_config.ca_cert_pem"
										render={({ field }) => (
											<FormItem>
												<FormLabel>{t("providers.caCertPemOptional")}</FormLabel>
												<FormControl>
													<SecretVarInput
														variant="textarea"
														placeholder={t("providers.network.caCertPlaceholder")}
														className="font-mono text-xs"
														rows={6}
														hideValueWhenEnv
														redactNonEnvValue
														{...field}
														value={field.value}
														disabled={!hasUpdateProviderAccess}
														data-testid="network-config-ca-cert-pem"
													/>
												</FormControl>
												<FormDescription>{t("providers.network.caCertPemHelp")}</FormDescription>
												<FormMessage />
											</FormItem>
										)}
									/>
								</AccordionContent>
							</AccordionItem>
						</Accordion>
					</div>
				</div>

				{/* Form Actions */}
				<div className="bg-card sticky bottom-0 flex justify-end space-x-2 rounded-b-sm border-t px-4 py-4 md:px-6">
					{!hideBaseURL && (
						<Button
							type="button"
							variant="outline"
							onClick={() => {
								form.reset({
									network_config: undefined,
								});
								onSubmit(form.getValues());
							}}
							disabled={
								!hasUpdateProviderAccess ||
								isUpdatingProvider ||
								!provider.network_config ||
								!provider.network_config.base_url ||
								provider.network_config.base_url.trim() === ""
							}
						>
							{t("providers.removeConfiguration")}
						</Button>
					)}
					<TooltipProvider>
						<Tooltip>
							<TooltipTrigger asChild>
								<Button type="submit" disabled={!isDirty || !hasUpdateProviderAccess} isLoading={isUpdatingProvider}>
									{t("providers.saveNetworkConfig")}
								</Button>
							</TooltipTrigger>
							{(!isDirty || !form.formState.isValid) && (
								<TooltipContent>
									<p>
										{!isDirty && !form.formState.isValid
											? t("providers.noChangesAndValidation")
											: !isDirty
												? t("providers.noChanges")
												: t("providers.pleaseFixValidation")}
									</p>
								</TooltipContent>
							)}
						</Tooltip>
					</TooltipProvider>
				</div>
			</form>
		</Form>
	);
}