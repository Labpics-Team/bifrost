import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { getErrorMessage } from "@/lib/store";
import { useExportLogsMutation } from "@/lib/store/apis/logsApi";
import type { LogEntry, LogFilters } from "@/lib/types/logs";
import { cn } from "@/lib/utils";
import { downloadCSV } from "@/lib/utils/csv";
import { Download, Loader2, ShieldCheck, X } from "lucide-react";
import { useEffect, useMemo, useRef, useState } from "react";
import { useTranslation } from "react-i18next";
import { toast } from "sonner";
import { DEFAULT_MAX_EXPORT_LIMIT, formatActiveFiltersSummary, logsToCSV, normalizeExportFilters } from "../utils/logsExport";
import { getLocale } from "@/lib/i18n";

export type LogsExportScope = "current_page" | "all";

interface LogsExportDialogProps {
	open: boolean;
	onOpenChange: (open: boolean) => void;
	filters: LogFilters;
	currentPageLogs: LogEntry[];
	sortBy?: string;
	order?: string;
}

/**
 * Modal dialog for exporting filtered logs to CSV.
 * Supports exporting the currently visible table rows or one snapshot of matching logs up to 10,000.
 */
export function LogsExportDialog({
	open,
	onOpenChange,
	filters,
	currentPageLogs,
	sortBy = "timestamp",
	order = "desc",
}: LogsExportDialogProps) {
	const { t } = useTranslation("observability");
	const { t: tCommon } = useTranslation("common");
	const [exportScope, setExportScope] = useState<LogsExportScope>("current_page");
	const [exportMaxLimit, setExportMaxLimit] = useState("");
	const [triggerExport] = useExportLogsMutation();
	const pending = useRef<ReturnType<typeof triggerExport> | null>(null);
	const [acceptedView, setAcceptedView] = useState<{ filters: LogFilters; pageCount: number } | null>(null);
	const isExporting = acceptedView !== null;

	useEffect(() => {
		if (!open) return;
		if (!pending.current) {
			setExportScope("current_page");
			setExportMaxLimit("");
		}
		const dismiss = () => onOpenChange(false);
		window.addEventListener("popstate", dismiss);
		return () => window.removeEventListener("popstate", dismiss);
	}, [open, onOpenChange]);

	// The mounted Logs dialog owns the accepted request, even with its panel closed.
	useEffect(() => {
		return () => {
			const request = pending.current;
			pending.current = null;
			request?.abort();
			request?.reset();
		};
	}, []);

	const displayFilters = acceptedView?.filters ?? filters;
	const activeFilters = useMemo(() => formatActiveFiltersSummary(displayFilters), [displayFilters]);
	const pageCount = acceptedView?.pageCount ?? currentPageLogs.length;

	const handleCancel = () => {
		const request = pending.current;
		if (request) {
			pending.current = null;
			request.abort();
			request.reset();
			setAcceptedView(null);
			toast.info(t("logs.export.toastCancelled"), { id: "logs-export-cancel" });
		} else {
			onOpenChange(false);
		}
	};

	const handleExport = async () => {
		if (pending.current) return;
		if (exportScope === "current_page") {
			if (currentPageLogs.length === 0) {
				toast.info(t("logs.export.toastNoLogsOnPage"));
				return;
			}
			const csv = logsToCSV(currentPageLogs);
			downloadCSV(csv, "logs");
			toast.success(t("logs.export.toastExported", { count: currentPageLogs.length }));
			onOpenChange(false);
			return;
		}

		const userCap = exportMaxLimit ? Number(exportMaxLimit) : DEFAULT_MAX_EXPORT_LIMIT;
		if (!Number.isInteger(userCap) || userCap < 1) {
			toast.error(t("logs.export.toastInvalidMax"));
			return;
		}

		const request = triggerExport({
			filters: normalizeExportFilters(filters),
			limit: Math.min(userCap, DEFAULT_MAX_EXPORT_LIMIT),
			sortBy,
			order,
		});
		pending.current = request;
		setAcceptedView({ filters, pageCount: currentPageLogs.length });
		try {
			const logs = await request.unwrap();
			if (pending.current !== request) return;
			// A gateway without snapshot support still returns the ordinary page object.
			if (!Array.isArray(logs)) throw new Error(tCommon("apiErrors.unexpected"));
			if (logs.length === 0) {
				toast.info(t("logs.export.toastNoMatch"));
			} else {
				downloadCSV(logsToCSV(logs), "logs");
				toast.success(t("logs.export.toastExported", { count: logs.length }));
			}
			onOpenChange(false);
		} catch (error) {
			if (pending.current === request) {
				toast.error(t("logs.export.toastFailed", { error: getErrorMessage(error) }));
			}
		} finally {
			if (pending.current === request) {
				pending.current = null;
				request.reset();
				setAcceptedView(null);
			}
		}
	};

	return (
		<Dialog open={open} onOpenChange={onOpenChange}>
			<DialogContent className="sm:max-w-[425px]">
				<DialogHeader className="pb-0">
					<DialogTitle>{t("logs.export.title")}</DialogTitle>
					<DialogDescription>{t("logs.export.description")}</DialogDescription>
				</DialogHeader>

				<div className="space-y-4">
					<div className="space-y-2">
						<Label className="text-sm">{t("logs.export.scope")}</Label>
						<div className="grid grid-cols-1 gap-2 sm:grid-cols-2" data-testid="logs-export-scope">
							<button
								type="button"
								data-testid="logs-export-scope-current"
								disabled={isExporting}
								onClick={() => setExportScope("current_page")}
								className={cn(
									"flex cursor-pointer flex-col items-center gap-1 rounded-md border px-3 py-3 text-sm transition-colors",
									exportScope === "current_page"
										? "border-primary bg-primary/5 text-foreground"
										: "border-border text-muted-foreground hover:border-primary/50 hover:text-foreground",
									isExporting && "cursor-not-allowed opacity-60",
								)}
							>
								<span className="font-medium">{t("logs.export.currentPage")}</span>
								<span className="text-muted-foreground text-xs">{t("logs.export.entriesCount", { count: pageCount })}</span>
							</button>

							<button
								type="button"
								data-testid="logs-export-scope-all"
								disabled={isExporting}
								onClick={() => setExportScope("all")}
								className={cn(
									"flex cursor-pointer flex-col items-center gap-1 rounded-md border px-3 py-3 text-sm transition-colors",
									exportScope === "all"
										? "border-primary bg-primary/5 text-foreground"
										: "border-border text-muted-foreground hover:border-primary/50 hover:text-foreground",
									isExporting && "cursor-not-allowed opacity-60",
								)}
							>
								<span className="font-medium">{t("logs.export.allEntries")}</span>
							</button>
						</div>
					</div>

					{exportScope === "all" && (
						<div className="space-y-2">
							<Label htmlFor="logs-export-max-limit" className="text-sm">
								{t("logs.export.maxEntries")} <span className="text-muted-foreground font-normal">{t("logs.export.maxEntriesHint")}</span>
							</Label>
							<Input
								id="logs-export-max-limit"
								data-testid="logs-export-max-limit"
								type="number"
								min="1"
								max={DEFAULT_MAX_EXPORT_LIMIT}
								disabled={isExporting}
								placeholder={t("logs.export.defaultMax", {
									value: DEFAULT_MAX_EXPORT_LIMIT.toLocaleString(getLocale()),
								})}
								value={exportMaxLimit}
								onChange={(e) => setExportMaxLimit(e.target.value)}
							/>
						</div>
					)}

					{activeFilters.length > 0 && (
						<p className="text-muted-foreground text-xs leading-relaxed">
							{t("logs.export.filtersApplied", { filters: activeFilters.join(", ") })}
						</p>
					)}

					<div className="text-muted-foreground flex items-center gap-2">
						<ShieldCheck className="h-3.5 w-3.5 shrink-0" />
						<p className="text-xs">{t("logs.export.bodiesExcluded")}</p>
					</div>
				</div>

				<DialogFooter className="pt-0">
					<Button variant="outline" onClick={handleCancel} data-testid="logs-export-cancel-btn">
						{isExporting ? (
							<>
								<X className="mr-1 h-3.5 w-3.5" />
								{t("logs.export.cancelExport")}
							</>
						) : (
							tCommon("cancel")
						)}
					</Button>

					<Button onClick={handleExport} disabled={isExporting} data-testid="logs-export-confirm-btn">
						{isExporting ? (
							<>
								<Loader2 className="h-4 w-4 animate-spin" />
								{t("logs.export.exporting")}
							</>
						) : (
							<>
								<Download className="h-4 w-4" />
								{t("logs.export.exportCsv")}
							</>
						)}
					</Button>
				</DialogFooter>
			</DialogContent>
		</Dialog>
	);
}