import { cn } from "@/lib/utils";
import { FileTextIcon, UploadIcon, XIcon } from "lucide-react";
import { Button } from "./button";
import { useRef, useState } from "react";

interface FileDropzoneProps {
	inputId: string;
	inputTestId?: string;
	testId?: string;
	accept: string;
	label: string;
	hint: string;
	disabled?: boolean;
	onFile: (file: File) => void;
	onReject: () => void;
	selected?: {
		name: string;
		status?: string;
		clearLabel: string;
		clearTestId?: string;
		onClear: () => void;
	};
}

export function FileDropzone({
	inputId,
	inputTestId,
	testId,
	accept,
	label,
	hint,
	disabled,
	onFile,
	onReject,
	selected,
}: FileDropzoneProps) {
	const input = useRef<HTMLInputElement>(null);
	const [dragging, setDragging] = useState(false);
	return (
		<div
			className="min-w-0"
			data-testid={testId}
			onDragOver={(event) => {
				if (!event.dataTransfer.types.includes("Files")) return;
				event.preventDefault();
				event.dataTransfer.dropEffect = disabled ? "none" : "copy";
				if (!disabled) setDragging(true);
			}}
			onDragLeave={(event) => {
				if (!(event.relatedTarget instanceof Node) || !event.currentTarget.contains(event.relatedTarget)) setDragging(false);
			}}
			onDrop={(event) => {
				event.preventDefault();
				setDragging(false);
				if (disabled) return;
				const files = event.dataTransfer.files;
				if (files.length === 1) onFile(files[0]);
				else if (files.length > 1) onReject();
			}}
		>
			<input
				ref={input}
				id={inputId}
				data-testid={inputTestId}
				type="file"
				accept={accept}
				disabled={disabled}
				hidden
				onChange={(event) => {
					const file = event.currentTarget.files?.[0];
					event.currentTarget.value = "";
					if (file) onFile(file);
				}}
			/>
			{selected ? (
				<div className={cn("border-input flex min-h-11 items-center gap-2 rounded-sm border px-2", dragging && "border-primary bg-accent")}>
					<button
						type="button"
						disabled={disabled}
						aria-label={label}
						title={label}
						onClick={() => input.current?.click()}
						className="hover:bg-accent/50 focus-visible:ring-ring flex min-w-0 flex-1 cursor-pointer items-center gap-2 rounded-sm px-2 py-2 text-left outline-none focus-visible:ring-1 disabled:cursor-not-allowed disabled:opacity-50"
					>
						<FileTextIcon className="text-muted-foreground size-4 shrink-0" aria-hidden="true" />
						<span className="min-w-0 flex-1 truncate text-sm font-medium">{selected.name}</span>
						<UploadIcon className="text-muted-foreground size-4 shrink-0" aria-hidden="true" />
					</button>
					{selected.status && (
						<span role="status" className="text-muted-foreground shrink-0 text-xs">
							{selected.status}
						</span>
					)}
					<Button
						type="button"
						variant="ghost"
						size="icon-sm"
						aria-label={selected.clearLabel}
						title={selected.clearLabel}
						data-testid={selected.clearTestId}
						disabled={disabled}
						onClick={selected.onClear}
					>
						<XIcon className="size-4" aria-hidden="true" />
					</Button>
				</div>
			) : (
				<button
					type="button"
					disabled={disabled}
					aria-label={label}
					aria-describedby={`${inputId}-hint`}
					onClick={() => input.current?.click()}
					className={cn(
						"border-input bg-background hover:bg-accent/50 focus-visible:ring-ring flex min-h-20 w-full cursor-pointer items-center justify-center gap-3 rounded-sm border border-dashed px-4 py-3 text-left outline-none focus-visible:ring-1 disabled:cursor-not-allowed disabled:opacity-50",
						dragging && "border-primary bg-accent",
					)}
				>
					<UploadIcon className="text-muted-foreground size-5 shrink-0" aria-hidden="true" />
					<span className="flex min-w-0 flex-col gap-1">
						<span className="text-sm font-medium">{label}</span>
						<span id={`${inputId}-hint`} className="text-muted-foreground text-xs">
							{hint}
						</span>
					</span>
				</button>
			)}
		</div>
	);
}