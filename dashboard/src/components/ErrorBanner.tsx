// Shared error/warning banner with optional manual retry.
// amber = recoverable data-layer issue, rose = action failure.

interface ErrorBannerProps {
  message: string;
  onRetry?: () => void;
  tone?: "warning" | "danger";
  className?: string;
}

const tones = {
  warning:
    "border-amber-500/40 bg-amber-500/10 text-amber-400",
  danger: "border-rose-500/40 bg-rose-500/10 text-rose-400",
} as const;

export default function ErrorBanner({
  message,
  onRetry,
  tone = "warning",
  className = "",
}: ErrorBannerProps) {
  return (
    <div
      role="alert"
      className={`flex flex-wrap items-center justify-between gap-3 rounded-md border px-4 py-2.5 text-sm ${tones[tone]} ${className}`}
    >
      <span>{message}</span>
      {onRetry && (
        <button
          type="button"
          onClick={onRetry}
          className="rounded-md border border-current/30 bg-transparent px-2.5 py-1 text-xs font-semibold uppercase tracking-wider hover:bg-white/5"
        >
          Retry now
        </button>
      )}
    </div>
  );
}
