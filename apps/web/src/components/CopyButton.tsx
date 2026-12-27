import { useEffect, useRef, useState } from "react";

interface CopyButtonProps {
  readonly text: string;
  readonly label: string;
  readonly accessibleLabel?: string;
}

let lastAnnouncement = "";

function legacyCopy(text: string): boolean {
  const previousFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  const field = document.createElement("textarea");
  field.value = text;
  field.setAttribute("readonly", "");
  field.style.position = "fixed";
  field.style.insetBlockStart = "0";
  field.style.opacity = "0";
  document.body.appendChild(field);
  field.select();
  try {
    return document.execCommand("copy");
  } finally {
    field.remove();
    previousFocus?.focus({ preventScroll: true });
  }
}

export function CopyButton({ text, label, accessibleLabel }: CopyButtonProps) {
  const [hydrated, setHydrated] = useState(false);
  const [status, setStatus] = useState<"idle" | "copied" | "failed">("idle");
  const [message, setMessage] = useState("");
  const timerRef = useRef<number | null>(null);

  useEffect(() => {
    setHydrated(true);
    return () => {
      if (timerRef.current !== null) {
        window.clearTimeout(timerRef.current);
      }
    };
  }, []);

  async function handleCopy(): Promise<void> {
    let ok = false;
    try {
      if (navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
        await navigator.clipboard.writeText(text);
        ok = true;
      } else {
        ok = legacyCopy(text);
      }
    } catch {
      ok = legacyCopy(text);
    }

    if (timerRef.current !== null) {
      window.clearTimeout(timerRef.current);
    }

    const baseMessage = ok ? "Copied" : "Copy failed";
    // Append NBSP when repeating so VoiceOver announces consecutive copies.
    const announcement = baseMessage === lastAnnouncement ? `${baseMessage}\u00A0` : baseMessage;
    lastAnnouncement = announcement;

    setStatus(ok ? "copied" : "failed");
    setMessage(announcement);

    timerRef.current = window.setTimeout(() => {
      setStatus("idle");
      setMessage("");
      timerRef.current = null;
    }, 2000);
  }

  return (
    <span className="copy-wrap">
      <button
        type="button"
        className="btn btn-secondary btn-compact copy-btn"
        disabled={!hydrated}
        aria-label={status === "idle" ? accessibleLabel : undefined}
        data-copied={status === "copied" ? "" : undefined}
        data-failed={status === "failed" ? "" : undefined}
        onClick={() => {
          void handleCopy();
        }}
      >
        <svg
          width="15"
          height="15"
          viewBox="0 0 16 16"
          aria-hidden="true"
          fill="none"
          stroke="currentColor"
          strokeWidth="1.4"
        >
          <rect x="5" y="5" width="9" height="9" rx="1" />
          <path d="M10 3V1.5H1.5V10H3" />
        </svg>
        <span>{status === "copied" ? "Copied" : status === "failed" ? "Copy failed" : label}</span>
      </button>
      <span className="copy-status visually-hidden" role="status" aria-live="polite">
        {message}
      </span>
    </span>
  );
}
