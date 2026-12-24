"use client";

import { useEffect } from "react";
import { AlertCircle, Clock, Play, RotateCcw, ShieldAlert, X } from "lucide-react";
import { formatErrorCode, formatStageLabel, formatTime, formatBytes } from "@/lib/format";
import type { FaultMode, JobEvent, JobRecord } from "@/lib/types";
import { StatusPill, TierPill } from "./StatusPill";

interface EventDrawerProps {
  job: JobRecord | null;
  events: JobEvent[];
  loading: boolean;
  onClose: () => void;
  onSetFault: (jobId: string, mode: FaultMode) => Promise<void>;
  onTickJob: (jobId: string) => Promise<void>;
  busy: boolean;
}

const LEVEL_STYLES: Record<string, string> = {
  info: "border-[#d8dce3] bg-white text-[#111827]",
  warn: "border-[#fde68a] bg-[#fffbeb] text-[#92400e]",
  error: "border-[#fecaca] bg-[#fef2f2] text-[#991b1b]",
};

export function EventDrawer({
  job,
  events,
  loading,
  onClose,
  onSetFault,
  onTickJob,
  busy,
}: EventDrawerProps) {
  useEffect(() => {
    if (!job) return;
    const handleKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onClose();
    };
    window.addEventListener("keydown", handleKey);
    return () => window.removeEventListener("keydown", handleKey);
  }, [job, onClose]);

  if (!job) return null;

  const metrics = job.metrics_json ?? {};
  const parseTier = typeof metrics.parse_tier === "string" ? metrics.parse_tier : null;

  return (
    <div
      className="fixed inset-0 z-50 flex justify-end bg-[#111827]/35"
      role="dialog"
      aria-modal="true"
      aria-label={`Event timeline for ${job.filename}`}
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <aside className="flex h-full w-full max-w-[560px] flex-col border-l border-[var(--border-structural)] bg-white shadow-2xl">
        <div className="flex items-start justify-between gap-3 border-b border-[var(--border-structural)] px-5 py-4">
          <div className="min-w-0">
            <h2
              className="truncate text-lg font-semibold text-[var(--ink-primary)]"
              style={{ fontFamily: "var(--font-display)" }}
            >
              {job.filename}
            </h2>
            <p className="mt-1 font-mono text-xs text-[var(--ink-secondary)] tabular-nums">
              {job.id} | {job.doc_id} | v{job.version} | {formatBytes(job.size_bytes)}
            </p>
          </div>
          <button
            type="button"
            onClick={onClose}
            aria-label="Close event timeline"
            className="ops-btn ops-btn-secondary !p-2"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="flex-1 overflow-y-auto px-5 py-4">
          <div className="flex flex-wrap items-center gap-2">
            <StatusPill status={job.status} />
            <TierPill tier={parseTier} />
            <span className="ops-pill border-[var(--border-structural)] bg-[var(--bg-canvas)] font-mono text-[var(--ink-secondary)] tabular-nums">
              Attempts {job.attempt_count}/{job.max_attempts}
            </span>
            <span className="ops-pill border-[var(--border-structural)] bg-[var(--bg-canvas)] font-mono text-[var(--ink-secondary)] tabular-nums">
              SHA {job.file_hash.slice(0, 10)}
            </span>
          </div>

          {job.error_code ? (
            <div className="mt-4 rounded-md border border-[#fecaca] bg-[#fef2f2] p-3 text-sm text-[#991b1b]">
              <div className="flex items-center gap-2 font-medium">
                <AlertCircle className="h-4 w-4 shrink-0" />
                <span>{formatErrorCode(job.error_code)}</span>
              </div>
              {job.error_message ? (
                <p className="mt-1 text-xs text-[#7f1d1d]">{job.error_message}</p>
              ) : null}
              {job.remediation_hint ? (
                <p className="mt-1.5 text-xs text-[#4b5563]">
                  Recovery: {job.remediation_hint}
                </p>
              ) : null}
            </div>
          ) : null}

          {job.status !== "tombstoned" ? (
            <div className="mt-4 rounded-md border border-[var(--border-structural)] bg-[var(--bg-canvas)] p-3">
              <p className="text-xs font-medium text-[var(--ink-secondary)]">
                Sandbox worker & fault controls
              </p>
              <div className="mt-2.5 flex flex-wrap gap-2">
                <button
                  type="button"
                  disabled={busy || (job.status !== "queued" && job.status !== "processing")}
                  onClick={() => void onTickJob(job.id)}
                  className="ops-btn ops-btn-primary"
                >
                  <Play className="h-3.5 w-3.5" />
                  <span>Run This Job</span>
                </button>
                <button
                  type="button"
                  disabled={busy || job.status === "active"}
                  onClick={() => void onSetFault(job.id, "lease_expiry")}
                  className="ops-btn ops-btn-secondary"
                >
                  <Clock className="h-3.5 w-3.5" />
                  <span>Expire Lease</span>
                </button>
                <button
                  type="button"
                  disabled={busy || job.status === "active"}
                  onClick={() => void onSetFault(job.id, "rate_limit_429")}
                  className="ops-btn ops-btn-secondary"
                >
                  <ShieldAlert className="h-3.5 w-3.5" />
                  <span>Inject 429</span>
                </button>
                {job.fault_mode ? (
                  <button
                    type="button"
                    disabled={busy}
                    onClick={() => void onSetFault(job.id, "clear")}
                    className="ops-btn ops-btn-secondary"
                  >
                    <RotateCcw className="h-3.5 w-3.5" />
                    <span>Clear Fault</span>
                  </button>
                ) : null}
              </div>
            </div>
          ) : null}

          <div className="mt-5">
            <h3 className="text-sm font-semibold text-[var(--ink-primary)]">
              Stage event timeline
            </h3>
            {loading ? (
              <p className="mt-3 text-sm text-[var(--ink-secondary)]">Loading timeline...</p>
            ) : events.length === 0 ? (
              <p className="mt-3 text-sm text-[var(--ink-secondary)]">No events recorded yet.</p>
            ) : (
              <ol className="mt-3 space-y-2.5">
                {events.map((ev, index) => (
                  <li
                    key={ev.id ?? index}
                    className={`rounded-md border p-3 ${LEVEL_STYLES[ev.level] ?? LEVEL_STYLES.info}`}
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <span className="text-xs font-semibold">
                        {formatStageLabel(ev.stage)}
                      </span>
                      <span className="font-mono text-[11px] text-[var(--ink-secondary)] tabular-nums">
                        {formatTime(ev.created_at)}
                        {ev.duration_ms > 0 ? ` | ${ev.duration_ms} ms` : ""}
                      </span>
                    </div>
                    <p className="mt-1 text-xs leading-relaxed text-[var(--ink-secondary)]">
                      {ev.message}
                    </p>
                  </li>
                ))}
              </ol>
            )}
          </div>
        </div>
      </aside>
    </div>
  );
}
