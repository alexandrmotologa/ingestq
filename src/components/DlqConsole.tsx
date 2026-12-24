"use client";

import { useCallback, useEffect, useState } from "react";
import { AlertTriangle, CheckSquare, ChevronDown, RefreshCw, RotateCcw, Square } from "lucide-react";
import {
  fetchDlqJobs,
  fetchJobs,
  replayDlqBulk,
  replayDlqJob,
  runWorkerDrain,
} from "@/lib/api";
import { formatErrorCode, formatTime } from "@/lib/format";
import type { EncodingOverride, JobRecord, OverrideConfig, ParseTier } from "@/lib/types";
import { NavBar } from "./NavBar";
import { StatusPill } from "./StatusPill";

export function DlqConsole() {
  const [jobs, setJobs] = useState<JobRecord[]>([]);
  const [backendName, setBackendName] = useState<string>("");
  const [selectedIds, setSelectedIds] = useState<string[]>([]);
  const [loading, setLoading] = useState<boolean>(true);
  const [busy, setBusy] = useState<boolean>(false);
  const [notice, setNotice] = useState<{ kind: "info" | "error"; text: string } | null>(null);

  const [encodingPatch, setEncodingPatch] = useState<Record<string, EncodingOverride | "">>({});
  const [tierPatch, setTierPatch] = useState<Record<string, ParseTier | "">>({});
  const [simulateRecovery, setSimulateRecovery] = useState<boolean>(true);

  const loadDlq = useCallback(async () => {
    try {
      const [dlqData, qData] = await Promise.all([fetchDlqJobs(), fetchJobs()]);
      setJobs(dlqData.jobs);
      setBackendName(qData.storage_backend);
      setSelectedIds((prev) =>
        prev.filter((id) => dlqData.jobs.some((j) => j.id === id)),
      );
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Failed to load DLQ.",
      });
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadDlq();
  }, [loadDlq]);

  const toggleSelected = (id: string) => {
    setSelectedIds((prev) =>
      prev.includes(id) ? prev.filter((x) => x !== id) : [...prev, id],
    );
  };

  const buildOverride = (jobId: string): OverrideConfig => {
    const out: OverrideConfig = {};
    const enc = encodingPatch[jobId];
    const tier = tierPatch[jobId];
    if (enc) out.encoding = enc;
    if (tier) out.force_tier = tier;
    return out;
  };

  const handleSingleReplay = async (job: JobRecord) => {
    setBusy(true);
    setNotice(null);
    try {
      const patch = buildOverride(job.id);
      if (job.error_code === "corrupt_encoding" && !patch.encoding) {
        patch.encoding = "latin-1";
      }
      await replayDlqJob(job.id, patch, simulateRecovery);
      await runWorkerDrain(5);
      setNotice({
        kind: "info",
        text: `Replayed ${job.filename} with patched overrides and triggered worker drain.`,
      });
      await loadDlq();
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Replay failed.",
      });
    } finally {
      setBusy(false);
    }
  };

  const handleBulkReplay = async () => {
    if (selectedIds.length === 0) return;
    setBusy(true);
    setNotice(null);
    try {
      const res = await replayDlqBulk(selectedIds, {}, simulateRecovery);
      await runWorkerDrain(res.replayed.length + 2);
      setNotice({
        kind: "info",
        text: `Bulk replayed ${res.replayed.length} job(s) (${res.skipped.length} skipped).`,
      });
      setSelectedIds([]);
      await loadDlq();
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Bulk replay failed.",
      });
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="min-h-screen bg-[var(--bg-canvas)]">
      <NavBar backendName={backendName} dlqCount={jobs.length} />

      <main className="mx-auto w-full min-w-0 max-w-[1440px] px-4 py-6 sm:px-6">
        <div className="flex flex-col gap-4 md:flex-row md:items-end md:justify-between">
          <div>
            <h1
              className="text-2xl font-semibold tracking-tight text-[var(--ink-primary)] sm:text-[1.75rem]"
              style={{ fontFamily: "var(--font-display)" }}
            >
              Dead-Letter Queue Inspector
            </h1>
            <p className="mt-1 max-w-[68ch] text-sm text-[var(--ink-secondary)]">
              Inspect permanent failures and retry-exhausted jobs, apply safe encoding or parsing tier overrides, and replay back into the queue without duplicating committed chunks.
            </p>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <label className="inline-flex cursor-pointer items-center gap-2 rounded-md border border-[var(--border-structural)] bg-white px-3 py-2 text-xs font-medium text-[var(--ink-primary)] whitespace-nowrap">
              <input
                type="checkbox"
                checked={simulateRecovery}
                onChange={(e) => setSimulateRecovery(e.target.checked)}
                className="accent-[var(--accent-indigo)]"
              />
              <span>Clear fault on replay</span>
            </label>
            <button
              type="button"
              disabled={busy || selectedIds.length === 0}
              onClick={() => void handleBulkReplay()}
              className="ops-btn ops-btn-primary"
            >
              <RotateCcw className="h-3.5 w-3.5" />
              <span>Replay Selected ({selectedIds.length})</span>
            </button>
            <button
              type="button"
              disabled={busy}
              onClick={() => void loadDlq()}
              className="ops-btn ops-btn-secondary"
            >
              <RefreshCw className="h-3.5 w-3.5" />
              <span>Refresh</span>
            </button>
          </div>
        </div>

        {notice ? (
          <div
            role="status"
            aria-live="polite"
            className={`mt-4 flex items-center justify-between gap-3 rounded-md border px-3.5 py-2.5 text-sm ${
              notice.kind === "error"
                ? "border-[#fecaca] bg-[#fef2f2] text-[#991b1b]"
                : "border-[#a7f3d0] bg-[#ecfdf5] text-[#065f46]"
            }`}
          >
            <span>{notice.text}</span>
            <button
              type="button"
              onClick={() => setNotice(null)}
              className="shrink-0 whitespace-nowrap text-xs font-medium underline"
            >
              Dismiss
            </button>
          </div>
        ) : null}

        <div className="mt-5 space-y-3">
          {loading ? (
            <div className="ops-card rounded-md p-8 text-center text-sm text-[var(--ink-secondary)]">
              Loading dead-letter jobs...
            </div>
          ) : jobs.length === 0 ? (
            <div className="ops-card rounded-md p-10 text-center">
              <p className="text-sm font-medium text-[var(--ink-primary)]">
                Zero jobs in dead-letter queue
              </p>
              <p className="mt-1 text-xs text-[var(--ink-secondary)]">
                Load the sample batch and drain the queue on the Queue page to inspect a real UTF-8 encoding failure and a 429 rate-limit failure.
              </p>
            </div>
          ) : (
            jobs.map((job) => {
              const checked = selectedIds.includes(job.id);
              const encValue =
                encodingPatch[job.id] ??
                (job.error_code === "corrupt_encoding" ? "latin-1" : "");
              const tierValue = tierPatch[job.id] ?? "";
              return (
                <article
                  key={job.id}
                  className="ops-card rounded-md p-4 sm:p-5"
                >
                  <div className="flex flex-col gap-4 lg:flex-row lg:items-start lg:justify-between">
                    <div className="flex min-w-0 items-start gap-3">
                      <button
                        type="button"
                        onClick={() => toggleSelected(job.id)}
                        aria-label={`Select ${job.filename}`}
                        className="mt-0.5 shrink-0 cursor-pointer text-[var(--ink-secondary)] hover:text-[var(--accent-indigo)]"
                      >
                        {checked ? (
                          <CheckSquare className="h-4 w-4 text-[var(--accent-indigo)]" />
                        ) : (
                          <Square className="h-4 w-4" />
                        )}
                      </button>

                      <div className="min-w-0">
                        <div className="flex flex-wrap items-center gap-2">
                          <h2 className="text-base font-semibold text-[var(--ink-primary)]">
                            {job.filename}
                          </h2>
                          <StatusPill status={job.status} />
                          <span className="ops-pill border-[#fecaca] bg-[#fef2f2] text-[#b91c1c]">
                            <AlertTriangle className="h-3 w-3 shrink-0" />
                            <span>{formatErrorCode(job.error_code)}</span>
                          </span>
                        </div>
                        <p className="mt-1 font-mono text-xs text-[var(--ink-secondary)] tabular-nums">
                          {job.id} | {job.doc_id} | Attempts {job.attempt_count}/{job.max_attempts} | Updated {formatTime(job.updated_at)}
                        </p>
                        {job.error_message ? (
                          <p className="mt-2 text-sm text-[var(--ink-primary)]">
                            {job.error_message}
                          </p>
                        ) : null}
                        {job.remediation_hint ? (
                          <p className="mt-1 text-xs text-[var(--ink-secondary)]">
                            Remediation: {job.remediation_hint}
                          </p>
                        ) : null}
                      </div>
                    </div>

                    <div className="flex flex-wrap items-end gap-2.5 lg:shrink-0">
                      <label className="block text-[11px] font-medium text-[var(--ink-secondary)]">
                        Encoding override
                        <span className="relative mt-1 block">
                          <select
                            value={encValue}
                            onChange={(e) =>
                              setEncodingPatch((prev) => ({
                                ...prev,
                                [job.id]: e.target.value as EncodingOverride | "",
                              }))
                            }
                            className="h-[34px] w-full min-w-[138px] appearance-none rounded border border-[var(--border-structural)] bg-white pl-2.5 pr-7 text-xs leading-none text-[var(--ink-primary)] whitespace-nowrap"
                          >
                            <option value="">Default (UTF-8)</option>
                            <option value="latin-1">Latin-1</option>
                            <option value="utf-8-replace">UTF-8 Replace</option>
                          </select>
                          <ChevronDown className="pointer-events-none absolute right-2 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-[var(--ink-secondary)]" />
                        </span>
                      </label>
                      <label className="block text-[11px] font-medium text-[var(--ink-secondary)]">
                        Force parse tier
                        <span className="relative mt-1 block">
                          <select
                            value={tierValue}
                            onChange={(e) =>
                              setTierPatch((prev) => ({
                                ...prev,
                                [job.id]: e.target.value as ParseTier | "",
                              }))
                            }
                            className="h-[34px] w-full min-w-[126px] appearance-none rounded border border-[var(--border-structural)] bg-white pl-2.5 pr-7 text-xs leading-none text-[var(--ink-primary)] whitespace-nowrap"
                          >
                            <option value="">Auto router</option>
                            <option value="fast_text">Fast Text</option>
                            <option value="table_struct">Table Struct</option>
                            <option value="ocr_vlm_route">OCR / VLM</option>
                          </select>
                          <ChevronDown className="pointer-events-none absolute right-2 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-[var(--ink-secondary)]" />
                        </span>
                      </label>
                      <button
                        type="button"
                        disabled={busy}
                        onClick={() => void handleSingleReplay(job)}
                        className="ops-btn ops-btn-primary"
                      >
                        <RotateCcw className="h-3.5 w-3.5" />
                        <span>Patch & Replay</span>
                        <span className="sr-only"> {job.filename}</span>
                      </button>
                    </div>
                  </div>
                </article>
              );
            })
          )}
        </div>
      </main>
    </div>
  );
}
