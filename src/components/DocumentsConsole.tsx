"use client";

import { useCallback, useEffect, useState } from "react";
import { Download, RefreshCw, Search, Trash2, X } from "lucide-react";
import {
  deleteDocumentAtomic,
  downloadExport,
  fetchDocumentChunks,
  fetchDocuments,
  fetchJobs,
  fetchTombstones,
  searchCorpus,
} from "@/lib/api";
import { formatTime, formatUsd } from "@/lib/format";
import type { ChunkRecord, DocumentRecord, SearchHit, TombstoneRecord } from "@/lib/types";
import { NavBar } from "./NavBar";
import { StatusPill, TierPill } from "./StatusPill";

export function DocumentsConsole() {
  const [docs, setDocs] = useState<DocumentRecord[]>([]);
  const [tombstones, setTombstones] = useState<TombstoneRecord[]>([]);
  const [backendName, setBackendName] = useState<string>("");
  const [dlqCount, setDlqCount] = useState<number>(0);
  const [loading, setLoading] = useState<boolean>(true);
  const [busy, setBusy] = useState<boolean>(false);
  const [notice, setNotice] = useState<{ kind: "info" | "error"; text: string } | null>(null);

  const [query, setQuery] = useState<string>("credential rotation 90 days");
  const [includeTombstoned, setIncludeTombstoned] = useState<boolean>(false);
  const [hits, setHits] = useState<SearchHit[] | null>(null);
  const [searchEngine, setSearchEngine] = useState<string>("");

  const [inspectDoc, setInspectDoc] = useState<DocumentRecord | null>(null);
  const [chunks, setChunks] = useState<ChunkRecord[]>([]);
  const [confirmDelete, setConfirmDelete] = useState<DocumentRecord | null>(null);
  const [deleteReason, setDeleteReason] = useState<string>("policy_revoked");

  const loadAll = useCallback(async () => {
    try {
      const [docRes, tombRes, jobsRes] = await Promise.all([
        fetchDocuments(),
        fetchTombstones(),
        fetchJobs(),
      ]);
      setDocs(docRes.documents);
      setTombstones(tombRes.tombstones);
      setBackendName(jobsRes.storage_backend);
      setDlqCount(jobsRes.telemetry.dead_letter);
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Failed to load documents.",
      });
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadAll();
  }, [loadAll]);

  useEffect(() => {
    if (!confirmDelete && !inspectDoc) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        setConfirmDelete(null);
        setInspectDoc(null);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [confirmDelete, inspectDoc]);

  const handleInspect = async (doc: DocumentRecord) => {
    setInspectDoc(doc);
    setBusy(true);
    try {
      const res = await fetchDocumentChunks(doc.doc_id);
      setChunks(res.chunks);
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Failed to load chunks.",
      });
    } finally {
      setBusy(false);
    }
  };

  const handleSearch = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!query.trim()) return;
    setBusy(true);
    setNotice(null);
    try {
      const res = await searchCorpus(query.trim(), includeTombstoned, 10);
      setHits(res.results);
      setSearchEngine(res.search_engine);
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Search failed.",
      });
    } finally {
      setBusy(false);
    }
  };

  const handleDeleteConfirm = async () => {
    if (!confirmDelete) return;
    setBusy(true);
    setNotice(null);
    try {
      const res = await deleteDocumentAtomic(
        confirmDelete.doc_id,
        deleteReason.trim() || "user_requested",
      );
      setNotice({
        kind: "info",
        text: `Atomically tombstoned ${res.filename} and revoked ${res.chunks_revoked} chunk(s).${hits !== null ? " Verification search refreshed." : ""}`,
      });
      setConfirmDelete(null);
      if (inspectDoc?.doc_id === res.doc_id) setInspectDoc(null);
      await loadAll();
      if (hits !== null && query.trim()) {
        const refreshed = await searchCorpus(query.trim(), includeTombstoned, 10);
        setHits(refreshed.results);
        setSearchEngine(refreshed.search_engine);
      }
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Tombstone deletion failed.",
      });
    } finally {
      setBusy(false);
    }
  };

  const handleExport = async (format: "csv" | "json") => {
    try {
      await downloadExport(format);
    } catch (err) {
      setNotice({
        kind: "error",
        text: err instanceof Error ? err.message : "Export failed.",
      });
    }
  };

  return (
    <div className="min-h-screen w-full max-w-full overflow-x-clip bg-[var(--bg-canvas)]">
      <NavBar backendName={backendName} dlqCount={dlqCount} />

      <main className="mx-auto w-full min-w-0 max-w-[1440px] px-4 py-6 sm:px-6">
        <div className="flex flex-col gap-4 md:flex-row md:items-end md:justify-between">
          <div>
            <h1
              className="text-2xl font-semibold tracking-tight text-[var(--ink-primary)] sm:text-[1.75rem]"
              style={{ fontFamily: "var(--font-display)" }}
            >
              Indexed Corpus & Tombstone Audit
            </h1>
            <p className="mt-1 max-w-[68ch] text-sm text-[var(--ink-secondary)]">
              Inspect SHA-256 reused chunks, verify deleted documents disappear immediately from hybrid vector search, and export the audit ledger.
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <button
              type="button"
              onClick={() => void handleExport("csv")}
              className="ops-btn ops-btn-secondary"
            >
              <Download className="h-3.5 w-3.5" />
              <span>Export CSV</span>
            </button>
            <button
              type="button"
              onClick={() => void handleExport("json")}
              className="ops-btn ops-btn-secondary"
            >
              <Download className="h-3.5 w-3.5" />
              <span>Export JSON</span>
            </button>
            <button
              type="button"
              disabled={busy}
              onClick={() => void loadAll()}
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

        <section className="ops-card mt-5 rounded-md p-4 sm:p-5">
          <h2
            className="text-sm font-semibold text-[var(--ink-primary)]"
            style={{ fontFamily: "var(--font-display)" }}
          >
            Tombstone verification search
          </h2>
          <form onSubmit={(e) => void handleSearch(e)} className="mt-3 flex flex-col gap-3 sm:flex-row sm:items-center">
            <input
              type="text"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              aria-label="Verification search query"
              placeholder="Search indexed chunks..."
              className="min-w-0 flex-1 rounded-md border border-[var(--border-structural)] bg-white px-3 py-2 text-sm text-[var(--ink-primary)]"
            />
            <label className="inline-flex shrink-0 cursor-pointer items-center gap-2 whitespace-nowrap text-xs font-medium text-[var(--ink-secondary)]">
              <input
                type="checkbox"
                checked={includeTombstoned}
                onChange={(e) => setIncludeTombstoned(e.target.checked)}
                className="accent-[var(--accent-indigo)]"
              />
              <span>Include tombstoned (audit)</span>
            </label>
            <button type="submit" disabled={busy} className="ops-btn ops-btn-primary">
              <Search className="h-3.5 w-3.5" />
              <span>Run Search</span>
            </button>
          </form>

          {hits !== null ? (
            <div className="mt-4">
              <p className="font-mono text-xs text-[var(--ink-secondary)]">
                {hits.length} result(s) | Engine: {searchEngine || "hybrid"}
              </p>
              {hits.length === 0 ? (
                <p className="mt-2 text-sm text-[var(--ink-secondary)]">
                  No matching active chunks found.
                </p>
              ) : (
                <div className="mt-2.5 space-y-2">
                  {hits.map((hit) => (
                    <div
                      key={hit.id}
                      className={`rounded-md border p-3 text-sm ${
                        hit.is_active
                          ? "border-[var(--border-structural)] bg-white"
                          : "border-[#d1d5db] bg-[#f3f4f6]"
                      }`}
                    >
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="flex flex-wrap items-center gap-2">
                          <span className="font-medium text-[var(--ink-primary)]">
                            {hit.filename}
                          </span>
                          <span className="font-mono text-xs text-[var(--ink-secondary)]">
                            {hit.section_path}
                          </span>
                          {!hit.is_active ? (
                            <StatusPill status="tombstoned" />
                          ) : null}
                          {hit.dedup_reused ? (
                            <span className="ops-pill border-[#a7f3d0] bg-[#ecfdf5] text-[#047857]">
                              SHA-256 Reused
                            </span>
                          ) : null}
                        </div>
                        <span className="font-mono text-xs text-[var(--ink-secondary)] tabular-nums">
                          Score {hit.combined_score.toFixed(3)} | Vec {hit.vector_score.toFixed(3)}
                        </span>
                      </div>
                      <p className="mt-1.5 text-xs leading-relaxed text-[var(--ink-secondary)]">
                        {hit.content}
                      </p>
                    </div>
                  ))}
                </div>
              )}
            </div>
          ) : null}
        </section>

        <section className="ops-card mt-5 w-full min-w-0 overflow-hidden rounded-md">
          <div className="border-b border-[var(--border-structural)] px-4 py-3">
            <h2
              className="text-sm font-semibold text-[var(--ink-primary)]"
              style={{ fontFamily: "var(--font-display)" }}
            >
              Documents & deduplication ledger
            </h2>
          </div>
          <div className="w-full max-w-full overflow-x-auto">
            <table className="min-w-full border-collapse text-left text-sm">
              <thead className="bg-[var(--bg-canvas)] text-[11px] font-semibold uppercase tracking-wider text-[var(--ink-secondary)]">
                <tr>
                  <th className="px-4 py-2.5 whitespace-nowrap">Document</th>
                  <th className="px-4 py-2.5 whitespace-nowrap">Status</th>
                  <th className="px-4 py-2.5 whitespace-nowrap">Parse Tier</th>
                  <th className="px-4 py-2.5 whitespace-nowrap text-right">Chunks</th>
                  <th className="px-4 py-2.5 whitespace-nowrap text-right">Dedup Skipped</th>
                  <th className="px-4 py-2.5 whitespace-nowrap text-right">Tokens Saved</th>
                  <th className="px-4 py-2.5 whitespace-nowrap text-right">Parse Cost</th>
                  <th className="px-4 py-2.5 whitespace-nowrap text-right">Actions</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[var(--border-structural)]">
                {loading ? (
                  <tr>
                    <td colSpan={8} className="px-4 py-8 text-center text-sm text-[var(--ink-secondary)]">
                      Loading documents...
                    </td>
                  </tr>
                ) : docs.length === 0 ? (
                  <tr>
                    <td colSpan={8} className="px-4 py-8 text-center text-sm text-[var(--ink-secondary)]">
                      No documents ingested yet.
                    </td>
                  </tr>
                ) : (
                  docs.map((doc) => (
                    <tr key={doc.doc_id} className="hover:bg-[#f9fafb]">
                      <td className="px-4 py-3">
                        <div className="font-medium text-[var(--ink-primary)]">
                          {doc.filename}
                        </div>
                        <div className="mt-0.5 font-mono text-[11px] text-[var(--ink-secondary)] tabular-nums">
                          {doc.doc_id} | v{doc.version} | {doc.file_hash.slice(0, 8)}
                        </div>
                      </td>
                      <td className="px-4 py-3">
                        <StatusPill status={doc.status} />
                      </td>
                      <td className="px-4 py-3">
                        <TierPill tier={doc.parse_tier} />
                      </td>
                      <td className="px-4 py-3 text-right font-mono text-xs text-[var(--ink-primary)] tabular-nums">
                        {doc.total_chunks}
                      </td>
                      <td className="px-4 py-3 text-right font-mono text-xs text-[var(--status-emerald)] tabular-nums">
                        {doc.dedup_skipped_chunks}
                      </td>
                      <td className="px-4 py-3 text-right font-mono text-xs text-[var(--ink-primary)] tabular-nums">
                        {doc.tokens_saved}
                      </td>
                      <td className="px-4 py-3 text-right font-mono text-xs text-[var(--ink-secondary)] tabular-nums">
                        {formatUsd(Number(doc.parse_cost_usd || 0))}
                      </td>
                      <td className="px-4 py-3 text-right">
                        <div className="inline-flex items-center gap-1.5">
                          <button
                            type="button"
                            onClick={() => void handleInspect(doc)}
                            className="ops-btn ops-btn-secondary !px-2.5 !py-1.5 text-xs"
                          >
                            <span>Chunks</span>
                            <span className="sr-only"> for {doc.filename}</span>
                          </button>
                          {doc.status !== "tombstoned" ? (
                            <button
                              type="button"
                              onClick={() => setConfirmDelete(doc)}
                              className="ops-btn ops-btn-danger !px-2.5 !py-1.5 text-xs"
                            >
                              <Trash2 className="h-3.5 w-3.5" />
                              <span>Delete</span>
                              <span className="sr-only"> {doc.filename}</span>
                            </button>
                          ) : null}
                        </div>
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </section>

        <section className="ops-card mt-5 w-full min-w-0 overflow-hidden rounded-md">
          <div className="border-b border-[var(--border-structural)] px-4 py-3">
            <h2
              className="text-sm font-semibold text-[var(--ink-primary)]"
              style={{ fontFamily: "var(--font-display)" }}
            >
              Immutable tombstone revocation log
            </h2>
          </div>
          <div className="w-full max-w-full overflow-x-auto">
            <table className="min-w-full border-collapse text-left text-sm">
              <thead className="bg-[var(--bg-canvas)] text-[11px] font-semibold uppercase tracking-wider text-[var(--ink-secondary)]">
                <tr>
                  <th className="px-4 py-2.5 whitespace-nowrap">Document</th>
                  <th className="px-4 py-2.5 whitespace-nowrap">Reason</th>
                  <th className="px-4 py-2.5 whitespace-nowrap text-right">Chunks Revoked</th>
                  <th className="px-4 py-2.5 whitespace-nowrap">Previous Hash</th>
                  <th className="px-4 py-2.5 whitespace-nowrap">Timestamp</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[var(--border-structural)]">
                {tombstones.length === 0 ? (
                  <tr>
                    <td colSpan={5} className="px-4 py-6 text-center text-xs text-[var(--ink-secondary)]">
                      No tombstones recorded yet. Delete an active document above to generate an immutable revocation entry.
                    </td>
                  </tr>
                ) : (
                  tombstones.map((t) => (
                    <tr key={t.id}>
                      <td className="px-4 py-2.5 text-xs font-medium text-[var(--ink-primary)]">
                        {t.filename}
                      </td>
                      <td className="px-4 py-2.5 text-xs text-[var(--ink-secondary)]">
                        {t.reason}
                      </td>
                      <td className="px-4 py-2.5 text-right font-mono text-xs text-[var(--ink-primary)] tabular-nums">
                        {t.chunks_revoked}
                      </td>
                      <td className="px-4 py-2.5 font-mono text-xs text-[var(--ink-secondary)] tabular-nums">
                        {t.previous_file_hash ? t.previous_file_hash.slice(0, 12) : "n/a"}
                      </td>
                      <td className="px-4 py-2.5 font-mono text-xs text-[var(--ink-secondary)] tabular-nums">
                        {formatTime(t.created_at)}
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </section>
      </main>

      {inspectDoc ? (
        <div
          className="fixed inset-0 z-50 flex justify-end bg-[#111827]/35"
          role="dialog"
          aria-modal="true"
          aria-label={`Chunks for ${inspectDoc.filename}`}
          onClick={(e) => {
            if (e.target === e.currentTarget) setInspectDoc(null);
          }}
        >
          <aside className="flex h-full w-full max-w-[600px] flex-col border-l border-[var(--border-structural)] bg-white shadow-2xl">
            <div className="flex items-start justify-between gap-3 border-b border-[var(--border-structural)] px-5 py-4">
              <div>
                <h2
                  className="text-lg font-semibold text-[var(--ink-primary)]"
                  style={{ fontFamily: "var(--font-display)" }}
                >
                  {inspectDoc.filename}
                </h2>
                <p className="mt-1 font-mono text-xs text-[var(--ink-secondary)]">
                  {chunks.length} stored chunk(s)
                </p>
              </div>
              <button
                type="button"
                aria-label="Close chunks panel"
                onClick={() => setInspectDoc(null)}
                className="ops-btn ops-btn-secondary !p-2"
              >
                <X className="h-4 w-4" />
              </button>
            </div>
            <div className="flex-1 space-y-3 overflow-y-auto px-5 py-4">
              {chunks.map((chunk) => (
                <div
                  key={chunk.id}
                  className={`rounded-md border p-3 ${
                    chunk.is_active
                      ? "border-[var(--border-structural)] bg-white"
                      : "border-[#d1d5db] bg-[#f3f4f6]"
                  }`}
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <span className="text-xs font-semibold text-[var(--ink-primary)]">
                      #{chunk.chunk_index} | {chunk.section_path}
                    </span>
                    <div className="flex items-center gap-1.5">
                      {chunk.dedup_reused ? (
                        <span className="ops-pill border-[#a7f3d0] bg-[#ecfdf5] text-[#047857]">
                          Reused
                        </span>
                      ) : null}
                      <StatusPill status={chunk.is_active ? "active" : "tombstoned"} />
                    </div>
                  </div>
                  <p className="mt-1 font-mono text-[11px] text-[var(--ink-secondary)] tabular-nums">
                    SHA-256 {chunk.chunk_hash.slice(0, 16)} | {chunk.token_count} tokens
                  </p>
                  <pre className="mt-2 whitespace-pre-wrap break-words font-mono text-xs leading-relaxed text-[var(--ink-primary)]">
                    {chunk.content}
                  </pre>
                </div>
              ))}
            </div>
          </aside>
        </div>
      ) : null}

      {confirmDelete ? (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-[#111827]/40 p-4"
          role="dialog"
          aria-modal="true"
          aria-label="Confirm atomic tombstone deletion"
          onClick={(e) => {
            if (e.target === e.currentTarget) setConfirmDelete(null);
          }}
        >
          <div className="ops-card w-full max-w-md rounded-md p-5">
            <h2
              className="text-base font-semibold text-[var(--ink-primary)]"
              style={{ fontFamily: "var(--font-display)" }}
            >
              Delete and tombstone document?
            </h2>
            <p className="mt-2 text-sm text-[var(--ink-secondary)]">
              This atomically marks <span className="font-medium text-[var(--ink-primary)]">{confirmDelete.filename}</span> and all {confirmDelete.total_chunks} active chunks as tombstoned, cancels open jobs, and logs an immutable audit entry.
            </p>
            <label className="mt-3 block text-xs font-medium text-[var(--ink-secondary)]">
              Revocation reason
              <input
                type="text"
                value={deleteReason}
                onChange={(e) => setDeleteReason(e.target.value)}
                className="mt-1 block w-full rounded border border-[var(--border-structural)] bg-white px-3 py-2 text-sm text-[var(--ink-primary)]"
              />
            </label>
            <div className="mt-4 flex justify-end gap-2">
              <button
                type="button"
                onClick={() => setConfirmDelete(null)}
                className="ops-btn ops-btn-secondary"
              >
                Cancel
              </button>
              <button
                type="button"
                disabled={busy}
                onClick={() => void handleDeleteConfirm()}
                className="ops-btn ops-btn-danger"
              >
                <Trash2 className="h-3.5 w-3.5" />
                <span>Tombstone Document</span>
              </button>
            </div>
          </div>
        </div>
      ) : null}
    </div>
  );
}
