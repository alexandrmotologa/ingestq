"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { AlertTriangle, Database, FileText, Layers, ListOrdered } from "lucide-react";
import { formatBackendLabel } from "@/lib/format";

interface NavBarProps {
  backendName?: string;
  dlqCount?: number;
}

const NAV_ITEMS = [
  { href: "/", label: "Queue", icon: ListOrdered },
  { href: "/dlq", label: "DLQ", icon: AlertTriangle },
  { href: "/documents", label: "Documents", icon: FileText },
];

export function NavBar({ backendName, dlqCount = 0 }: NavBarProps) {
  const pathname = usePathname();

  return (
    <header className="sticky top-0 z-30 border-b border-[var(--border-structural)] bg-white/95 backdrop-blur-sm">
      <div className="mx-auto flex max-w-[1440px] flex-wrap items-center justify-between gap-2 px-4 py-2.5 sm:flex-nowrap sm:px-6">
        <div className="flex min-w-0 items-center gap-4 sm:gap-6">
          <Link
            href="/"
            className="flex shrink-0 items-center gap-2 whitespace-nowrap text-[var(--ink-primary)] no-underline"
          >
            <span className="flex h-7 w-7 items-center justify-center rounded border border-[var(--border-structural)] bg-[var(--bg-subtle)] text-[var(--accent-indigo)]">
              <Layers className="h-4 w-4" strokeWidth={1.9} />
            </span>
            <span
              className="text-base font-semibold tracking-tight"
              style={{ fontFamily: "var(--font-display)" }}
            >
              ingestq
            </span>
          </Link>

          <nav aria-label="Primary navigation" className="flex items-center gap-1">
            {NAV_ITEMS.map(({ href, label, icon: Icon }) => {
              const active = pathname === href;
              return (
                <Link
                  key={href}
                  href={href}
                  className={`inline-flex shrink-0 items-center gap-1.5 whitespace-nowrap rounded-md px-2.5 py-1.5 text-sm font-medium transition-colors ${
                    active
                      ? "bg-[var(--accent-indigo-soft)] text-[var(--accent-indigo)]"
                      : "text-[var(--ink-secondary)] hover:bg-[var(--bg-subtle)] hover:text-[var(--ink-primary)]"
                  }`}
                >
                  <Icon className="h-3.5 w-3.5 shrink-0" strokeWidth={1.8} />
                  <span>{label}</span>
                  {href === "/dlq" && dlqCount > 0 ? (
                    <span className="ml-0.5 rounded bg-[var(--status-crimson-soft)] px-1.5 py-0.5 font-mono text-[11px] font-semibold leading-none text-[var(--status-crimson)] tabular-nums">
                      {dlqCount}
                    </span>
                  ) : null}
                </Link>
              );
            })}
          </nav>
        </div>

        <div className="hidden items-center gap-2 sm:flex">
          <span className="ops-pill border-[var(--border-structural)] bg-[var(--bg-canvas)] text-[var(--ink-secondary)]">
            <Database className="h-3 w-3 shrink-0" strokeWidth={1.8} />
            <span>{formatBackendLabel(backendName)}</span>
          </span>
        </div>
      </div>
    </header>
  );
}
