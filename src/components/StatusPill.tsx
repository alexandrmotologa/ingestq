import { formatStatusLabel, formatTierLabel } from "@/lib/format";

const STATUS_STYLES: Record<string, string> = {
  queued: "border-[#c7d2fe] bg-[#eef2ff] text-[#3730a3]",
  processing: "border-[#fde68a] bg-[#fffbeb] text-[#9a3f06]",
  active: "border-[#a7f3d0] bg-[#ecfdf5] text-[#047857]",
  dead_letter: "border-[#fecaca] bg-[#fef2f2] text-[#b91c1c]",
  tombstoned: "border-[#d1d5db] bg-[#f3f4f6] text-[#374151]",
};

const TIER_STYLES: Record<string, string> = {
  fast_text: "border-[#d8dce3] bg-[#f8fafc] text-[#334155]",
  table_struct: "border-[#fde68a] bg-[#fffbeb] text-[#92400e]",
  ocr_vlm_route: "border-[#c7d2fe] bg-[#eef2ff] text-[#3730a3]",
};

export function StatusPill({ status }: { status: string }) {
  const cls = STATUS_STYLES[status] ?? "border-[#d1d5db] bg-[#f3f4f6] text-[#374151]";
  return <span className={`ops-pill ${cls}`}>{formatStatusLabel(status)}</span>;
}

export function TierPill({ tier }: { tier: string | null | undefined }) {
  if (!tier) {
    return (
      <span className="ops-pill border-[#d8dce3] bg-[#f4f5f7] text-[#525d6d]">
        Pending
      </span>
    );
  }
  const cls = TIER_STYLES[tier] ?? "border-[#d8dce3] bg-[#f4f5f7] text-[#374151]";
  return <span className={`ops-pill ${cls}`}>{formatTierLabel(tier)}</span>;
}
