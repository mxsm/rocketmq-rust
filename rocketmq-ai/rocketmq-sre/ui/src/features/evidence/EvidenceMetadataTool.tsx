import type { EvidenceRecord } from "@/api/types";
import { useWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { usePageSnapshot } from "@/webmcp/usePageTool";
import { evidenceAvailability, evidenceOutsideWindow, type EvidenceMetadata } from "./evidencePresentation";

export function EvidenceMetadataTool({ bindingKey, items, observedAt, partial, hasMore }: {
  bindingKey: string;
  items: readonly (EvidenceRecord | EvidenceMetadata)[];
  observedAt: string;
  partial: boolean;
  hasMore: boolean;
}) {
  const scope = useWorkspaceScope();
  usePageSnapshot("list_evidence_metadata",
    "Read up to 25 visible evidence references, acquisition categories, observation times and quality flags.",
    bindingKey,
    {
      observed_at: observedAt || null,
      partial,
      has_more: hasMore || items.length > 25,
      evidence: items.slice(0, 25).map((item) => ({
        id: item.evidence_id,
        source_category: item.exposure ?? "unknown",
        observed_at: item.observed_at,
        availability: evidenceAvailability(item),
        outside_window: evidenceOutsideWindow(item, scope),
      })),
    },
  );
  return null;
}
