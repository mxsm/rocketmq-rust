import { FileJson, RefreshCw, X } from "lucide-react";
import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from "react";
import { createPortal } from "react-dom";

import { DefinitionGrid } from "@/components/Phase1Primitives";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { useWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { resourcePath } from "@/context/workspaceScope";
import { useSreData } from "@/data/SreDataContext";
import { useAsyncResource } from "@/hooks/useAsyncResource";
import { useEvidenceMessages } from "@/i18n/evidenceMessages";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";
import {
  evidenceAvailability,
  evidenceFreshness,
  evidenceOutsideWindow,
  safeEvidenceJson,
  type EvidenceAccess,
  type EvidenceFreshnessPolicy,
  type EvidenceMetadata,
} from "./evidencePresentation";
import {
  evidenceErrorKind,
  SELECTED_RESOURCE,
  useEvidenceMetadata,
} from "./useEvidenceMetadata";
import { SendLatencySummary } from "./SendLatencySummary";
import { sendLatencyDisplay, type LatencyEvidence } from "./sendLatencyPresentation";
import { processDisplay } from "./processCounters";
import { ProcessCounterSummary } from "./ProcessCounterSummary";
import { NamesrvRouteSummary } from "./NamesrvRouteSummary";
import { namesrvRouteDisplay } from "./namesrvRoutePresentation";

interface EvidenceDrawerProps {
  evidenceId: string;
  onClose: () => void;
  access?: EvidenceAccess;
  freshnessPolicy?: EvidenceFreshnessPolicy;
  renderMetadata?: (metadata: EvidenceMetadata) => ReactNode;
}

/** A new scope or revision never reuses an earlier drawer's metadata or content. */
export function EvidenceDrawer(props: EvidenceDrawerProps) {
  const scope = useWorkspaceScope();
  const access = props.access ?? SELECTED_RESOURCE;
  return (
    <EvidenceDrawerSession
      {...props}
      access={access}
      key={`${scope.scopeKey}:${props.evidenceId}:${JSON.stringify(access)}`}
    />
  );
}

function EvidenceDrawerSession({
  evidenceId,
  onClose,
  access = SELECTED_RESOURCE,
  freshnessPolicy,
  renderMetadata,
}: EvidenceDrawerProps) {
  const m = useEvidenceMessages();
  const scope = useWorkspaceScope();
  const { api } = useSreData();
  const { formatDateTime } = useOperatorPreferences();
  const metadata = useEvidenceMetadata(evidenceId, access);
  const evidence = metadata.error ? undefined : metadata.data;
  const [requested, setRequested] = useState("");
  const contentKey = evidence
    ? `${scope.scopeKey}:${evidence.evidence_id}:${evidence.content_hash}`
    : "";
  const componentResource = evidence &&
    ["proxy/diagnostics", "remoting/diagnostics", "proxy-diagnostics", "remoting-diagnostics"].includes(evidence.resource) &&
    ((evidence.source === "runtime" && evidence.exposure === "runtime_diagnostics") ||
      (evidence.source === "prometheus" && evidence.exposure === "prometheus_api"));
  const canRead = !!evidence && (componentResource || evidenceAvailability(evidence) !== "missing");
  const displayTenant = evidence?.tenant_id;
  const displayCluster = evidence?.cluster_id;
  const displayResource = evidence?.resource;
  const displaySource = evidence?.source;
  const displayExposure = evidence?.exposure;
  const displayStart = evidence?.time_range.start;
  const displayEnd = evidence?.time_range.end;
  const displayObservedAt = evidence?.observed_at;
  const displayBinding = useMemo<LatencyEvidence | undefined>(
    () => displayTenant && displayCluster && displayResource && displayStart && displayEnd && displayObservedAt
      ? {
          tenant_id: displayTenant,
          cluster_id: displayCluster,
          resource: displayResource,
          source: displaySource ?? "",
          exposure: displayExposure ?? "unknown",
          time_range: { start: displayStart, end: displayEnd },
          observed_at: displayObservedAt,
        }
      : undefined,
    [displayTenant, displayCluster, displayResource, displaySource, displayExposure, displayStart, displayEnd, displayObservedAt],
  );
  const load = useCallback(
    async (signal: AbortSignal) => {
      if (!canRead || !contentKey || requested !== contentKey) return undefined;
      const content = await api.getEvidenceContent(evidenceId, signal);
      const namesrv = displayBinding ? namesrvRouteDisplay(content, displayBinding) : undefined;
      const process = displayBinding ? processDisplay(content, displayBinding) : undefined;
      return {
        process,
        // Route observations have a closed display contract. Their audit view
        // must not reflect unexpected endpoint, configuration or error fields.
        json: process ? undefined : namesrv
          ? namesrv.kind === "summary" ? safeEvidenceJson(namesrv) : undefined
          : safeEvidenceJson(content),
        namesrv,
        latency: displayBinding
          ? sendLatencyDisplay(content, displayBinding)
          : undefined,
      };
    },
    [api, canRead, contentKey, displayBinding, evidenceId, requested],
  );
  const content = useAsyncResource(load);
  const panel = useRef<HTMLElement | null>(null);
  const close = useRef(onClose);
  useLayoutEffect(() => {
    close.current = onClose;
  }, [onClose]);
  useEffect(() => {
    const previous =
      document.activeElement instanceof HTMLElement
        ? document.activeElement
        : undefined;
    const overflow = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    const focusable = () =>
      [
        ...(panel.current?.querySelectorAll<HTMLElement>(
          'button:not([disabled]), a[href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), summary, [tabindex]:not([tabindex="-1"])',
        ) ?? []),
      ].filter((element) => {
        if (element.closest("[hidden]")) return false;
        const details = element.closest("details:not([open])");
        return !details || element.tagName === "SUMMARY";
      });
    const focusFirst = () => (focusable()[0] ?? panel.current)?.focus();
    focusFirst();
    const keydown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        event.preventDefault();
        close.current();
      }
      if (event.key !== "Tab") return;
      const elements = focusable();
      const first = elements[0];
      const last = elements.at(-1);
      if (!first) {
        event.preventDefault();
        panel.current?.focus();
        return;
      }
      const current = document.activeElement;
      if (
        event.shiftKey &&
        (current === first || !panel.current?.contains(current))
      ) {
        event.preventDefault();
        last?.focus();
      } else if (
        !event.shiftKey &&
        (current === last || !panel.current?.contains(current))
      ) {
        event.preventDefault();
        first.focus();
      }
    };
    const focusin = (event: FocusEvent) => {
      if (
        event.target instanceof Node &&
        !panel.current?.contains(event.target)
      )
        focusFirst();
    };
    document.addEventListener("keydown", keydown, true);
    document.addEventListener("focusin", focusin);
    return () => {
      document.removeEventListener("keydown", keydown, true);
      document.removeEventListener("focusin", focusin);
      document.body.style.overflow = overflow;
      if (previous?.isConnected) previous.focus();
      else document.getElementById("workspace-content")?.focus();
    };
  }, []);
  const related =
    evidence &&
    access.kind === "revision_evidence" &&
    resourcePath(scope) !== undefined &&
    evidence.resource !== resourcePath(scope);
  const freshness = evidence
    ? evidenceFreshness(evidence, freshnessPolicy)
    : "unknown";

  return createPortal(
    <div
      className="evidence-drawer-overlay"
      onMouseDown={(event) => {
        if (event.target === event.currentTarget) onClose();
      }}
    >
      <section
        aria-labelledby="evidence-drawer-title"
        aria-modal="true"
        className="evidence-drawer"
        ref={panel}
        role="dialog"
        tabIndex={-1}
      >
        <header className="evidence-drawer-header">
          <div>
            <p className="eyebrow">EVIDENCE</p>
            <h2 id="evidence-drawer-title">{m.drawer}</h2>
          </div>
          <Button
            aria-label={m.close}
            onClick={onClose}
            size="icon"
            variant="ghost"
          >
            <X size={18} />
          </Button>
        </header>
        <div className="evidence-drawer-body">
          {metadata.loading && !evidence && <p role="status">{m.loading}</p>}
          {Boolean(metadata.error) && (
            <div className="evidence-drawer-state" role="alert">
              <strong>{m[evidenceErrorKind(metadata.error)]}</strong>
              <Button onClick={metadata.reload} size="sm" variant="outline">
                <RefreshCw size={14} />
                {m.retry}
              </Button>
            </div>
          )}
          {evidence && (
            <>
              {!metadata.loading && renderMetadata?.(evidence)}
              <div className="investigation-badges">
                <Badge
                  variant={
                    evidenceAvailability(evidence) === "available"
                      ? "outline"
                      : "warning"
                  }
                >
                  {m[evidenceAvailability(evidence)]}
                </Badge>
              </div>
              {related && (
                <p className="inline-alert" role="status">
                  {m.related}
                </p>
              )}
              {evidenceOutsideWindow(evidence, scope) && (
                <p className="inline-alert warning" role="status">
                  {content.data?.namesrv?.kind === "summary"
                    ? m.currentContextOutside
                    : content.data?.latency?.kind === "summary" ? m.collectionOutside : m.outside}
                </p>
              )}
              <DefinitionGrid
                items={[
                  { label: m.source, value: evidence.source },
                  { label: m.resource, value: evidence.resource },
                  {
                    label: m.observed,
                    value: formatDateTime(evidence.observed_at),
                  },
                  {
                    label: m.freshness,
                    value: `${evidence.freshness_seconds}s`,
                  },
                  {
                    label: m.window,
                    value: `${formatDateTime(evidence.time_range.start)} → ${formatDateTime(evidence.time_range.end)}`,
                  },
                  {
                    label: m.sensitivity,
                    value: `${evidence.sensitivity} / ${evidence.exposure}`,
                  },
                ]}
              />
              <p
                className={`evidence-validity-note ${freshness === "stale" ? "warning" : ""}`}
              >
                {freshness === "unknown"
                  ? m.unknownExpiry
                  : `${m[freshness]} · ${freshnessPolicy?.maxAgeSeconds}s · ${freshnessPolicy?.asOf}`}
              </p>
              {evidence.warnings?.length ? (
                <ul className="evidence-warning-list">
                  {evidence.warnings.map((warning, index) => (
                    <li key={index}>
                      {warning === "namesrv_current_context_only"
                        ? m.namesrvCurrentContextOnly
                        : warning}
                    </li>
                  ))}
                </ul>
              ) : null}
              <details className="investigation-audit-details">
                <summary>{m.audit}</summary>
                <DefinitionGrid
                  items={[
                    {
                      label: "Evidence ID",
                      value: evidence.evidence_id,
                      mono: true,
                    },
                    {
                      label: "Content hash",
                      value: evidence.content_hash,
                      mono: true,
                    },
                    {
                      label: "Correlation",
                      value: evidence.correlation_id,
                      mono: true,
                    },
                    { label: "Query ID", value: evidence.query_id, mono: true },
                    {
                      label: "Schema",
                      value: `${evidence.schema.family}.v${evidence.schema.major}.${evidence.schema.minor}`,
                      mono: true,
                    },
                    { label: "Storage", value: evidence.storage },
                    ...(access.kind === "revision_evidence"
                      ? [
                          {
                            label: "Revision",
                            value: access.revisionId,
                            mono: true,
                          },
                        ]
                      : []),
                    ...(freshnessPolicy
                      ? [{ label: m.expiry, value: freshnessPolicy.sourceRef }]
                      : []),
                  ]}
                />
              </details>
              <section
                aria-label={m.content}
                className="evidence-content-section"
              >
                <h3>
                  <FileJson aria-hidden="true" size={16} />
                  {m.content}
                </h3>
                <p>{m.redaction}</p>
                {!canRead ? (
                  <p>{m.noContent}</p>
                ) : (
                  <Button
                    disabled={requested === contentKey && content.loading}
                    onClick={() => {
                      if (requested === contentKey) content.reload();
                      else setRequested(contentKey);
                    }}
                    size="sm"
                    variant="outline"
                  >
                    {requested === contentKey && content.loading
                      ? m.reading
                      : m.read}
                  </Button>
                )}
                {requested === contentKey && Boolean(content.error) && (
                  <p role="alert">{m[evidenceErrorKind(content.error)]}</p>
                )}
                {requested === contentKey && !content.error && content.data && (
                  <>
                    {content.data.process && <ProcessCounterSummary display={content.data.process} evidenceId={evidenceId}/>}
                    {content.data.latency && (
                      <SendLatencySummary display={content.data.latency} />
                    )}
                    {content.data.namesrv && (
                      <NamesrvRouteSummary display={content.data.namesrv} />
                    )}
                    {content.data.latency?.kind === "summary" || content.data.namesrv?.kind === "summary" ? (
                      <details className="investigation-audit-details">
                        <summary>{m.contentAudit}</summary>
                        <pre>{content.data.json}</pre>
                      </details>
                    ) : !content.data.process && !content.data.namesrv && !(
                      content.data.latency?.kind === "invalid" &&
                      content.data.latency.reason === "scope"
                    ) && <pre>{content.data.json}</pre>}
                  </>
                )}
              </section>
            </>
          )}
        </div>
      </section>
    </div>,
    document.body,
  );
}
