import { Link } from "react-router-dom";

import type { DiagnosisRevision } from "@/api/types";
import { Badge } from "@/components/ui/badge";
import { useActionReadinessMessages } from "@/i18n/actionReadinessMessages";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";

import { diagnosisAttribution } from "./incidentPresentation";

export function DiagnosisRevisionList({
  revisions,
}: {
  revisions: DiagnosisRevision[];
}) {
  const m = useActionReadinessMessages();
  const english = useOperatorPreferences().locale === "en-US";
  if (revisions.length === 0) {
    return <div className="state-message">尚无诊断 revision。</div>;
  }

  return (
    <div className="diagnosis-list">
      {revisions.map((revision) => {
        const attribution = diagnosisAttribution(revision);
        // The legacy display expects a fraction. Never multiply a structured
        // confidence object or a percentage by 100 during a detail reread.
        const displayable = revision.hypotheses.filter((item) =>
          typeof item?.title === "string" && Number.isFinite(item.confidence) &&
          item.confidence >= 0 && item.confidence <= 1,
        );
        return (
          <article key={revision.id} id={`diagnosis-${revision.id}`} tabIndex={-1}>
            <header>
              <strong>Revision {revision.revision}</strong>
              <Badge
                variant={revision.partial ? "warning" : "success"}
              >
                {revision.partial ? "partial" : "complete"}
              </Badge>
            </header>
            <dl className="diagnosis-attribution-grid">
              <div>
                <dt>DiagnosticPack</dt>
                <dd>{attribution.pack}</dd>
              </div>
              <div>
                <dt>Pack version</dt>
                <dd>{attribution.version}</dd>
              </div>
              <div>
                <dt>诊断模式</dt>
                <dd>{attribution.mode}</dd>
              </div>
              <div>
                <dt>Provider</dt>
                <dd>{attribution.provider}</dd>
              </div>
              <div>
                <dt>Model invocation</dt>
                <dd>{attribution.model}</dd>
              </div>
            </dl>
            <div className="hypothesis-list">
              {displayable.length !== revision.hypotheses.length && (
                <p>{english ? "Some hypothesis scores are unavailable." : "部分假设评分暂不可用。"}</p>
              )}
              {displayable.map((hypothesis) => (
                <div key={hypothesis.title}>
                  <span>{hypothesis.title}</span>
                  <strong>
                    {Math.round(hypothesis.confidence * 100)}%
                  </strong>
                  <Badge
                    variant={
                      hypothesis.status === "supported"
                        ? "success"
                        : hypothesis.status === "contradicted"
                          ? "secondary"
                          : "outline"
                    }
                  >
                    {hypothesis.status}
                  </Badge>
                </div>
              ))}
            </div>
            <div className="diagnosis-evidence-summary">
              <div>
                <span>Evidence 引用</span>
                <p>
                  {revision.evidence_ids.length ? revision.evidence_ids.map((id, index) => (
                    <span key={id}>
                      {index > 0 && " · "}
                      <Link to={{ pathname: "/evidence", search: new URLSearchParams({ evidence_id: id }).toString() }}>
                        {id}
                      </Link>
                    </span>
                  )) : "没有可引用证据"}
                </p>
              </div>
              <div>
                <span>反证</span>
                <p>
                  {displayable
                    .filter(
                      (hypothesis) =>
                        hypothesis.status === "contradicted",
                    )
                    .map((hypothesis) => hypothesis.title)
                    .join(" · ") || (displayable.length !== revision.hypotheses.length ? "待核对" : "未记录反证")}
                </p>
              </div>
              <div>
                <span>缺失证据</span>
                <p>
                  {attribution.missingEvidence.join(" · ") || "无"}
                </p>
              </div>
            </div>
            <footer>
              <span>{revision.evidence_ids.length} Evidence 引用</span>
              <span>{revision.status === "confirmed" && revision.execution_eligible
                ? m.diagnosisConfirmed : m.diagnosisUnconfirmed}</span>
            </footer>
          </article>
        );
      })}
    </div>
  );
}
