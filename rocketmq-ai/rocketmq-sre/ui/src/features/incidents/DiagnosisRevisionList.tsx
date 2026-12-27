import { Link } from "react-router-dom";

import { diagnosisFacts } from "@/api/diagnosisRevision";
import type { DiagnosisRevision } from "@/api/types";
import { Badge } from "@/components/ui/badge";
import { useActionReadinessMessages } from "@/i18n/actionReadinessMessages";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";

import { diagnosisAttribution } from "./incidentPresentation";

export function DiagnosisRevisionList({
  revisions, confirmation,
}: {
  confirmation: boolean | null;
  revisions: DiagnosisRevision[];
}) {
  const m = useActionReadinessMessages();
  const english = useOperatorPreferences().locale === "en-US";
  if (revisions.length === 0) {
    return <div className="state-message">{english ? "No saved diagnosis." : "尚无诊断修订。"}</div>;
  }

  return (
    <div className="diagnosis-list">
      {revisions.map((revision) => {
        const attribution = diagnosisAttribution(revision);
        const facts = diagnosisFacts(revision);
        const confirmed = revision === revisions.at(-1) ? confirmation : null;
        const links = (ids: string[]) => ids.map((id, index) => (
          <span key={id}>
            {index > 0 && " · "}
            <Link to={{ pathname: "/evidence", search: new URLSearchParams({ evidence_id: id }).toString() }}>
              {id}
            </Link>
          </span>
        ));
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
                <dt>{english ? "Diagnosis mode" : "诊断模式"}</dt>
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
              {facts.hypotheses.map((h, index) => (
                <div key={index}>
                  <span>{h.title}</span>
                  <strong>{h.score === null ? (english ? "Unknown" : "未知") : h.score + "%"}</strong>
                  <Badge variant={h.status === "supported" ? "success" : "outline"}>{h.status}</Badge>
                </div>
              ))}
            </div>
            <div className="diagnosis-evidence-summary">
              <div><span>{english ? "Supporting" : "支持证据"}</span>
                <p>{facts.support.length ? links(facts.support) : english ? "No visible references" : "无可见引用"}</p></div>
              <div><span>{english ? "Counterevidence" : "反证"}</span>
                <p>{facts.counter.length ? links(facts.counter) : english ? "No visible references" : "无可见引用"}</p></div>
              {facts.other.length > 0 && <div><span>{english ? "Other references" : "其他引用"}</span>
                <p>{links(facts.other)}</p></div>}
              <div><span>{english ? "Missing evidence" : "缺失证据"}</span>
                <p>{attribution.missingEvidence.join(" · ") || (english ? "None recorded" : "未记录")}</p></div>
            </div>
            <footer>
              <span>{facts.count} {english ? "references" : "条证据引用"}</span>
              <span>{confirmed === null ? m.confirmationUnknown : confirmed ? m.diagnosisConfirmed : m.diagnosisUnconfirmed}</span>
            </footer>
          </article>
        );
      })}
    </div>
  );
}
