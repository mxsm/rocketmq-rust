import { useCallback, useState } from "react";
import { useLocation, useNavigate } from "react-router-dom";

import type { InvestigationPackResult, InvestigationRun } from "@/api/types";
import { DataSurface } from "@/components/Phase1Primitives";
import { EvidenceTasks, taskSummary, useEvidenceTasks } from "@/features/capabilities/EvidenceTasks";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { useSreData } from "@/data/SreDataContext";
import { EvidenceDrawer } from "@/features/evidence/EvidenceDrawer";
import { sendStageCoverage, sendStageCoverageText, visibleFindingCodes } from "@/features/investigations/investigationPresentation";
import type { EvidenceFreshnessPolicy } from "@/features/evidence/evidencePresentation";
import { useAsyncResource } from "@/hooks/useAsyncResource";
import { usePageSnapshot } from "@/webmcp/usePageTool";
import { useRunMessages } from "@/i18n/runMessages";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";
import {
  RunScopeError,
  sameRunScope,
  selectionSearch,
} from "./runPresentation";
import { useRunLabel } from "./runLabels";

function lineageAndAssessment(run: InvestigationRun) {
  const assessment = run.assessments.filter(item => item.control_epoch === run.control_epoch).at(-1);
  return {
    answer_source: run.answer_source ? {
      conversation_id: run.answer_source.conversation_id, turn_id: run.answer_source.turn_id,
      answer_revision_id: run.answer_source.answer_revision_id, evidence_ids: run.answer_source.evidence_ids.slice(0,32),
    } : null,
    assessment_id: assessment?.id ?? null, conclusion: assessment?.conclusion.kind ?? null,
    counter_evidence_count: assessment?.conclusion.kind === "root_cause" ? assessment.conclusion.counter_evidence_ids.length : 0,
    missing_requirement_count: assessment?.conclusion.kind === "inconclusive" ? assessment.conclusion.missing_requirements.length : 0,
  };
}

export function RunRevision({
  run,
  readable,
  revisionId,
  observedAt,
}: {
  run: InvestigationRun;
  readable: boolean;
  revisionId?: string;
  observedAt?: string;
}) {
  const m = useRunMessages();
  const label = useRunLabel();
  const location = useLocation();
  const navigate = useNavigate();
  const { formatDateTime } = useOperatorPreferences();
  const results = [...(run.pack_results ?? [])].sort(
    (left, right) => Date.parse(right.created_at) - Date.parse(left.created_at),
  );
  const selected = revisionId
    ? results.find((result) => result.run_revision_id === revisionId)
    : results[0];
  usePageSnapshot("get_investigation_summary", "Read this investigation run's status while it has no saved diagnosis revision.",
    run.id, readable && !selected && !revisionId ? {
      id: run.effective_scope.investigation_id, run_id: run.id, status: run.status,
      revision_id: null, updated_at: run.updated_at, evidence_count: run.evidence_ids.length,
      diagnosis_status: null, partial: null, ...lineageAndAssessment(run),
    } : undefined);
  return (
    <DataSurface title={m.revisions} description={m.advisory}>
      {!results.length && <p>{m.noRevisions}</p>}
      {results.length > 0 && (
        <label>
          {m.openRevision}
          <select
            aria-label={m.openRevision}
            value={selected?.run_revision_id ?? ""}
            onChange={(event) =>
              navigate({
                pathname: location.pathname,
                search: selectionSearch(
                  location.search,
                  run.id,
                  event.target.value,
                ),
                hash: location.hash,
              })
            }
          >
            {!selected && <option value="">{m.scopeFailure}</option>}
            {results.map((result) => (
              <option
                key={result.run_revision_id}
                value={result.run_revision_id}
              >
                {result.pack.pack_id} · {formatDateTime(result.created_at)} ·{" "}
                {label(result.status)}
              </option>
            ))}
          </select>
        </label>
      )}
      {revisionId && !selected && <p role="alert">{m.scopeFailure}</p>}
      {selected && (
        <RunRevisionBody
          key={`${run.id}:${selected.run_revision_id}:${selected.revision_digest}`}
          run={run}
          readable={readable}
          result={selected}
          observedAt={observedAt}
        />
      )}
    </DataSurface>
  );
}

function RunRevisionBody({
  run,
  readable,
  result,
  observedAt,
}: {
  run: InvestigationRun;
  readable: boolean;
  result: InvestigationPackResult;
  observedAt?: string;
}) {
  const m = useRunMessages();
  const label = useRunLabel();
  const { api } = useSreData();
  const runId = run.id;
  const { formatDateTime, locale } = useOperatorPreferences();
  const {
    run_revision_id: id,
    pack,
    scope,
    step_id: stepId,
    attempt_id: attemptId,
    control_epoch: epoch,
    status,
    partial,
  } = result;
  const evidenceKey = JSON.stringify([...result.evidence_ids].sort());
  const scopeKey = JSON.stringify(scope);
  const fingerprint = result.input_fingerprint;
  const load = useCallback(
    async (signal: AbortSignal) => {
      const revision = await api.getInvestigationRunRevision(runId, id, signal);
      if (
        revision.schema_version !==
          "rocketmq-sre.investigation-run-revision.v1" ||
        revision.id !== id ||
        revision.run_id !== runId ||
        !sameRunScope(revision.scope, JSON.parse(scopeKey)) ||
        revision.control_epoch !== epoch ||
        revision.pack.pack_id !== pack.pack_id ||
        revision.pack.pack_version !== pack.pack_version ||
        revision.step_id !== stepId ||
        revision.attempt_id !== attemptId ||
        revision.status !== status ||
        revision.partial !== partial ||
        revision.input_fingerprint !== fingerprint ||
        JSON.stringify([...revision.evidence_ids].sort()) !== evidenceKey ||
        !Array.isArray(revision.findings) ||
        !Array.isArray(revision.requirements) ||
        revision.findings.some((finding) =>
          [
            ...finding.supporting_evidence_ids,
            ...finding.counter_evidence_ids,
          ].some((evidenceId) => !revision.evidence_ids.includes(evidenceId)),
        ) ||
        revision.requirements.some((requirement) =>
          requirement.evidence_ids.some(
            (evidenceId) => !revision.evidence_ids.includes(evidenceId),
          ),
        )
      )
        throw new RunScopeError();
      return revision;
    },
    [
      api,
      attemptId,
      epoch,
      evidenceKey,
      fingerprint,
      id,
      pack.pack_id,
      pack.pack_version,
      partial,
      runId,
      scopeKey,
      status,
      stepId,
    ],
  );
  const resource = useAsyncResource(load);
  const revision = resource.error ? undefined : resource.data;
  const findingCodes = visibleFindingCodes(revision?.findings);
  const stages = sendStageCoverage(revision?.pack.pack_id, findingCodes);
  const gaps = useEvidenceTasks(readable && revision ? scope.cluster_id : undefined, scope.investigation_id, id);
  usePageSnapshot("get_investigation_summary", "Read the selected investigation run and saved diagnosis revision, including progress and evidence coverage.",
    JSON.stringify([runId, id]), readable && revision && !resource.loading && sameRunScope(scope, run.effective_scope) ? {
      id: scope.investigation_id, run_id: runId, status: run.status, updated_at: run.updated_at,
      revision_id: revision.id, diagnosis_status: revision.status, partial: revision.partial,
      evidence_count: revision.evidence_ids.length, required_evidence_quality: result.required_evidence_quality,
      finding_codes: findingCodes, ...(stages ? { send_stages: stages } : {}),
      ...taskSummary(gaps.data), ...lineageAndAssessment(run),
    } : undefined);
  const [drawer, setDrawer] = useState<{
    id: string;
    policy?: EvidenceFreshnessPolicy;
  }>();
  const open = (evidenceId: string) => {
    if (!revision?.evidence_ids.includes(evidenceId)) return;
    const matches = revision.requirements.filter(
      (requirement) =>
        requirement.evidence_ids.includes(evidenceId) &&
        requirement.max_age_seconds > 0,
    );
    const maxAge = matches.length
      ? Math.min(...matches.map((requirement) => requirement.max_age_seconds))
      : undefined;
    setDrawer({
      id: evidenceId,
      policy:
        observedAt && maxAge
          ? {
              maxAgeSeconds: maxAge,
              asOf: observedAt,
              sourceRef: revision.pack.pack_id,
            }
          : undefined,
    });
  };
  return (
    <div className="run-revision">
      {resource.loading && !revision && <p role="status">{m.loading}</p>}
      {Boolean(resource.error) && (
        <div role="alert">
          {resource.error instanceof RunScopeError
            ? m.scopeFailure
            : m.loadFailure}
          <Button
            size="sm"
            variant="outline"
            onClick={() => void resource.reload()}
          >
            {m.retry}
          </Button>
        </div>
      )}
      {revision && (
        <>
          <div className="run-step-heading">
            <h3>{m.conclusion}</h3>
            <Badge variant={revision.partial ? "warning" : "outline"}>
              {label(revision.status)} ·{" "}
              {revision.partial ? m.partial : m.complete}
            </Badge>
          </div>
          <p className="muted">
            {formatDateTime(revision.created_at)} · {revision.pack.pack_id}{" "}
            {revision.pack.pack_version}
          </p>
          {stages && <p>{sendStageCoverageText(stages, locale === "en-US")}</p>}
          {revision.findings.map((finding, index) => (
            <article
              className="run-finding"
              key={`${finding.reason_code}:${index}`}
            >
              <h4>{finding.root_cause}</h4>
              <p>{label(finding.outcome)}</p>
              <div className="run-evidence-links">
                {finding.supporting_evidence_ids.map((evidenceId) => (
                  <Button
                    size="sm"
                    variant="outline"
                    key={evidenceId}
                    onClick={() => open(evidenceId)}
                  >
                    {m.supporting} · {evidenceId.slice(0, 8)}
                  </Button>
                ))}
                {finding.counter_evidence_ids.map((evidenceId) => (
                  <Button
                    size="sm"
                    variant="outline"
                    key={`counter:${evidenceId}`}
                    onClick={() => open(evidenceId)}
                  >
                    {m.counter} · {evidenceId.slice(0, 8)}
                  </Button>
                ))}
              </div>
              <details className="run-audit">
                <summary>{m.audit}</summary>
                {finding.reason_code}
              </details>
            </article>
          ))}
          <h3>{m.missing}</h3>
          <p className="muted">{m.savedQuality}</p>
          <ul className="run-requirements">
            {revision.requirements.map((requirement) => (
              <li key={requirement.id}>
                <div className="run-step-heading">
                  <strong>{requirement.id}</strong>
                  <Badge
                    variant={
                      requirement.quality === "available"
                        ? "outline"
                        : "warning"
                    }
                  >
                    {label(requirement.quality)}
                  </Badge>
                </div>
                <p>
                  {requirement.source} · {requirement.resource_prefix}
                </p>
                <p>{label(requirement.reason_code)}</p>
                {requirement.missing_fields.length > 0 && (
                  <p>{requirement.missing_fields.join(", ")}</p>
                )}
              </li>
            ))}
          </ul>
          <div className="run-evidence-links">
            {revision.evidence_ids.map((evidenceId) => (
              <Button
                key={evidenceId}
                size="sm"
                variant="outline"
                onClick={() => open(evidenceId)}
              >
                {m.evidence} · {evidenceId.slice(0, 8)}
              </Button>
            ))}
          </div>
          <details className="run-audit">
            <summary>{m.audit}</summary>
            <p className="run-id">
              Revision {revision.id}
              <br />
              Step {revision.step_id}
              <br />
              Attempt {revision.attempt_id}
            </p>
            <p className="run-window">
              {revision.scope.time_range.start} →{" "}
              {revision.scope.time_range.end}
            </p>
          </details>
          <EvidenceTasks page={gaps.data} loading={gaps.loading}/>
          {drawer && (
            <EvidenceDrawer
              evidenceId={drawer.id}
              freshnessPolicy={drawer.policy}
              access={{
                kind: "revision_evidence",
                revisionId: revision.id,
                evidenceIds: revision.evidence_ids,
              }}
              onClose={() => setDrawer(undefined)}
            />
          )}
        </>
      )}
    </div>
  );
}
