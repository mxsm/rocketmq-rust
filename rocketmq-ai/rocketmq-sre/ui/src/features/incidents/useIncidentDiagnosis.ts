import { useCallback, useLayoutEffect, useRef, useState } from "react";

import { ApiError } from "@/api/client";
import { useSreData } from "@/data/SreDataContext";
import { useAsyncResource } from "@/hooks/useAsyncResource";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";

type Receipt =
  | { kind: "submitting" }
  | { kind: "complete"; id: string; revision: number }
  | { kind: "queued"; previous: number }
  | { kind: "uncertain" }
  | { kind: "denied"; error: ApiError };

function isDenied(error: unknown): error is ApiError {
  return error instanceof ApiError &&
    (error.status === 401 || error.status === 403 || error.code === "cluster_not_allowed");
}

/** Owned by one incident, principal and workspace scope. Never replay a POST on a read failure. */
export function useIncidentDiagnosis(incidentId: string) {
  const { api } = useSreData();
  const english = useOperatorPreferences().locale === "en-US";
  const [receipt, setReceipt] = useState<Receipt>();
  const pending = useRef<AbortController | undefined>(undefined);
  useLayoutEffect(() => () => pending.current?.abort(), []);

  const load = useCallback(async (signal: AbortSignal) => {
    const view = await api.getIncident(incidentId, signal);
    if (view.incident.id !== incidentId ||
        view.diagnosis_revisions.some((item) => item.incident_id !== incidentId)) {
      throw new ApiError(403, "incident_scope_mismatch", "Incident scope mismatch");
    }
    return view;
  }, [api, incidentId]);
  const resource = useAsyncResource(load);
  const denied = receipt?.kind === "denied" ? receipt.error : isDenied(resource.error) ? resource.error : undefined;
  const revisions = resource.data?.diagnosis_revisions ?? [];
  const latest = revisions.reduce((max, row) => Math.max(max, row.revision), 0);
  const target = receipt?.kind === "complete" && !resource.error &&
    revisions.find((row) => row.id === receipt.id && row.revision === receipt.revision);
  const submitting = receipt?.kind === "submitting";
  const waiting = receipt?.kind === "queued" && latest <= receipt.previous;
  const readOnly = receipt?.kind === "uncertain" || waiting || (receipt?.kind === "complete" && !target);

  const diagnose = async () => {
    if (pending.current || readOnly || denied || !resource.data || resource.loading || resource.error) return;
    const controller = new AbortController();
    pending.current = controller;
    setReceipt({ kind: "submitting" });
    try {
      const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(30_000)]);
      const result = await api.diagnoseIncident(incidentId, signal);
      if (controller.signal.aborted) return;
      if (result.schema_version === "rocketmq-sre.diagnosis-dispatch.v1") {
        setReceipt({ kind: "queued", previous: latest });
        return;
      }
      setReceipt({ kind: "complete", id: result.revision.id, revision: result.revision.revision });
    } catch (error) {
      if (controller.signal.aborted) return;
      if (isDenied(error)) {
        setReceipt({ kind: "denied", error });
        return;
      }
      setReceipt({ kind: "uncertain" });
    } finally {
      pending.current = undefined;
    }
    // Only GET can refresh the authorized detail. An unrelated later revision
    // cannot prove that an unacknowledged diagnosis succeeded.
    await resource.reload();
  };

  let notice: string | undefined;
  if (receipt?.kind === "complete") {
    notice = english ? `Diagnosis complete · Revision ${receipt.revision}` : `诊断已完成 · 修订 ${receipt.revision}`;
  } else if (receipt?.kind === "uncertain") {
    notice = english
      ? "Diagnosis unverified. Check the saved revisions before starting another diagnosis."
      : "诊断结果待核对。请查看已保存的修订，系统不会重新提交诊断。";
  } else if (waiting) {
    notice = english ? "Diagnosis queued. Waiting for a new revision." : "诊断正在排队，等待新修订。";
  }
  return {
    resource, denied, notice,
    revisionId: target ? target.id : undefined,
    revisionLabel: english ? "View revision" : "查看修订",
    pauseRefresh: submitting || receipt?.kind === "uncertain" || !!denied || !!resource.error,
    readOnly,
    disabled: submitting || resource.loading || (!readOnly && (!resource.data || !!resource.error)),
    label: submitting ? (english ? "Submitting…" : "提交中…")
      : readOnly ? (english ? "Read incident again" : "重新读取事件")
      : (english ? "Run read-only diagnosis" : "运行只读诊断"),
    run: readOnly ? resource.reload : diagnose,
  };
}
