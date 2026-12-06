import { useCallback, useState } from "react";

import type { EvidenceTaskPage, EvidenceTaskStoredRead } from "@/api/types";
import { useAuth } from "@/auth/AuthContext";
import { DataSurface } from "@/components/Phase1Primitives";
import { Button } from "@/components/ui/button";
import { useWorkspaceScope } from "@/context/WorkspaceScopeContext";
import { useSreData } from "@/data/SreDataContext";
import { useAsyncResource } from "@/hooks/useAsyncResource";
import { useOperatorPreferences } from "@/preferences/OperatorPreferences";

export function useEvidenceTasks(
  clusterId?: string | null,
  investigationId?: string,
  revisionId?: string,
) {
  const { api } = useSreData();
  const { session } = useAuth();
  const scope = useWorkspaceScope();
  const tenantId = session?.tenantId;
  const allowed =
    !!clusterId &&
    !!tenantId &&
    scope.clusterId === clusterId &&
    session?.clusterIds.includes(clusterId);
  const { start, end } = scope.window;
  const load = useCallback(
    async (signal: AbortSignal) => {
      if (
        !allowed ||
        !clusterId ||
        !tenantId ||
        !!investigationId !== !!revisionId
      )
        return;
      const binding =
        investigationId && revisionId
          ? { investigationId, revisionId }
          : undefined;
      const page = await api.getEvidenceTasks(
        clusterId,
        binding,
        signal,
        binding ? undefined : { start, end },
      );
      if (
        page.tenant_id !== tenantId ||
        page.cluster_id !== clusterId ||
        (page.investigation_id ?? undefined) !== investigationId ||
        (page.revision_id ?? undefined) !== revisionId ||
        !Array.isArray(page.tasks) ||
        page.tasks.length > 24 ||
        (!binding &&
          (Date.parse(page.counting_window.end) !== Date.parse(end) ||
            Date.parse(page.counting_window.start) !==
              Math.max(Date.parse(start), Date.parse(end) - 7 * 86400_000))) ||
        page.tasks.some(
          (task) =>
            task.next_read &&
            (task.next_read.limit !== 5 ||
              !task.next_read.resource ||
              !task.next_read.source ||
              !(
                Date.parse(task.next_read.window.start) <=
                Date.parse(task.next_read.window.end)
              )),
        )
      )
        throw new Error("Evidence task scope mismatch");
      return page;
    },
    [
      allowed,
      api,
      clusterId,
      investigationId,
      revisionId,
      tenantId,
      start,
      end,
    ],
  );
  const result = useAsyncResource(load);
  return {
    ...result,
    data: result.loading || result.error ? undefined : result.data,
  };
}

export function taskSummary(page?: EvidenceTaskPage, tasks = page?.tasks) {
  const window = (value?: EvidenceTaskStoredRead["window"] | null) =>
    value ? { start: value.start, end: value.end } : null;
  return {
    collection_tasks:
      tasks?.map(
        ({
          field,
          owner,
          object,
          source_generation,
          status,
          observation_window,
          next_read,
          known_incidents,
          unlinked_investigations,
        }) => ({
          field,
          owner,
          object,
          source_generation,
          status,
          observation_window: window(observation_window),
          next_read: next_read
            ? {
                source: next_read.source,
                resource: next_read.resource,
                window: window(next_read.window),
                limit: next_read.limit,
              }
            : null,
          known_incidents,
          unlinked_investigations,
        }),
      ) ?? null,
    collection_tasks_partial: page?.partial ?? null,
    collection_counting_window: window(page?.counting_window),
  };
}

const states = {
  stale: ["已过时", "Stale"],
  expired: ["已过保留期", "Expired"],
  unauthorized: ["采集权限不足", "Access denied"],
  rejected: ["来源拒绝", "Source rejected"],
  unavailable: ["来源不可用", "Source unavailable"],
  unsupported: ["来源不支持", "Unsupported"],
  partial: ["字段不完整", "Partial"],
  missing: ["缺失", "Missing"],
  unknown: ["未知", "Unknown"],
} as const;

export function EvidenceTasks({
  page,
  loading,
  tasks = page?.tasks,
}: {
  page?: EvidenceTaskPage;
  loading: boolean;
  tasks?: EvidenceTaskPage["tasks"];
}) {
  const { locale, formatDateTime } = useOperatorPreferences();
  const en = locale === "en-US";
  const unknown = en ? "Unknown" : "未知";
  return (
    <DataSurface title={en ? "Evidence collection tasks" : "证据补采任务"}>
      {!page ? (
        <p role="status">
          {loading
            ? en
              ? "Loading saved gaps…"
              : "读取已保存的缺口…"
            : en
              ? "Saved gaps unavailable"
              : "无法读取已保存的缺口"}
        </p>
      ) : (
        <>
          <p>
            {formatDateTime(page.counting_window.start)} —{" "}
            {formatDateTime(page.counting_window.end)}
            {page.partial && (en ? " · Partial counts" : " · 仅统计部分记录")}
          </p>
          {!tasks?.length ? (
            <p>
              {en
                ? "No saved gaps in this selection."
                : "所选范围内没有记录到缺口。"}
            </p>
          ) : (
            <div className="table-scroll">
              <table className="phase1-table">
                <thead>
                  <tr>
                    <th>{en ? "Field / owner" : "字段 / 负责组件"}</th>
                    <th>{en ? "Object / generation" : "对象 / 来源代际"}</th>
                    <th>{en ? "Observation window" : "观测时间窗"}</th>
                    <th>{en ? "Gap" : "缺口状态"}</th>
                    <th>{en ? "Affected incidents" : "受影响事件"}</th>
                    <th>{en ? "Saved evidence" : "复验已存证据"}</th>
                  </tr>
                </thead>
                <tbody>
                  {tasks.map((task) => (
                    <tr
                      key={JSON.stringify([
                        task.pack,
                        task.field,
                        task.object,
                        task.source_generation,
                        task.status,
                      ])}
                    >
                      <th scope="row">
                        {task.field}
                        <br />
                        <small>
                          {task.owner} · {task.pack}
                        </small>
                      </th>
                      <td>
                        {task.object ?? unknown}
                        <br />
                        <small>{task.source_generation ?? unknown}</small>
                      </td>
                      <td>
                        {task.observation_window ? (
                          <>
                            {formatDateTime(task.observation_window.start)}
                            <br />
                            {formatDateTime(task.observation_window.end)}
                          </>
                        ) : (
                          unknown
                        )}
                      </td>
                      <td>{states[task.status]?.[en ? 1 : 0] ?? unknown}</td>
                      <td>
                        {task.known_incidents}
                        {task.unlinked_investigations > 0 && (
                          <small>
                            {" "}
                            · {task.unlinked_investigations}{" "}
                            {en
                              ? "unlinked investigations"
                              : "项调查尚未关联事件"}
                          </small>
                        )}
                      </td>
                      <td>
                        {task.next_read ? (
                          <Recheck
                            key={JSON.stringify([
                              page.tenant_id,
                              page.cluster_id,
                              task.next_read,
                            ])}
                            clusterId={page.cluster_id}
                            tenantId={page.tenant_id}
                            read={task.next_read}
                          />
                        ) : en ? (
                          "Target or window unknown"
                        ) : (
                          "对象或时间窗未知"
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </>
      )}
    </DataSurface>
  );
}

function Recheck({
  clusterId,
  tenantId,
  read,
}: {
  clusterId: string;
  tenantId: string;
  read: EvidenceTaskStoredRead;
}) {
  const { api } = useSreData();
  const { locale } = useOperatorPreferences();
  const en = locale === "en-US";
  const [requested, setRequested] = useState(false);
  const load = useCallback(
    async (signal: AbortSignal) => {
      if (!requested) return;
      const result = await api.listEvidence(clusterId, signal, read);
      if (
        result.items.length > read.limit ||
        result.items.some(
          (item) =>
            item.tenant_id !== tenantId ||
            item.cluster_id !== clusterId ||
            item.resource !== read.resource ||
            item.source !== read.source ||
            !(
              Date.parse(item.observed_at) >= Date.parse(read.window.start) &&
              Date.parse(item.observed_at) <= Date.parse(read.window.end)
            ),
        )
      )
        throw new Error("Evidence read scope mismatch");
      return result.items.length;
    },
    [api, clusterId, read, requested, tenantId],
  );
  const result = useAsyncResource(load);
  return (
    <>
      <Button
        size="sm"
        variant="outline"
        onClick={() => (requested ? void result.reload() : setRequested(true))}
        disabled={requested && result.loading}
      >
        {en ? "Check stored samples" : "查询已存样本"}
      </Button>
      <small>
        {" "}
        {read.source} · ≤ {read.limit}
      </small>
      {requested && (
        <p role="status">
          {result.error
            ? en
              ? "Read unavailable"
              : "查询不可用"
            : result.data !== undefined
              ? en
                ? `Returned ${result.data}`
                : `返回 ${result.data} 条`
              : "…"}
        </p>
      )}
    </>
  );
}
