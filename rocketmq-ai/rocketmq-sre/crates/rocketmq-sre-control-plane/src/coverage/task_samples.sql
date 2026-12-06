-- Each source is capped before looking up targets and read receipts. A requested
-- revision is ordered first, so an old selection can never display a newer one.
WITH samples AS MATERIALIZED (
  SELECT * FROM (
    SELECT r.id, r.run_id, r.investigation_id, r.created_at,
           r.revision_snapshot #>> '{pack,pack_id}' AS pack,
           r.revision_snapshot #>> '{pack,pack_version}' AS version,
           r.revision_snapshot #> '{scope,resource}' AS subject,
           r.revision_snapshot #> '{scope,time_range}' AS requested_window,
           r.revision_snapshot->'requirements' AS requirements, NULL::jsonb AS rules,
           r.revision_snapshot->'evidence_ids' AS evidence_ids, NULL::jsonb AS intent
    FROM investigation_run_revisions r
    WHERE r.tenant_id=$1 AND r.cluster_id=$2 AND r.created_at BETWEEN $3 AND $4
    ORDER BY (r.id IS NOT DISTINCT FROM $5 AND r.investigation_id IS NOT DISTINCT FROM $6) DESC, r.created_at DESC, r.id
    LIMIT 257
  ) run_rows
  UNION ALL
  SELECT * FROM (
    SELECT d.id, NULL::uuid, d.investigation_id, d.created_at, d.pack_id, d.pack_version,
           NULL::jsonb, NULL::jsonb, NULL::jsonb, d.rule_result, to_jsonb(d.evidence_ids), t.query_intent
    FROM investigation_diagnosis_revisions d
    JOIN conversation_turns t ON (t.id,t.conversation_id,t.tenant_id,t.cluster_id)=(d.turn_id,d.conversation_id,d.tenant_id,d.cluster_id)
    WHERE d.tenant_id=$1 AND d.cluster_id=$2 AND d.created_at BETWEEN $3 AND $4
    ORDER BY (d.id IS NOT DISTINCT FROM $5 AND d.investigation_id IS NOT DISTINCT FROM $6) DESC, d.created_at DESC, d.id
    LIMIT 257
  ) diagnosis_rows
)
SELECT s.*, i.resource AS parent_resource, incident.id AS incident,
       COALESCE((
         SELECT jsonb_agg(jsonb_build_object('source',e.source,'resource',e.resource,
                   'start',e.time_range_start,'end',e.time_range_end,'expired',e.expires_at <= NOW(),
                   'id',e.id,'source_generation', CASE
                   WHEN e.source='admin-query' AND e.exposure='admin_rpc' AND e.inline_content->>'profile'='store_pressure'
                   AND e.inline_content->>'schema_version'='rocketmq.sre-diagnostic-source.v1'
                   AND e.inline_content->>'observed_brokers'='1' AND e.inline_content->>'unavailable_brokers'='0'
                   AND jsonb_typeof(e.inline_content->'brokers')='array'
                   AND e.inline_content #> '{brokers,1}' IS NULL AND (e.expires_at IS NULL OR e.expires_at>NOW())
                   AND e.resource='store-pressure/'||(e.inline_content #>> '{brokers,0,broker_name}')
                   AND jsonb_typeof(e.inline_content #> '{brokers,0,broker_id}')='number'
                   AND e.inline_content #>> '{brokers,0,store_pressure,schema_version}'='rocketmq.store-pressure-observation.v1'
                   AND e.inline_content #>> '{brokers,0,store_pressure,source}'='broker_runtime_info'
                   AND e.inline_content #>> '{brokers,0,store_pressure,progress,source_generation}' =
                       e.inline_content #>> '{brokers,0,store_pressure,progress,current,source_generation}'
                   THEN e.inline_content #>> '{brokers,0,store_pressure,progress,source_generation}' END))
         FROM evidence_snapshots e
         WHERE e.id IN (SELECT x::uuid FROM jsonb_array_elements_text(s.evidence_ids) x LIMIT 64)
           AND e.tenant_id=$1 AND e.cluster_id=$2
       ), '[]'::jsonb) AS evidence,
       COALESCE((
         SELECT jsonb_agg(jsonb_build_object('refs', COALESCE(read_snapshot->'consumers','[]'::jsonb)
              || jsonb_build_array(read_snapshot->'requirement'), 'source',read_snapshot #>> '{query,source}',
              'resource',read_snapshot #>> '{query,resource}', 'failure',a.result->>'failure',
              'denied', EXISTS(SELECT 1 FROM read_audit au WHERE au.tenant_id=$1 AND au.cluster_id=$2
                      AND au.correlation_id=(read_snapshot #>> '{query,correlation_id}')::uuid
                      AND au.outcome='denied' AND au.occurred_at <= s.created_at)) ORDER BY rd.recorded_at DESC)
         FROM investigation_run_reads rd
         JOIN investigation_runs r ON (r.id,r.tenant_id,r.cluster_id,r.investigation_id)=(s.run_id,$1,$2,s.investigation_id)
         LEFT JOIN LATERAL (
           SELECT att->'result' AS result FROM jsonb_array_elements(r.run_snapshot->'steps') st
           CROSS JOIN LATERAL jsonb_array_elements(st->'attempts') att
           WHERE att->>'id'=rd.attempt_id::text AND att->>'disposition'='applied'
              AND (att #>> '{result,finished_at}')::timestamptz <= s.created_at
           LIMIT 1
         ) a ON TRUE
         WHERE rd.tenant_id=$1 AND rd.run_id=s.run_id AND rd.recorded_at <= s.created_at
           AND read_snapshot #>> '{scope,investigation_id}'=s.investigation_id::text
           AND read_snapshot #>> '{scope,cluster_id}'=$2::uuid::text
           AND read_snapshot #>> '{query,cluster_id}'=$2::uuid::text
           AND read_snapshot #>> '{query,tenant_id}'=$1::uuid::text
           AND read_snapshot #> '{query,time_range}'=s.requested_window
           AND read_snapshot->'scope'->'resource' IS NOT DISTINCT FROM s.subject
           AND read_snapshot->'scope'->'time_range'=s.requested_window
       ), '[]'::jsonb) AS reads
FROM samples s
JOIN investigations i ON (i.id,i.tenant_id,i.cluster_id)=(s.investigation_id,$1,$2)
LEFT JOIN sre_incidents incident ON (incident.id,incident.tenant_id,incident.cluster_id)=(i.incident_id,$1,$2)
ORDER BY (s.id IS NOT DISTINCT FROM $5 AND s.investigation_id IS NOT DISTINCT FROM $6) DESC, s.created_at DESC,s.id
LIMIT 257
