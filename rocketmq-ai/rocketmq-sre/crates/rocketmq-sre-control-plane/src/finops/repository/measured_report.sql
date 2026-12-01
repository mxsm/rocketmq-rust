-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

-- The cohort uses investigation opening time. Subsequent reviewed facts are
-- included as of report generation, so later invoice reconciliation is visible.
WITH cohort AS MATERIALIZED (
    SELECT id, created_at FROM investigations
    WHERE tenant_id=$1 AND cluster_id=$2 AND created_at >= $3 AND created_at < $4
), facts AS MATERIALIZED (
    SELECT m.* FROM investigation_measurements m JOIN cohort c ON c.id=m.investigation_id
    WHERE m.tenant_id=$1 AND m.cluster_id=$2 AND m.recorded_at <= $5
), sli AS (
    SELECT investigation_id, fact->>'objective_ref' AS objective, fact#>'{execution,binding}' AS binding,
           fact#>>'{execution,phase}' AS phase,
           (fact->>'target_basis_points')::int AS target, window_start, effective_at,
           (fact->>'good')::bigint * 10000 >= (fact->>'total')::bigint * (fact->>'target_basis_points')::int AS healthy
    FROM facts WHERE kind='workload_sli' AND (fact->>'total')::bigint > 0
), recoveries AS (
    SELECT good.investigation_id, min(good.effective_at) AS recovered_at
    FROM sli good WHERE good.healthy AND EXISTS (
        SELECT FROM sli bad WHERE bad.investigation_id=good.investigation_id AND bad.objective=good.objective
        AND bad.binding IS NOT DISTINCT FROM good.binding
        AND (good.binding IS NULL OR (bad.phase='baseline' AND good.phase='outcome'
             AND bad.effective_at-bad.window_start=good.effective_at-good.window_start))
        AND bad.target=good.target AND NOT bad.healthy AND bad.effective_at <= good.window_start)
    GROUP BY good.investigation_id
), firsts AS (
    SELECT investigation_id, min(effective_at) FILTER (WHERE kind='useful_evidence') AS useful_at,
           round(sum(extract(epoch FROM effective_at-window_start)) FILTER (WHERE kind='operator_time'))::bigint AS operator_seconds
    FROM facts GROUP BY investigation_id
), invoices AS (
    SELECT DISTINCT ON (investigation_id) investigation_id,(fact->>'usd_micros')::bigint AS amount
    FROM facts WHERE kind='provider_invoice' ORDER BY investigation_id,effective_at DESC,id DESC
), decisions AS (
    SELECT DISTINCT ON (investigation_id) investigation_id,(fact->>'actionable')::boolean AS actionable
    FROM facts WHERE kind='actionability' ORDER BY investigation_id,recorded_at DESC,id DESC
), cases AS MATERIALIZED (
    SELECT c.id AS investigation_id,c.created_at AS opened_at,
           CASE WHEN f.useful_at IS NOT NULL THEN greatest(0,round(extract(epoch FROM f.useful_at-c.created_at)))::bigint END AS useful_after_seconds,
           round(extract(epoch FROM r.recovered_at-c.created_at))::bigint AS recovered_after_seconds,
           f.operator_seconds,i.amount AS billed_usd_micros,d.actionable
    FROM cohort c LEFT JOIN firsts f ON f.investigation_id=c.id
    LEFT JOIN recoveries r ON r.investigation_id=c.id LEFT JOIN invoices i ON i.investigation_id=c.id
    LEFT JOIN decisions d ON d.investigation_id=c.id
), totals AS (
    SELECT count(*) AS investigations,count(useful_after_seconds) AS useful_evidence_cases,
           percentile_disc(0.50) WITHIN GROUP (ORDER BY useful_after_seconds) AS useful_p50_seconds,
           percentile_disc(0.90) WITHIN GROUP (ORDER BY useful_after_seconds) AS useful_p90_seconds,
           count(recovered_after_seconds) AS recovered_cases,
           percentile_disc(0.50) WITHIN GROUP (ORDER BY recovered_after_seconds) AS recovery_p50_seconds,
           count(operator_seconds) AS measured_effort_cases,sum(operator_seconds)::bigint AS measured_operator_seconds,
           count(actionable) AS adjudicated_cases,count(*) FILTER (WHERE actionable) AS actionable_cases,
           count(billed_usd_micros) FILTER (WHERE actionable) AS actionable_cases_with_invoice,
           count(billed_usd_micros) AS billed_cases,sum(billed_usd_micros)::text AS observed_billed_usd_micros,
           CASE WHEN count(billed_usd_micros)=count(*) AND count(actionable)=count(*)
                THEN round(sum(billed_usd_micros)/nullif(count(*) FILTER (WHERE actionable),0))::text END AS usd_micros_per_actionable_case
    FROM cases
)
SELECT row_to_json(totals)::jsonb AS summary,
       COALESCE((SELECT jsonb_agg(to_jsonb(p) ORDER BY p.opened_at DESC,p.investigation_id)
                 FROM (SELECT * FROM cases ORDER BY opened_at DESC,investigation_id LIMIT 100) p),'[]'::jsonb) AS cases
FROM totals
