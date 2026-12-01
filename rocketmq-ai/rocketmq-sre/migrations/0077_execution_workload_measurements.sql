-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

ALTER TABLE investigation_measurements DROP CONSTRAINT investigation_measurements_kind_check;
ALTER TABLE investigation_measurements ADD CHECK (
    kind IN ('useful_evidence','workload_sli','workload_inapplicable','operator_time','provider_invoice','actionability')
);

CREATE INDEX investigation_measurements_execution_scope
    ON investigation_measurements (tenant_id, cluster_id,
        (COALESCE(fact #>> '{execution,binding,execution_id}',fact #>> '{binding,execution_id}')),effective_at DESC)
    WHERE kind IN ('workload_sli','workload_inapplicable');
