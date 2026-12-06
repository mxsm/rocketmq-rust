-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

CREATE INDEX investigation_run_revisions_gap_window
    ON investigation_run_revisions(tenant_id, cluster_id, created_at DESC, id);
CREATE INDEX investigation_diagnoses_gap_window
    ON investigation_diagnosis_revisions(tenant_id, cluster_id, created_at DESC, id);
