-- Copyright 2026 The RocketMQ Rust Authors
-- Licensed under the Apache License, Version 2.0.

CREATE TEMP TABLE deployment_fixture ON COMMIT DROP AS SELECT gen_random_uuid() AS fleet,
    gen_random_uuid() AS tenant, gen_random_uuid() AS region, gen_random_uuid() AS cluster,
    gen_random_uuid() AS foreign_cluster, gen_random_uuid() AS target, gen_random_uuid() AS rollout, now() AS opened;
INSERT INTO fleets(id,name,owner_name) SELECT fleet, fleet::text,'qa' FROM deployment_fixture;
INSERT INTO fleet_tenants(id,fleet_id,name,owner_name) SELECT tenant,fleet,'qa','qa' FROM deployment_fixture;
INSERT INTO fleet_regions(id,fleet_id,region_key,display_name,owner_name) SELECT region,fleet,'qa','QA','qa' FROM deployment_fixture;
INSERT INTO clusters(id,tenant_id,external_cluster_key,environment,region,rocketmq_version,deployment_mode,owner_name,onboarding_state)
SELECT id,tenant::text,id::text,'test','qa','test','test','qa','ready_read_only'
FROM deployment_fixture CROSS JOIN LATERAL (VALUES (cluster),(foreign_cluster)) AS c(id);
INSERT INTO integration_targets(id,tenant_id,cluster_id,descriptor_id,descriptor_version,name,adapter_kind,endpoint,created_at,updated_at)
SELECT target,tenant,cluster,'gitops','1','qa','mock_gitops','qa',opened,opened FROM deployment_fixture;
INSERT INTO enterprise_integration_events(id,target_id,tenant_id,cluster_id,event_kind,external_event_id,source_version,nonce,
    payload_digest,payload,signature_verified,occurred_at,received_at)
SELECT gen_random_uuid(),target,tenant,cluster,'gitops_snapshot',d,'1',repeat(d,32),'sha256:'||repeat(d,64),
       jsonb_build_object('kind','git_ops','payload',jsonb_build_object('repository_ref','org/repo','commit_sha',repeat(d,40),
       'desired_image_digest','sha256:'||repeat(d,64))), true, opened-interval '2 hours', opened
FROM deployment_fixture CROSS JOIN (VALUES ('b'),('c'),('d'),('e'),('f')) AS change(d);
INSERT INTO github_workflow_observations(id,source_id,mapping_revision,tenant_id,cluster_id,resource,environment,repository_id,
    repository,workflow_id,workflow_path,head_branch,trigger_kind,delivery_id,raw_digest,semantic_digest,run_id,run_attempt,
    head_sha,lifecycle,conclusion,source_at)
SELECT gen_random_uuid(),gen_random_uuid(),1,tenant,cluster,'broker/main','test',22,'org/repo',23,'.github/workflows/release.yml',
       'main','push',gen_random_uuid(),'redacted','fixture',71,1,repeat('b',40),'completed','success',opened-interval '3 hours'
FROM deployment_fixture;
INSERT INTO fleet_asset_index(cluster_id,fleet_id,tenant_id,region_id,environment,owner_name,component,component_version,
    image_digest,health,attributes,observed_at)
SELECT CASE WHEN v.component='other/cluster' THEN foreign_cluster ELSE cluster END,fleet,tenant,region,'test','qa',component,
    'v1','sha256:'||repeat(d,64),health,jsonb_build_object('rollout_id',rollout),opened+age
FROM deployment_fixture CROSS JOIN (VALUES
    ('broker/main','a','healthy',interval '-150 minutes'), ('broker/peer','b','healthy',interval '-20 minutes'),
    ('other/topic','d','healthy',interval '-45 minutes'), ('other/cluster','e','healthy',interval '-45 minutes')
) AS v(component,d,health,age);
UPDATE fleet_asset_index f SET image_digest='sha256:'||repeat('b',64),health='warning',observed_at=q.opened-interval '1 hour'
FROM deployment_fixture q WHERE f.tenant_id=q.tenant AND f.component='broker/main';
UPDATE fleet_asset_index f SET image_digest='sha256:'||repeat('f',64),observed_at=q.opened+interval '20 minutes'
FROM deployment_fixture q WHERE f.tenant_id=q.tenant AND f.component='broker/main';
