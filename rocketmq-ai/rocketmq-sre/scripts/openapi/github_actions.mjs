// Copyright 2026 The RocketMQ Rust Authors
// Licensed under the Apache License, Version 2.0.

export function extendGithubActions(document) {
  const s = document.components.schemas;
  const text = {type: "string"};
  const integer = {type:"integer"};
  const uuid = {...text, format:"uuid"}, time = {...text, format:"date-time"};
  const nullable = schema => ({oneOf:[schema,{type:"null"}]});
  const ref = name => ({$ref:"#/components/schemas/"+name});
  const object = (properties,additionalProperties=false) => ({type:"object",additionalProperties,properties,required:Object.keys(properties)});
  const response = (description, schema) => ({description,content:{"application/json":{schema}}});
  const q = (name,schema,required=false) => ({name,in:"query",required,schema});
  const repo = object({id:integer,full_name:text},true);
  s.GithubWorkflowObservation = object({id:uuid,source_id:uuid,mapping_revision:integer,repository:text,workflow_path:text,
    environment:text,run_id:text,run_attempt:integer,head_sha:text,head_branch:text,trigger_kind:text,
    lifecycle:{type:"string",enum:["requested","in_progress","completed","conflict"]},conclusion:nullable(text),source_at:time,received_at:time,source_url:text});
  s.DeploymentEvidence = object({
    event_id:uuid,target_id:uuid,event_kind:text,occurred_at:time,artifact:text,repository:nullable(text),run_id:nullable(text),
    run_attempt:nullable(integer),head_sha:nullable(text),observation_id:nullable(uuid),resource:nullable(text),observed_at:nullable(time),
    previous_at:nullable(time),previous_digest:nullable(text),assessment:{type:"string",enum:["deployment_unverified","other_resource",
      "after_case_opened","different_image_observed","no_baseline","already_running","baseline_outside_window","target_change_observed"]},
    peer_id:nullable(uuid),peer_resource:nullable(text),peer_at:nullable(time),same_rollout:{type:"boolean"}
  });
  s.GithubWorkflowPage = object({tenant_id:uuid,cluster_id:uuid,object_id:uuid,object_kind:{type:"string",enum:["incident","investigation"]},
    resource:nullable(text),window_start:time,window_end:time,items:{type:"array",maxItems:100,items:ref("GithubWorkflowObservation")},deployments:{type:"array",maxItems:100,items:ref("DeploymentEvidence")},deployments_partial:{type:"boolean"},partial:{type:"boolean"}});
  s.GithubWorkflowDelivery = object({observation_id:uuid,duplicate:{type:"boolean"}});
  s.GithubWorkflowPayload = object({action:{type:"string",enum:["requested","in_progress","completed"]},repository:repo,
    workflow:object({id:integer,path:text},true),workflow_run:object({id:integer,workflow_id:integer,run_attempt:integer,status:text,
      conclusion:nullable(text),head_branch:text,head_sha:text,event:text,repository:repo,head_repository:repo,updated_at:time},true)},true);
  document.components.securitySchemes.GithubRawSignature = {type:"apiKey",in:"header",name:"X-Hub-Signature-256",description:"GitHub raw-body HMAC-SHA256 for this configured source."};
  document.paths["/integrations/github-actions/{source_id}/webhook"] = {post:{
    operationId:"ingestGithubWorkflow",summary:"Ingest a provider-signed workflow_run observation",security:[{GithubRawSignature:[]}],
    parameters:[{in:"path",name:"source_id",required:true,schema:uuid},{in:"header",name:"X-GitHub-Event",required:true,schema:{const:"workflow_run"}},
      {in:"header",name:"X-GitHub-Delivery",required:true,schema:uuid}],
    requestBody:{required:true,content:{"application/json":{schema:ref("GithubWorkflowPayload")}}},
    responses:{"200":response("Durably stored or replayed delivery",ref("GithubWorkflowDelivery")),"401":{description:"Invalid signature"},
      "403":{description:"Unmapped provider identity"},"404":{description:"Unknown source"},"409":{description:"Conflicting delivery or semantic replay"},
      "413":{description:"Body exceeds 256 KiB"},"422":{description:"Unsupported workflow delivery"}}}};
  document.paths["/v1/integrations/github-actions/observations"] = {get:{operationId:"getGithubWorkflowContext",
    summary:"Read exact-resource workflow context for one authorized existing incident or investigation",
    parameters:[q("cluster_id",uuid,true),q("incident_id",uuid),q("investigation_id",uuid),q("limit",{type:"integer",minimum:1,maximum:100})],
    responses:{"200":response("Bounded observations in the case source-time window",ref("GithubWorkflowPage")),"403":{description:"Cluster outside scope"},
      "404":{description:"Case outside scope"},"422":{description:"Select exactly one incident or investigation"}}}};
}
