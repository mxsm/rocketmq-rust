// Copyright 2026 The RocketMQ Rust Authors
// Licensed under the Apache License, Version 2.0.

export function extendNotificationAttempts(document) {
  const schemas = document.components.schemas;
  const uuid = { type: "string", format: "uuid" };
  const time = { type: "string", format: "date-time" };
  const ref = name => ({ $ref: `#/components/schemas/${name}` });
  const nullable = schema => ({ oneOf: [schema, { type: "null" }] });
  const object = properties => ({ type: "object", additionalProperties: false, required: Object.keys(properties), properties });
  const array = name => ({ type: "array", maxItems: 200, items: ref(name) });
  const bool = { type: "boolean" };
  schemas.NotificationTransportStatus = { type: "string", enum: ["queued", "delivering", "retry_scheduled", "failed", "receiver_accepted", "unverified"] };
  const channel = { type: "string", enum: ["signed_webhook", "email", "pager"] };
  schemas.NotificationAttemptObservation = object({
    delivery_id: uuid, event_id: nullable(uuid), target_id: uuid, incident_id: uuid, transport_status: ref("NotificationTransportStatus"),
    channel: nullable(channel), http_status: nullable({ type: "integer", minimum: 200, maximum: 299 }),
    attempt_count: nullable({ type: "integer", minimum: 0 }), observed_at: time,
  });
  Object.assign(schemas.NotificationAttemptObservation.properties, {
    signed_received_at: nullable(time), human_acknowledged_at: nullable(time), can_acknowledge: bool,
  });
  schemas.NotificationAcknowledgement = object({ delivery_id: uuid, incident_id: uuid, acknowledged_at: time, duplicate: bool });
  schemas.SignedNotificationReceipt = object({
    tenant_id: uuid, cluster_id: uuid, target_id: uuid, delivery_id: uuid, incident_id: uuid,
    receipt_id: uuid, received_at: time, signed_at: time,
  });
  schemas.NotificationReceiptView = object({ delivery_id: uuid, receipt_id: uuid, duplicate: bool });
  schemas.NotificationTargetChoice = object({ id: uuid, name: { type: "string" }, channel, enabled: bool, selectable: bool, last_transport: nullable(ref("NotificationTransportStatus")) });
  schemas.NotificationConfigCheck = object({ target_id: uuid, valid: bool, observed_at: time });
  schemas.NotificationAttemptPage = object({ schema_version: { const: "rocketmq-sre.notification-attempt-page.v1" }, tenant_id: uuid, cluster_id: uuid,
    incident_id: nullable(uuid), items: array("NotificationAttemptObservation"), targets: array("NotificationTargetChoice"), config_checks: array("NotificationConfigCheck"), partial: bool });
  const request = schemas.RegisterIntegrationTargetRequest;
  request.required = request.required.filter(key => key !== "endpoint");
  request.properties.endpoint = {type:"string",maxLength:2048,description:"Omit or leave empty with a selected notification target to use its server-held endpoint and secret reference."};
  const list = structuredClone(document.paths["/v1/integrations/deliveries"].get);
  list.operationId = "listNotificationAttemptsV1";
  list.summary = "Read ordinary notification attempts and scoped channel choices";
  list.parameters.find(p=>p.name==="target_id").name="incident_id";
  list.responses["200"].content["application/json"].schema=ref("NotificationAttemptPage");
  document.paths["/v1/notifications/attempts"]={get:list};

  const deliveryAction = (summary, operationId, response) => {
    const op = structuredClone(document.paths["/v1/integrations/targets/{id}"].get);
    op.summary = summary;
    op.operationId = operationId;
    op.responses["200"].content["application/json"].schema = ref(response);
    op.responses["409"] = { description: "Immutable identity already belongs to a different record." };
    return op;
  };
  const receipt = deliveryAction("Record a receiver-signed notification receipt", "recordNotificationReceiptV1", "NotificationReceiptView");
  receipt.security = document.security.map(requirement => ({ ...requirement, NotificationReceiptSignature: [] }));
  document.components.securitySchemes.NotificationReceiptSignature = {
    type: "apiKey", in: "header", name: "X-RocketMQ-SRE-Receipt-Signature",
    description: "sha256=<lowercase hex HMAC-SHA256>. Sign the UTF-8 prefix rocketmq-sre.notification-receipt.v1 followed by LF and the exact JSON bytes, with the configured delivery signing key. Use a fresh signed_at within five minutes.",
  };
  receipt.requestBody = { required: true, content: { "application/json": { schema: ref("SignedNotificationReceipt") } } };
  document.paths["/v1/notifications/deliveries/{id}/receipts"] = { post: receipt };
  document.paths["/v1/notifications/deliveries/{id}/acknowledgements"] = { post: deliveryAction(
    "Acknowledge the incident as its first operator from this delivery", "acknowledgeNotificationDeliveryV1", "NotificationAcknowledgement") };

  const health = object({ target_id:uuid,status:{type:"string",enum:["unknown","healthy","degraded","unavailable","disabled"]},
    config_valid:bool,secret_available:bool,endpoint_valid:bool,last_delivery_at:nullable(time),last_error_code:nullable({type:"string"}),observed_at:time });
  schemas.IntegrationHealthView = object({schema_version:{const:"rocketmq-sre.integration-health.v1"},health,
    notification_transport:ref("NotificationAttemptObservation")});
  schemas.IntegrationHealthView.required=["schema_version","health"];
  for(const [path,method,operationId,summary] of [
    ["health","get","getIntegrationHealthV1","Read configuration checks and observed transport health"],
    ["config-test","post","testIntegrationConfigV1","Check the scoped integration configuration"],
  ]) {
    const operation=structuredClone(document.paths["/v1/integrations/targets/{id}"].get);
    operation.operationId=operationId;
    operation.summary=summary;
    operation.responses["200"].content["application/json"].schema=ref("IntegrationHealthView");
    document.paths[`/v1/integrations/targets/{id}/${path}`]={[method]:operation};
  }
}
