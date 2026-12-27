// Copyright 2026 The RocketMQ Rust Authors
// Licensed under the Apache License, Version 2.0.

// Both legacy lists already accept WorkflowListQuery. Keep the original
// cluster parameter and replace only the two optional paging parameters.
export function extendWorkflowPagination(document) {
  for (const path of ["/v1/incidents", "/v1/investigations"]) {
    const operation = document.paths[path].get;
    operation.parameters = [
      ...operation.parameters.filter(({ name }) => name !== "cursor" && name !== "limit"),
      { name: "cursor", in: "query", required: false, schema: { type: "string", format: "uuid" } },
      { name: "limit", in: "query", required: false, schema: { type: "integer", minimum: 1, maximum: 200, default: 50 } },
    ];
  }
}
