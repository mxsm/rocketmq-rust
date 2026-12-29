# Incident diagnosis response samples

The control plane and UI share `receipts.v1.json`. All timestamps and identifiers are synthetic. Each entry is an independent scenario.

| Key | Origin and purpose |
| --- | --- |
| synchronous | Axum JSON for the control plane's `DiagnosisResponse` and `DiagnosisRevision`. A 72 percent hypothesis has explicit counter-evidence E-1 (the UUID ending in 0001). There is no top-level status. |
| queued | Historical OpenAPI `DiagnosisDispatch` and UI mock shape. This is a compatibility example, never a capture of a running service. |
| inconclusive | The rule engine cannot reach a verdict. |
| partial | A required consumer lag observation is missing. |
| confirmed | A projected model-backed revision and selected readiness fields. A monitoring status alone does not prove confirmation. Match the binding to the revision first. |
| forbidden | Redacted HTTP 403 error body with only the random correlation ID normalized. |
| unknownVersion | A negative example created by changing only the synchronous response version. |

Run `cargo test --locked -p rocketmq-sre-control-plane --lib orchestrator::service::receipts` from the SRE workspace and `npm run test -- --run src/api/openapiContract.test.ts` from the UI. Review wire changes before updating the shared samples. Preserve old versions needed by clients.
