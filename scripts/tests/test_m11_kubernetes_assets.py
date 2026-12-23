# Copyright 2026 The RocketMQ Rust Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
GUARD = REPO_ROOT / "scripts" / "kubernetes_assets_guard.py"


class KubernetesAssetsGuardTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="m11-kubernetes-assets-")
        self.root = Path(self.temporary.name)
        shutil.copy2(REPO_ROOT / ".gitattributes", self.root / ".gitattributes")
        shutil.copytree(REPO_ROOT / "distribution", self.root / "distribution")
        (self.root / "docker").mkdir()
        shutil.copy2(REPO_ROOT / "docker" / "container-policy.json", self.root / "docker" / "container-policy.json")
        (self.root / "scripts").mkdir()
        shutil.copy2(
            REPO_ROOT / "scripts" / "kubernetes-assets-contract.ps1",
            self.root / "scripts" / "kubernetes-assets-contract.ps1",
        )
        shutil.copy2(
            REPO_ROOT / "scripts" / "kind-architecture-refactor-e2e.ps1",
            self.root / "scripts" / "kind-architecture-refactor-e2e.ps1",
        )
        (self.root / ".github" / "workflows").mkdir(parents=True)
        shutil.copy2(
            REPO_ROOT / ".github" / "workflows" / "kubernetes-assets-ci.yml",
            self.root / ".github" / "workflows" / "kubernetes-assets-ci.yml",
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def run_guard(self, expect_success: bool) -> subprocess.CompletedProcess[str]:
        result = subprocess.run(
            [sys.executable, str(GUARD), "--root", str(self.root)],
            check=False,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        if expect_success:
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("KUBERNETES_ASSETS_GUARD_OK", result.stdout)
        else:
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn("KUBERNETES_ASSETS_GUARD_ERROR", result.stderr)
        return result

    def mutate_text(self, relative: str, old: str, new: str, count: int = 1) -> None:
        path = self.root / relative
        source = path.read_text(encoding="utf-8")
        self.assertIn(old, source)
        path.write_text(source.replace(old, new, count), encoding="utf-8")

    def mutate_document_text(self, relative: str, kind: str, name: str, old: str, new: str) -> None:
        path = self.root / relative
        source = path.read_text(encoding="utf-8")
        marker = f"kind: {kind}\nmetadata:\n  name: {name}\n"
        start = source.index(marker)
        end = source.find("\n---", start)
        self.assertNotEqual(end, -1)
        document = source[start:end]
        self.assertIn(old, document)
        updated = document.replace(old, new, 1)
        path.write_text(source[:start] + updated + source[end:], encoding="utf-8")

    def test_repository_contract_passes(self) -> None:
        self.run_guard(expect_success=True)

    def test_workflow_action_pins_follow_container_policy(self) -> None:
        policy_path = self.root / "docker/container-policy.json"
        policy = json.loads(policy_path.read_text(encoding="utf-8"))
        workflow_path = self.root / ".github/workflows/kubernetes-assets-ci.yml"
        workflow = workflow_path.read_text(encoding="utf-8")
        for action in ("actions/checkout", "actions/upload-artifact"):
            old_sha = policy["workflow"]["actions"][action]
            new_sha = "a" * 40
            policy["workflow"]["actions"][action] = new_sha
            workflow = workflow.replace(f"{action}@{old_sha}", f"{action}@{new_sha}")
        policy_path.write_text(json.dumps(policy, indent=2), encoding="utf-8")
        workflow_path.write_text(workflow, encoding="utf-8")
        self.run_guard(expect_success=True)

    def test_workflow_action_pins_reject_mutable_or_mismatched_references(self) -> None:
        policy_path = self.root / "docker/container-policy.json"
        policy = json.loads(policy_path.read_text(encoding="utf-8"))
        workflow_path = self.root / ".github/workflows/kubernetes-assets-ci.yml"
        workflow = workflow_path.read_text(encoding="utf-8")
        for action in ("actions/checkout", "actions/upload-artifact"):
            for reference in ("v7", "0" * 40):
                with self.subTest(action=action, reference=reference):
                    sha = policy["workflow"]["actions"][action]
                    workflow_path.write_text(
                        workflow.replace(f"{action}@{sha}", f"{action}@{reference}"),
                        encoding="utf-8",
                    )
                    result = self.run_guard(expect_success=False)
                    self.assertIn(f"workflow action pin missing: {action}@{sha}", result.stderr)

        workflow_path.write_text(workflow, encoding="utf-8")
        for action in ("actions/checkout", "actions/upload-artifact"):
            with self.subTest(action=action, reference="matching mutable policy"):
                updated = json.loads(json.dumps(policy))
                sha = updated["workflow"]["actions"][action]
                updated["workflow"]["actions"][action] = "v7"
                policy_path.write_text(json.dumps(updated, indent=2), encoding="utf-8")
                workflow_path.write_text(
                    workflow.replace(f"{action}@{sha}", f"{action}@v7"), encoding="utf-8"
                )
                result = self.run_guard(expect_success=False)
                self.assertIn(f"container policy must pin {action} to a full SHA", result.stderr)

    def test_every_service_config_requires_its_file_otlp_endpoint(self) -> None:
        path = self.root / "distribution/kubernetes/base/manifest.yaml"
        source = path.read_text(encoding="utf-8")
        keys = (
            *(f"rocketmq-broker-{ordinal}.toml" for ordinal in range(3)),
            *(f"rocketmq-controller-{ordinal}.toml" for ordinal in range(3)),
            "namesrv.toml", "proxy.toml", "mcp.toml",
        )
        endpoint = '    endpoint = "http://otel-collector.observability.svc.cluster.local:4317"\n'
        for key in keys:
            with self.subTest(config=key):
                start = source.index(f"  {key}: |-\n")
                endpoint_start = source.index(endpoint, start)
                path.write_text(source[:endpoint_start] + source[endpoint_start + len(endpoint):], encoding="utf-8")
                result = self.run_guard(expect_success=False)
                self.assertIn(f"/{key} observability.otlp file settings drifted", result.stderr)

    def test_observability_file_settings_drift_is_rejected(self) -> None:
        path = self.root / "distribution/kubernetes/base/manifest.yaml"
        source = path.read_text(encoding="utf-8")
        cases = (
            ("metrics", '[observability.metrics]\n    exporter = "disable"', '[observability.metrics]\n    exporter = "otlp"'),
            ("traces", '[observability.traces]\n    exporter = "disable"', '[observability.traces]\n    exporter = "otlp"'),
            ("logs", '[observability.logs]\n    exporter = "disable"', '[observability.logs]\n    exporter = "otlp"'),
            ("otlp", 'protocol = "grpc"', 'protocol = "http/protobuf"'),
            ("prometheus", 'port = 5557', 'port = 5558'),
        )
        for section, old, new in cases:
            with self.subTest(section=section):
                path.write_text(source, encoding="utf-8")
                self.mutate_document_text(
                    "distribution/kubernetes/base/manifest.yaml", "ConfigMap", "rocketmq-namesrv-config", old, new
                )
                result = self.run_guard(expect_success=False)
                self.assertIn(f"namesrv.toml observability.{section} file settings drifted", result.stderr)

    def test_telemetry_environment_must_not_override_canonical_files(self) -> None:
        path = self.root / "distribution/kubernetes/base/manifest.yaml"
        source = path.read_text(encoding="utf-8")
        names = (
            "ROCKETMQ_METRICS_ENABLED", "ROCKETMQ_METRICS_EXPORTER",
            "ROCKETMQ_METRICS_BIND_ADDR", "ROCKETMQ_METRICS_PATH",
            "OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_PROTOCOL",
        )
        for name in names:
            with self.subTest(variable=name):
                path.write_text(source, encoding="utf-8")
                self.mutate_document_text(
                    "distribution/kubernetes/base/manifest.yaml", "StatefulSet", "rocketmq-broker",
                    "- {name: OTEL_SERVICE_NAME, value: rocketmq-broker}",
                    f'- {{name: "{name}", value: "unexpected-override"}}',
                )
                result = self.run_guard(expect_success=False)
                self.assertIn(f"must not override observability file settings with {name}", result.stderr)

    def test_required_otlp_network_policy_is_still_enforced(self) -> None:
        self.mutate_text(
            "distribution/kubernetes/base/manifest.yaml",
            "name: rocketmq-otel-egress",
            "name: unrelated-egress",
        )
        result = self.run_guard(expect_success=False)
        self.assertIn("NetworkPolicy set drifted", result.stderr)

    def test_nameserver_discovery_must_remain_opt_in_by_default(self) -> None:
        self.mutate_text(
            "distribution/helm/rocketmq-rust/values.yaml",
            "discovery:\n      enabled: false\n      mode: dns",
            "discovery:\n      enabled: true\n      mode: dns",
        )
        result = self.run_guard(expect_success=False)
        self.assertIn("discovery disabled", result.stderr)

    def test_nameserver_discovery_service_must_exclude_not_ready_pods(self) -> None:
        self.mutate_document_text(
            "distribution/kubernetes/base/manifest.yaml",
            "Service",
            "rocketmq-namesrv-discovery",
            "  publishNotReadyAddresses: false",
            "  publishNotReadyAddresses: true",
        )
        result = self.run_guard(expect_success=False)
        self.assertIn("NameServer discovery Service", result.stderr)

    def test_legacy_nameserver_headless_service_keeps_stable_identity_contract(self) -> None:
        self.mutate_document_text(
            "distribution/kubernetes/base/manifest.yaml",
            "Service",
            "rocketmq-namesrv-headless",
            "  publishNotReadyAddresses: true",
            "  publishNotReadyAddresses: false",
        )
        result = self.run_guard(expect_success=False)
        self.assertIn("legacy NameServer Service", result.stderr)

    def test_controller_quorum_drift_is_rejected(self) -> None:
        path = self.root / "distribution/kubernetes/deployment-policy.json"
        policy = json.loads(path.read_text(encoding="utf-8"))
        policy["services"]["controller"]["replicas"] = 2
        path.write_text(json.dumps(policy, indent=2), encoding="utf-8")
        result = self.run_guard(expect_success=False)
        self.assertIn("Controller", result.stderr)

    def test_controller_recovery_election_window_regression_is_rejected(self) -> None:
        self.mutate_text(
            "distribution/helm/rocketmq-rust/templates/configmaps.yaml",
            "electionTimeoutMs = 5000",
            "electionTimeoutMs = 1000",
        )
        result = self.run_guard(expect_success=False)
        self.assertIn("five-second Kubernetes recovery election window", result.stderr)

    def test_strict_controller_ha_durability_regression_is_rejected(self) -> None:
        self.mutate_text(
            "distribution/helm/rocketmq-rust/values-production-controller-ha.yaml",
            "flushDiskType: SYNC_FLUSH",
            "flushDiskType: ASYNC_FLUSH",
        )
        result = self.run_guard(expect_success=False)
        self.assertIn("durability contract", result.stderr)

    def test_controller_ordinal_config_path_regression_is_rejected(self) -> None:
        self.mutate_text(
            "distribution/kubernetes/base/manifest.yaml",
            "/etc/rocketmq/controller-config/$(POD_NAME).toml",
            "/etc/rocketmq/controller.toml",
        )
        result = self.run_guard(expect_success=False)
        self.assertIn("Controller ordinal config selection missing", result.stderr)

    def test_inline_secret_object_is_rejected(self) -> None:
        path = self.root / "distribution/kubernetes/base/manifest.yaml"
        with path.open("a", encoding="utf-8") as stream:
            stream.write("\n---\napiVersion: v1\nkind: Secret\nmetadata:\n  name: inline\nstringData:\n  token: unsafe\n")
        result = self.run_guard(expect_success=False)
        self.assertIn("kind: Secret", result.stderr)

    def test_mutable_image_tag_is_rejected(self) -> None:
        path = self.root / "distribution/kubernetes/base/manifest.yaml"
        with path.open("a", encoding="utf-8") as stream:
            stream.write("\n# forbidden regression\n# image: ghcr.io/mxsm/rocketmq-rust/broker:latest\n")
        result = self.run_guard(expect_success=False)
        self.assertIn(":latest", result.stderr)

    def test_tcp_readiness_probe_is_rejected(self) -> None:
        self.mutate_text(
            "distribution/helm/rocketmq-rust/templates/workloads.yaml",
            "          resources:\n",
            "          readinessProbe: {tcpSocket: {port: 10911}}\n          resources:\n",
        )
        result = self.run_guard(expect_success=False)
        self.assertIn("tcpSocket:", result.stderr)

    def test_capability_drop_weakening_is_rejected(self) -> None:
        self.mutate_text(
            "distribution/kubernetes/base/manifest.yaml",
            "            - ALL",
            "            - NET_ADMIN",
        )
        result = self.run_guard(expect_success=False)
        self.assertIn("missing security/topology contract - ALL", result.stderr)

    def test_missing_security_bootstrap_environment_is_rejected(self) -> None:
        expected_environment = (
            ("ROCKETMQ_SECURITY_PROFILE", "secure-enforced"),
            ("ROCKETMQ_SECURITY_TRUST_ANCHOR", "/var/run/secrets/rocketmq/ca.crt"),
            ("ROCKETMQ_SECURITY_TLS_CERT", "/var/run/secrets/rocketmq/tls.crt"),
            ("ROCKETMQ_SECURITY_TLS_KEY", "/var/run/secrets/rocketmq/tls.key"),
            ("ROCKETMQ_SECURITY_SECRET_PROVIDER", "mounted-files"),
            ("ROCKETMQ_SECURITY_ADMIN_IDENTITY", "/var/run/secrets/rocketmq/admin.identity"),
            ("ROCKETMQ_SECURITY_REQUEST_POLICY", "/var/run/secrets/rocketmq/request-policy.json"),
        )
        for name, value in expected_environment:
            self.mutate_text(
                "distribution/kubernetes/base/manifest.yaml",
                f'            - {{name: {name}, value: "{value}"}}\n',
                "",
            )
        result = self.run_guard(expect_success=False)
        for name, _ in expected_environment:
            self.assertIn(name, result.stderr)

    def test_secure_overlay_remote_tag_is_rejected(self) -> None:
        self.mutate_text(
            "distribution/kubernetes/overlays/secure/kustomization.yaml",
            "newTag: local",
            "newTag: latest",
        )
        result = self.run_guard(expect_success=False)
        self.assertIn("secure Kustomize overlay", result.stderr)

    def test_proxy_pvc_regression_is_rejected(self) -> None:
        path = self.root / "distribution/kubernetes/deployment-policy.json"
        policy = json.loads(path.read_text(encoding="utf-8"))
        policy["services"]["proxy"]["persistence"] = {
            "required": True,
            "size": "10Gi",
            "storage_class_required": True,
            "retention": "Retain",
        }
        path.write_text(json.dumps(policy, indent=2), encoding="utf-8")
        result = self.run_guard(expect_success=False)
        self.assertIn("stateless", result.stderr)

    def test_reserved_powershell_platform_variable_is_rejected(self) -> None:
        path = self.root / "scripts" / "kubernetes-assets-contract.ps1"
        source = path.read_text(encoding="utf-8")
        self.assertIn("$hostIsWindows", source)
        path.write_text(source.replace("$hostIsWindows", "$isWindows"), encoding="utf-8")
        result = self.run_guard(expect_success=False)
        self.assertIn("reserved $IsWindows", result.stderr)

    def test_embedded_maintenance_policy_must_use_lf_on_every_host(self) -> None:
        self.mutate_text(
            ".gitattributes",
            "distribution/helm/rocketmq-rust/files/maintenance-policy.json text eol=lf",
            "distribution/helm/rocketmq-rust/files/maintenance-policy.json text",
        )
        result = self.run_guard(expect_success=False)
        self.assertIn("canonical LF bytes", result.stderr)


if __name__ == "__main__":
    unittest.main()
