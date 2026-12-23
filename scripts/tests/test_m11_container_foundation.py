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

import base64
import copy
import importlib.util
import json
import shutil
import subprocess
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def load_guard():
    path = ROOT / "scripts" / "container_image_guard.py"
    spec = importlib.util.spec_from_file_location("container_image_guard", path)
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load container_image_guard.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


GUARD = load_guard()


class ContainerFoundationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.policy = GUARD.load_policy()
        cls.dockerfile = (ROOT / cls.policy["foundation_dockerfile"]).read_text(encoding="utf-8")
        cls.workflow = (ROOT / cls.policy["workflow"]["path"]).read_text(encoding="utf-8")
        cls.supply_script = (ROOT / "scripts" / "container-supply-chain.ps1").read_text(encoding="utf-8")
        cls.service_script = (ROOT / cls.policy["service_contract_script"]).read_text(encoding="utf-8")
        cls.publication_workflow = (ROOT / cls.policy["publication"]["workflow"]).read_text(encoding="utf-8")
        cls.dockerignore = (ROOT / ".dockerignore").read_text(encoding="utf-8")
        cls.smoke_configs = {
            path.name: path.read_text(encoding="utf-8")
            for path in (ROOT / cls.policy["smoke_config_directory"]).glob("*.toml")
        }
        cls.signal_sources = {
            name: (ROOT / path).read_text(encoding="utf-8")
            for name, path in cls.policy["signal_sources"].items()
        }
        cls.dockerfiles = GUARD.repository_dockerfiles()

    def audit(
        self,
        *,
        policy=None,
        dockerfile=None,
        workflow=None,
        supply_script=None,
        service_script=None,
        signal_sources=None,
        dockerfiles=None,
        dockerignore=None,
        smoke_configs=None,
        publication_workflow=None,
    ):
        return GUARD.audit_foundation(
            policy or self.policy,
            dockerfile if dockerfile is not None else self.dockerfile,
            workflow if workflow is not None else self.workflow,
            supply_script if supply_script is not None else self.supply_script,
            dockerfiles if dockerfiles is not None else self.dockerfiles,
            service_script if service_script is not None else self.service_script,
            signal_sources if signal_sources is not None else self.signal_sources,
            dockerignore if dockerignore is not None else self.dockerignore,
            smoke_configs if smoke_configs is not None else self.smoke_configs,
            publication_workflow if publication_workflow is not None else self.publication_workflow,
        )

    def test_repository_foundation_contract_passes(self) -> None:
        self.assertEqual([], self.audit())
        result = subprocess.run(
            [sys.executable, str(ROOT / "scripts" / "container_image_guard.py")],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("CONTAINER_IMAGE_GUARD_OK", result.stdout)

    def test_mutable_base_or_root_identity_is_rejected(self) -> None:
        mutable = self.dockerfile.replace(
            self.policy["base_images"]["runtime"]["reference"],
            "docker.io/library/debian:latest",
        )
        findings = self.audit(dockerfile=mutable)
        self.assertTrue(any("ARG RUNTIME_IMAGE=" in finding for finding in findings))
        self.assertTrue(any("mutable latest" in finding for finding in findings))

        root = self.dockerfile.replace("USER 10001:10001", "USER 0:0")
        self.assertTrue(any("USER 10001:10001" in finding for finding in self.audit(dockerfile=root)))

    def test_cross_revision_service_target_cache_is_rejected(self) -> None:
        revision_scoped = (
            "--mount=type=cache,id=rocketmq-service-target-${SOURCE_REVISION},"
            "target=/workspace/target,sharing=locked"
        )
        shared = "--mount=type=cache,target=/workspace/target,sharing=locked"
        dockerfile = self.dockerfile.replace(revision_scoped, shared, 1)
        findings = self.audit(dockerfile=dockerfile)
        self.assertTrue(any("isolated by the full source revision" in finding for finding in findings))
        self.assertTrue(any("unscoped Cargo target cache" in finding for finding in findings))

    def test_unpinned_action_or_weakened_scanner_is_rejected(self) -> None:
        checkout_sha = self.policy["workflow"]["actions"]["actions/checkout"]
        workflow = self.workflow.replace(
            f"actions/checkout@{checkout_sha}",
            "actions/checkout@v7",
        )
        self.assertTrue(any("actions/checkout" in finding for finding in self.audit(workflow=workflow)))

        cosign_sha = self.policy["workflow"]["actions"]["sigstore/cosign-installer"]
        for field, source in (
            ("workflow", self.workflow),
            ("publication_workflow", self.publication_workflow),
        ):
            with self.subTest(workflow=field):
                unpinned = source.replace(
                    f"sigstore/cosign-installer@{cosign_sha}",
                    "sigstore/cosign-installer@v4.1.3",
                )
                self.assertTrue(
                    any("sigstore/cosign-installer" in finding for finding in self.audit(**{field: unpinned}))
                )

        weakened = self.supply_script.replace("--severity", "--ignore-unfixed --severity", 1)
        self.assertTrue(any("must not ignore unfixed" in finding for finding in self.audit(supply_script=weakened)))

        premature_exit = self.supply_script.replace("--exit-code 0", "--exit-code 1", 1)
        self.assertTrue(any("--exit-code 0" in finding for finding in self.audit(supply_script=premature_exit)))

    def test_partial_scan_evidence_upload_is_required(self) -> None:
        workflow = self.workflow.replace("if: always()", "if: success()", 1)
        findings = self.audit(workflow=workflow)
        self.assertTrue(any("if: always()" in finding for finding in findings))

    def test_publication_requires_immutable_signed_digest_outputs(self) -> None:
        release_publish = self.publication_workflow.replace(
            "  workflow_dispatch:", "  release:\n    types: [published]\n  workflow_dispatch:", 1,
        )
        self.assertTrue(any("must be manual" in finding
                            for finding in self.audit(publication_workflow=release_publish)))
        pull_request_publish = self.publication_workflow.replace(
            "  workflow_dispatch:",
            "  pull_request:\n  workflow_dispatch:",
            1,
        )
        self.assertTrue(
            any(
                "must never run for pull requests" in finding
                for finding in self.audit(publication_workflow=pull_request_publish)
            )
        )

        unsigned = self.publication_workflow.replace("cosign sign --yes", "cosign skipped", 1)
        self.assertTrue(
            any(
                "cosign sign --yes" in finding
                for finding in self.audit(publication_workflow=unsigned)
            )
        )

        mutable = self.publication_workflow.replace(
            'staging_ref="${repository}:${staging_tag}"',
            'staging_ref="${repository}:latest"',
            1,
        )
        self.assertTrue(
            any("mutable tag: :latest" in finding for finding in self.audit(publication_workflow=mutable))
        )

    def test_publication_rejects_untrusted_manual_source_refs(self) -> None:
        direct_checkout = self.publication_workflow.replace(
            "ref: refs/heads/main",
            "ref: ${{ inputs.source_ref }}",
            1,
        )
        findings = self.audit(publication_workflow=direct_checkout)
        self.assertTrue(any("source trust boundary" in finding for finding in findings))
        self.assertTrue(any("must never flow directly" in finding for finding in findings))

        arbitrary_commit = self.publication_workflow.replace(
            '[[ ! "$REQUESTED_SOURCE_REF" =~ ^[0-9a-f]{40}$ ]]',
            '[[ -z "$REQUESTED_SOURCE_REF" ]]',
            1,
        )
        self.assertTrue(
            any(
                "source trust boundary" in finding
                for finding in self.audit(publication_workflow=arbitrary_commit)
            )
        )

        untrusted_history = self.publication_workflow.replace(
            'git merge-base --is-ancestor "$source_commit" "$trusted_main"',
            "true # ancestry check removed",
            1,
        )
        self.assertTrue(
            any(
                "source trust boundary" in finding
                for finding in self.audit(publication_workflow=untrusted_history)
            )
        )

    def test_publication_retains_digest_bound_supply_chain_evidence(self) -> None:
        no_remote_sbom = self.publication_workflow.replace(
            '"registry:$digest_ref"',
            '"docker:$digest_ref"',
            1,
        )
        self.assertTrue(
            any(
                "evidence boundary" in finding
                for finding in self.audit(publication_workflow=no_remote_sbom)
            )
        )

        no_attestation_bundle = self.publication_workflow.replace(
            '--bundle "$attestation_bundle"',
            "--no-upload",
            1,
        )
        self.assertTrue(
            any(
                "evidence boundary" in finding
                for finding in self.audit(publication_workflow=no_attestation_bundle)
            )
        )

        unbound_manifest = self.publication_workflow.replace(
            "digest_reference: $digest_reference",
            "repository: $repository",
            1,
        )
        self.assertTrue(
            any(
                "evidence boundary" in finding
                for finding in self.audit(publication_workflow=unbound_manifest)
            )
        )

    def test_publication_qualifies_staging_before_global_idempotent_promotion(self) -> None:
        per_candidate_concurrency = self.publication_workflow.replace(
            "group: service-image-publish",
            "group: service-image-publish-${{ inputs.source_ref }}",
            1,
        )
        findings = self.audit(publication_workflow=per_candidate_concurrency)
        self.assertTrue(any("must be global" in finding for finding in findings))

        direct_immutable_push = self.publication_workflow.replace(
            '--tag "$staging_ref"',
            '--tag "${repository}:${IMMUTABLE_TAG}"',
            1,
        )
        findings = self.audit(publication_workflow=direct_immutable_push)
        self.assertTrue(any("must not build directly" in finding for finding in findings))

        rewritten_manifest = self.publication_workflow.replace(
            "imagetools create --prefer-index=false",
            "imagetools create --prefer-index=true",
            1,
        )
        self.assertTrue(
            any(
                "evidence boundary" in finding
                for finding in self.audit(publication_workflow=rewritten_manifest)
            )
        )

        no_readback = self.publication_workflow.replace(
            'docker buildx imagetools inspect --raw "$immutable_ref" > "$promoted_manifest"',
            'cp "$preflight_raw" "$promoted_manifest"',
            1,
        )
        self.assertTrue(
            any("evidence boundary" in finding for finding in self.audit(publication_workflow=no_readback))
        )

    def test_publication_verifies_annotations_and_exact_dsse_statement(self) -> None:
        annotation_not_required = self.publication_workflow.replace(
            '-a "org.opencontainers.image.revision=$SOURCE_COMMIT"',
            "# revision annotation removed",
            1,
        )
        self.assertTrue(
            any(
                "must require annotation" in finding
                for finding in self.audit(publication_workflow=annotation_not_required)
            )
        )

        loose_predicate_match = self.publication_workflow.replace(
            'json_exact_equal(statement.get("predicate"), expected_predicate)',
            "True",
            1,
        )
        self.assertTrue(
            any(
                "evidence boundary" in finding
                for finding in self.audit(publication_workflow=loose_predicate_match)
            )
        )

        no_matched_statement = self.publication_workflow.replace(
            "matched_statement_sha256",
            "unchecked_statement_sha256",
        )
        self.assertTrue(
            any(
                "evidence boundary" in finding
                for finding in self.audit(publication_workflow=no_matched_statement)
            )
        )

    def test_publication_dsse_matcher_requires_exact_verified_statement(self) -> None:
        lines = self.publication_workflow.splitlines()
        marker = next(
            index for index, line in enumerate(lines) if '"$matched_statement" <<\'PY\'' in line
        )
        end = next(index for index in range(marker + 1, len(lines)) if lines[index] == "          PY")
        matcher = "\n".join(line[10:] for line in lines[marker + 1 : end]) + "\n"

        digest = "sha256:" + "a" * 64
        repository = "ghcr.io/mxsm/rocketmq-rust/broker"
        predicate_type = "https://github.com/mxsm/rocketmq-rust/attestations/service-image-evidence/v1"
        predicate = {
            "schema_version": 1,
            "source_commit": "b" * 40,
            "service": "broker",
            "image": {"digest": digest},
        }
        unrelated = {
            "_type": "https://in-toto.io/Statement/v1",
            "subject": [{"name": repository, "digest": {"sha256": "c" * 64}}],
            "predicateType": predicate_type,
            "predicate": predicate,
        }
        matching = {
            "_type": "https://in-toto.io/Statement/v1",
            "subject": [{"name": repository, "digest": {"sha256": "a" * 64}}],
            "predicateType": predicate_type,
            "predicate": predicate,
        }

        def envelope(statement: dict) -> str:
            payload = base64.b64encode(json.dumps(statement).encode()).decode()
            return json.dumps({"payload": payload, "payloadType": "application/vnd.in-toto+json"})

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            verification = root / "verification.jsonl"
            predicate_path = root / "predicate.json"
            matched_path = root / "matched.json"
            verification.write_text(
                envelope(unrelated) + "\n" + envelope(matching) + "\n",
                encoding="utf-8",
            )
            predicate_path.write_text(json.dumps(predicate), encoding="utf-8")
            result = subprocess.run(
                [
                    sys.executable,
                    "-",
                    str(verification),
                    str(predicate_path),
                    digest,
                    predicate_type,
                    repository,
                    str(matched_path),
                ],
                input=matcher,
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(matching, json.loads(matched_path.read_text(encoding="utf-8")))

            for statement_type in (
                "https://in-toto.io/Statement/v0.1",
                "https://in-toto.io/Statement/v1",
            ):
                with self.subTest(statement_type=statement_type):
                    supported = {**matching, "_type": statement_type}
                    verification.write_text(envelope(supported) + "\n", encoding="utf-8")
                    matched_path.unlink()
                    result = subprocess.run(
                        [
                            sys.executable,
                            "-",
                            str(verification),
                            str(predicate_path),
                            digest,
                            predicate_type,
                            repository,
                            str(matched_path),
                        ],
                        input=matcher,
                        text=True,
                        capture_output=True,
                        check=False,
                    )
                    self.assertEqual(0, result.returncode, result.stderr)
                    self.assertEqual(supported, json.loads(matched_path.read_text(encoding="utf-8")))

            predicate_path.write_text(json.dumps({**predicate, "service": "namesrv"}), encoding="utf-8")
            rejected_path = root / "rejected.json"
            rejected = subprocess.run(
                [
                    sys.executable,
                    "-",
                    str(verification),
                    str(predicate_path),
                    digest,
                    predicate_type,
                    repository,
                    str(rejected_path),
                ],
                input=matcher,
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertNotEqual(0, rejected.returncode)
            self.assertFalse(rejected_path.exists())
            predicate_path.write_text(json.dumps(predicate), encoding="utf-8")

            for label, statement, payload_type in (
                (
                    "wrong-statement-type",
                    {**matching, "_type": "https://in-toto.io/Statement/v2"},
                    "application/vnd.in-toto+json",
                ),
                (
                    "duplicate-subject",
                    {**matching, "subject": matching["subject"] * 2},
                    "application/vnd.in-toto+json",
                ),
                (
                    "wrong-subject-name",
                    {
                        **matching,
                        "subject": [
                            {"name": "broker", "digest": {"sha256": "a" * 64}}
                        ],
                    },
                    "application/vnd.in-toto+json",
                ),
                (
                    "extra-statement-field",
                    {**matching, "extra": "untrusted"},
                    "application/vnd.in-toto+json",
                ),
                ("wrong-payload-type", matching, "application/json"),
            ):
                with self.subTest(label=label):
                    payload = base64.b64encode(json.dumps(statement).encode()).decode()
                    verification.write_text(
                        json.dumps({"payload": payload, "payloadType": payload_type})
                        + "\n",
                        encoding="utf-8",
                    )
                    rejected_path.unlink(missing_ok=True)
                    rejected = subprocess.run(
                        [
                            sys.executable,
                            "-",
                            str(verification),
                            str(predicate_path),
                            digest,
                            predicate_type,
                            repository,
                            str(rejected_path),
                        ],
                        input=matcher,
                        text=True,
                        capture_output=True,
                        check=False,
                    )
                    self.assertNotEqual(0, rejected.returncode)
                    self.assertFalse(rejected_path.exists())

    def test_publication_isolates_scanners_and_never_uploads_partial_pass(self) -> None:
        implicit_scanner_config = self.publication_workflow.replace('--config "$scan_config"', "", 1)
        self.assertTrue(
            any(
                "explicit empty configuration" in finding
                for finding in self.audit(publication_workflow=implicit_scanner_config)
            )
        )

        always_upload = self.publication_workflow.replace("if: success()", "if: always()", 1)
        self.assertTrue(
            any(
                "only upload on success" in finding
                for finding in self.audit(publication_workflow=always_upload)
            )
        )

        non_atomic_manifest = self.publication_workflow.replace(
            'mv "$manifest_tmp" "$pass_manifest"',
            'cp "$manifest_tmp" "$pass_manifest"',
            1,
        )
        self.assertTrue(
            any(
                "evidence boundary" in finding
                for finding in self.audit(publication_workflow=non_atomic_manifest)
            )
        )

        no_error_cleanup = self.publication_workflow.replace(
            "trap cleanup_pass_manifests ERR",
            "# ERR cleanup removed",
            1,
        )
        self.assertTrue(
            any(
                "evidence boundary" in finding
                for finding in self.audit(publication_workflow=no_error_cleanup)
            )
        )

    def test_publication_rejects_untyped_or_uninitialized_scanner_config(self) -> None:
        for original, replacement in (
            ('--config "$scan_config"', "--config /dev/null"),
            ('scan_config="$scan_workdir/scanners.yaml"', 'scan_config="$scan_workdir/scanners"'),
            ("printf '{}\\n' > \"$scan_config\"", ""),
        ):
            with self.subTest(original=original):
                workflow = self.publication_workflow.replace(original, replacement, 1)
                findings = self.audit(publication_workflow=workflow)
                self.assertTrue(any("explicit empty configuration in a YAML file" in finding for finding in findings))

    def test_publication_version_tag_requires_the_exact_tagged_commit(self) -> None:
        lines = self.publication_workflow.splitlines()
        marker = next(index for index, line in enumerate(lines) if 'version_tag="$(python - ' in line)
        end = next(index for index in range(marker + 1, len(lines)) if lines[index].strip() == "PY")
        resolver = "\n".join(line[10:] for line in lines[marker + 1:end])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)

            def git(*arguments):
                return subprocess.run(["git", *arguments], cwd=root, capture_output=True, text=True, check=True).stdout.strip()

            def resolve(commit, version="1.0.0"):
                return subprocess.run(
                    [sys.executable, "-", commit, version], input=resolver,
                    cwd=root, capture_output=True, text=True, check=True,
                ).stdout.strip()

            git("init", "--quiet")
            git("-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                "commit", "--quiet", "--allow-empty", "--no-gpg-sign", "-m", "release source")
            release_commit = git("rev-parse", "HEAD")
            self.assertEqual("", resolve(release_commit))
            git("tag", "v1.0.0")
            self.assertEqual("1.0.0", resolve(release_commit))
            self.assertEqual("", resolve(release_commit, "0.9.0"))
            git("-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                "commit", "--quiet", "--allow-empty", "--no-gpg-sign", "-m", "later main commit")
            self.assertEqual("", resolve(git("rev-parse", "HEAD")))

        unchecked_source = self.publication_workflow.replace(
            "tagged.returncode == 0 and tagged.stdout.strip() == commit", "tagged.returncode == 0", 1,
        )
        self.assertTrue(any("version tags must match" in finding for finding in self.audit(publication_workflow=unchecked_source)))

    def test_publication_manifest_is_bundle_compatible_and_hashes_raw_artifacts(self) -> None:
        wrong_category = self.publication_workflow.replace(
            'category: "five_image_supply_chain"',
            'category: "container_images"',
        )
        self.assertTrue(
            any(
                "evidence boundary" in finding
                for finding in self.audit(publication_workflow=wrong_category)
            )
        )

        no_artifact_hashes = self.publication_workflow.replace(
            "{path: $path, sha256: $sha256}",
            "{path: $path}",
            1,
        )
        self.assertTrue(
            any(
                "evidence boundary" in finding
                for finding in self.audit(publication_workflow=no_artifact_hashes)
            )
        )

    def test_unregistered_dockerfile_or_restored_legacy_exception_is_rejected(self) -> None:
        dockerfiles = set(self.dockerfiles)
        dockerfiles.add("docker/Dockerfile.unreviewed")
        self.assertTrue(any("unregistered Dockerfile" in finding for finding in self.audit(dockerfiles=dockerfiles)))

        policy = copy.deepcopy(self.policy)
        policy["compatibility_exceptions"].append(
            {
                "path": "docker/Dockerfile",
                "expires_at": "M11-12",
                "reason": "restore combined image",
            }
        )
        findings = self.audit(policy=policy, dockerfiles=dockerfiles | {"docker/Dockerfile"})
        self.assertTrue(any("retire all legacy" in finding for finding in findings))

    def test_explicit_cargo_test_targets_must_remain_in_build_context(self) -> None:
        for exclusion in ("tests/", "**/tests/"):
            with self.subTest(exclusion=exclusion):
                dockerignore = f"{self.dockerignore.rstrip()}\n{exclusion}\n"
                findings = self.audit(dockerignore=dockerignore)
                self.assertTrue(any("explicit Cargo test targets" in finding for finding in findings))

    def test_smoke_configs_must_parse_and_retain_controller_peer(self) -> None:
        duplicate_peer = dict(self.smoke_configs)
        duplicate_peer["controller.toml"] = duplicate_peer["controller.toml"].replace(
            "controllerPeers = []",
            "raftPeers = []\ncontrollerPeers = []",
            1,
        )
        findings = self.audit(smoke_configs=duplicate_peer)
        self.assertTrue(any("invalid TOML" in finding for finding in findings))

        missing_peer = dict(self.smoke_configs)
        missing_peer["controller.toml"] = missing_peer["controller.toml"].replace(
            '[[raftPeers]]\nid = 1\naddr = "127.0.0.1:60110"',
            "raftPeers = []",
            1,
        )
        findings = self.audit(smoke_configs=missing_peer)
        self.assertTrue(any("single-node Raft peer" in finding for finding in findings))

    def test_smoke_dependencies_must_use_the_isolated_namesrv_alias(self) -> None:
        for config_name in ("broker.toml", "proxy.toml", "mcp.toml"):
            with self.subTest(config=config_name):
                loopback = dict(self.smoke_configs)
                loopback[config_name] = loopback[config_name].replace(
                    'rocketmq-namesrv:9876',
                    '127.0.0.1:9876',
                    1,
                )
                findings = self.audit(smoke_configs=loopback)
                self.assertTrue(
                    any(
                        config_name in finding and "NameServer alias" in finding
                        for finding in findings
                    )
                )

        policy = copy.deepcopy(self.policy)
        policy["smoke_network"]["dependency_chain"].remove("broker")
        self.assertTrue(any("smoke network contract" in finding for finding in self.audit(policy=policy)))

    def test_broker_smoke_network_addresses_must_be_reachable(self) -> None:
        cases = (
            ('brokerIp1 = "rocketmq-broker"', 'brokerIp1 = "127.0.0.1"', "advertise the isolated smoke Broker alias"),
            ('bindAddress = "0.0.0.0"', 'bindAddress = "127.0.0.1"', "listen on the container network interface"),
        )
        for original, replacement, expected in cases:
            with self.subTest(field=original):
                invalid = dict(self.smoke_configs)
                self.assertIn(original, invalid["broker.toml"])
                invalid["broker.toml"] = invalid["broker.toml"].replace(original, replacement, 1)
                self.assertTrue(any(expected in finding for finding in self.audit(smoke_configs=invalid)))

        missing_alias = self.service_script.replace("broker = $policy.smoke_network.broker_alias", 'broker = ""', 1)
        self.assertTrue(any("broker_alias" in finding for finding in self.audit(service_script=missing_alias)))
        policy = copy.deepcopy(self.policy)
        policy["smoke_network"].pop("broker_alias")
        self.assertTrue(any("smoke network contract" in finding for finding in self.audit(policy=policy)))

    def test_helper_smoke_config_uses_loopback_and_preserves_bridge_fixtures(self) -> None:
        powershell = shutil.which("pwsh") or shutil.which("powershell")
        self.assertIsNotNone(powershell, "PowerShell is required to validate container scripts")
        harness = r"""
param([string]$ScriptPath, [string]$PolicyPath, [string]$SourcePath, [string]$DestinationPath)
$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest
$tokens = $null
$parseErrors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile(
    $ScriptPath, [ref]$tokens, [ref]$parseErrors
)
if ($parseErrors.Count -ne 0) {
    throw "failed to parse service image script: $($parseErrors[0].Message)"
}
$definition = $ast.Find({
    param($node)
    $node -is [System.Management.Automation.Language.FunctionDefinitionAst] -and
        $node.Name -eq "Initialize-HelperSmokeConfig"
}, $true)
if ($null -eq $definition) {
    throw "missing helper configuration generator"
}
Invoke-Expression $definition.Extent.Text
$policy = Get-Content -Raw -LiteralPath $PolicyPath | ConvertFrom-Json
Initialize-HelperSmokeConfig -SourcePath $SourcePath -DestinationPath $DestinationPath -SmokeNetwork $policy.smoke_network
"""
        with tempfile.TemporaryDirectory() as directory:
            temporary = Path(directory)
            source_path = temporary / "bridge"
            source_path.mkdir()
            destination_path = temporary / "helper"
            for name, source in self.smoke_configs.items():
                (source_path / name).write_text(source, encoding="utf-8")
            harness_path = temporary / "helper-config-harness.ps1"
            harness_path.write_text(harness, encoding="utf-8")
            result = subprocess.run(
                [
                    powershell, "-NoProfile", "-File", str(harness_path),
                    str(ROOT / "scripts" / "service-image-contract.ps1"),
                    str(ROOT / "docker" / "container-policy.json"),
                    str(source_path), str(destination_path),
                ],
                cwd=ROOT,
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=False,
            )
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(set(self.smoke_configs), {path.name for path in destination_path.iterdir()})
            for name, source in self.smoke_configs.items():
                with self.subTest(config=name):
                    self.assertEqual(source, (source_path / name).read_text(encoding="utf-8"))
                    expected = tomllib.loads(source)
                    address = f"127.0.0.1:{self.policy['smoke_network']['namesrv_port']}"
                    if name == "broker.toml":
                        expected["broker"]["namesrvAddr"] = address
                        expected["broker"]["brokerIp1"] = "127.0.0.1"
                        expected["broker"]["brokerServerConfig"]["bindAddress"] = "127.0.0.1"
                    elif name == "proxy.toml":
                        expected["cluster"]["namesrvAddr"] = address
                    elif name == "mcp.toml":
                        expected["clusters"][0]["namesrv_addr"] = address
                    actual = tomllib.loads((destination_path / name).read_text(encoding="utf-8"))
                    self.assertEqual(expected, actual)

    def test_proxy_smoke_cluster_names_must_match_broker_identity(self) -> None:
        fields = (
            ("broker.toml", "brokerClusterName"),
            ("proxy.toml", "brokerClusterName"),
            ("proxy.toml", "clusterName"),
        )
        for config_name, field in fields:
            with self.subTest(config=config_name, field=field):
                mismatched = dict(self.smoke_configs)
                original = f'{field} = "ContainerSmoke"'
                self.assertIn(original, mismatched[config_name])
                mismatched[config_name] = mismatched[config_name].replace(
                    original, f'{field} = "DefaultCluster"', 1
                )
                self.assertIn(
                    "Proxy smoke cluster and auth cluster names must match the Broker identity",
                    self.audit(smoke_configs=mismatched),
                )

        renamed = {
            name: source.replace('"ContainerSmoke"', '"RenamedSmokeCluster"')
            for name, source in self.smoke_configs.items()
        }
        self.assertEqual([], self.audit(smoke_configs=renamed))

    def test_smoke_cluster_names_must_be_explicit_non_blank_strings(self) -> None:
        fields = (
            ("broker.toml", "brokerClusterName", "broker.brokerIdentity.brokerClusterName"),
            ("proxy.toml", "brokerClusterName", "cluster.brokerClusterName"),
            ("proxy.toml", "clusterName", "auth.clusterName"),
        )
        for config_name, field, field_path in fields:
            for value in (None, '""', '"   "', "123"):
                with self.subTest(config=config_name, field=field, value=value):
                    invalid = dict(self.smoke_configs)
                    original = f'{field} = "ContainerSmoke"'
                    self.assertIn(original, invalid[config_name])
                    replacement = "" if value is None else f"{field} = {value}"
                    invalid[config_name] = invalid[config_name].replace(original, replacement, 1)
                    self.assertIn(
                        f"service smoke config must declare a non-blank cluster name: {config_name} {field_path}",
                        self.audit(smoke_configs=invalid),
                    )

    def test_missing_read_only_or_signature_verification_is_rejected(self) -> None:
        no_read_only = self.supply_script.replace("--read-only", "--read-write", 1)
        self.assertTrue(any("--read-only" in finding for finding in self.audit(supply_script=no_read_only)))

        no_verify = self.supply_script.replace("verify-blob", "verify-disabled", 1)
        self.assertTrue(any("verify-blob" in finding for finding in self.audit(supply_script=no_verify)))

    def test_weakened_policy_or_package_snapshot_is_rejected(self) -> None:
        policy = copy.deepcopy(self.policy)
        policy["supply_chain"]["critical_vulnerability_policy"]["maximum_findings"] = 1
        self.assertTrue(any("vulnerability policy" in finding for finding in self.audit(policy=policy)))

        policy = copy.deepcopy(self.policy)
        policy["supply_chain"]["signature"]["published_digest_pattern"] = ".*"
        self.assertTrue(any("GHCR service digest" in finding for finding in self.audit(policy=policy)))

        policy = copy.deepcopy(self.policy)
        policy["runtime"]["stop_grace_period_seconds"] = policy["runtime"]["shutdown_timeout_seconds"]
        self.assertTrue(any("must exceed" in finding for finding in self.audit(policy=policy)))

        policy = copy.deepcopy(self.policy)
        policy["build"]["runtime_base_packages"].remove("libssl3t64")
        self.assertTrue(any("pinned-base package" in finding for finding in self.audit(policy=policy)))

        mutable_runtime_install = self.dockerfile.replace(
            "groupadd --gid 10001 rocketmq",
            "apt-get install -y curl\ngroupadd --gid 10001 rocketmq",
            1,
        )
        self.assertTrue(
            any(
                "must not resolve mutable packages" in finding
                for finding in self.audit(dockerfile=mutable_runtime_install)
            )
        )

        missing_protobuf_definitions = self.dockerfile.replace("    libprotobuf-dev \\\n", "", 1)
        self.assertTrue(
            any(
                "libprotobuf-dev" in finding
                for finding in self.audit(dockerfile=missing_protobuf_definitions)
            )
        )
        missing_protobuf_preflight = self.dockerfile.replace(
            "test -f /usr/include/google/protobuf/duration.proto",
            "true",
            1,
        )
        self.assertTrue(
            any(
                "duration.proto" in finding
                for finding in self.audit(dockerfile=missing_protobuf_preflight)
            )
        )

        no_https_handoff = self.dockerfile.replace(
            "sed -i 's#URIs: http://#URIs: https://#'",
            "sed -i 's#URIs: http://#URIs: http://#'",
            1,
        )
        self.assertTrue(any("switch snapshot transport" in finding for finding in self.audit(dockerfile=no_https_handoff)))

    def test_missing_service_target_or_wrong_binary_owner_is_rejected(self) -> None:
        missing_target = self.dockerfile.replace("FROM service-runtime AS proxy", "FROM service-runtime AS removed-proxy")
        self.assertTrue(any("independent target: proxy" in finding for finding in self.audit(dockerfile=missing_target)))

        wrong_owner = self.dockerfile.replace(
            "/opt/rocketmq-binaries/rocketmq-controller-rust /usr/local/bin/rocketmq-controller-rust",
            "/opt/rocketmq-binaries/rocketmq-broker-rust /usr/local/bin/rocketmq-controller-rust",
            1,
        )
        self.assertTrue(any("controller image target missing" in finding for finding in self.audit(dockerfile=wrong_owner)))

    def test_service_build_owners_accept_shell_assignments_and_indentation(self) -> None:
        command = "cargo build --locked --release --package rocketmq-broker --bin rocketmq-broker-rust"
        for prefix in (
            "",
            "        ",
            'RUSTFLAGS="-Cprofile-use=/tmp/pgo data" ',
            "    CARGO_INCREMENTAL=0 RUSTFLAGS='-Cprofile-generate=/tmp/raw data' ",
        ):
            with self.subTest(prefix=prefix):
                self.assertEqual(
                    {("rocketmq-broker", "rocketmq-broker-rust")},
                    GUARD.cargo_build_owners(prefix + command),
                )

    def test_service_build_owners_reject_comments_strings_and_incomplete_commands(self) -> None:
        command = "cargo build --package rocketmq-broker --bin rocketmq-broker-rust"
        for source in (
            "# " + command,
            'echo "' + command + '"',
            'RUSTFLAGS="unterminated ' + command,
            "cargo build --package rocketmq-broker",
            "cargo build --bin rocketmq-broker-rust",
        ):
            with self.subTest(source=source):
                self.assertEqual(set(), GUARD.cargo_build_owners(source))

    def test_wrong_cargo_package_or_binary_owner_is_rejected(self) -> None:
        for old, replacement in (
            ("--package rocketmq-broker", "--package unrelated"),
            ("--bin rocketmq-broker-rust", "--bin unrelated"),
        ):
            with self.subTest(argument=old):
                self.assertIn(old, self.dockerfile)
                self.assertIn(
                    "service builder missing owner pair: rocketmq-broker/rocketmq-broker-rust",
                    self.audit(dockerfile=self.dockerfile.replace(old, replacement)),
                )

    def test_shell_dispatch_or_secret_command_is_rejected(self) -> None:
        shell_entrypoint = self.dockerfile.replace(
            'ENTRYPOINT ["/usr/local/bin/rocketmq-broker-rust"]',
            'ENTRYPOINT ["/bin/sh", "-c", "rocketmq-start"]',
            1,
        )
        findings = self.audit(dockerfile=shell_entrypoint)
        self.assertTrue(any("direct binary entrypoint" in finding for finding in findings))

        secret_command = self.dockerfile.replace(
            'CMD ["--config", "/etc/rocketmq/mcp.toml", "--transport", "stdio"]',
            'CMD ["--config", "/etc/rocketmq/mcp.toml", "--token", "inline-secret"]',
            1,
        )
        findings = self.audit(dockerfile=secret_command)
        self.assertTrue(any("secret arguments" in finding for finding in findings))

    def test_mcp_stdio_without_lifecycle_is_rejected(self) -> None:
        lifecycle_call = "transport::stdio::serve_with_lifecycle(app, lifecycle).await"
        signal_sources = dict(self.signal_sources)
        self.assertIn(lifecycle_call, signal_sources["mcp_stdio"])
        signal_sources["mcp_stdio"] = signal_sources["mcp_stdio"].replace(
            lifecycle_call,
            "transport::stdio::serve(app).await",
            1,
        )
        self.assertEqual(
            ["mcp_stdio entrypoint must use the shared lifecycle SIGINT/SIGTERM waiter"],
            self.audit(signal_sources=signal_sources),
        )

    def test_ctrl_c_only_signal_or_weakened_service_smoke_is_rejected(self) -> None:
        signal_sources = dict(self.signal_sources)
        signal_sources["proxy"] = signal_sources["proxy"].replace(
            "wait_for_shutdown_signal().await",
            "tokio::signal::ctrl_c().await",
            1,
        )
        findings = self.audit(signal_sources=signal_sources)
        self.assertTrue(any("Ctrl-C-only" in finding for finding in findings))

        stop_contract = "docker stop --signal SIGTERM --timeout $GracePeriodSeconds"
        weakened = self.service_script.replace(stop_contract, "docker kill", 1)
        self.assertTrue(
            any("docker stop --signal SIGTERM" in finding for finding in self.audit(service_script=weakened))
        )

        isolated = self.service_script.replace("-NetworkName $smokeNetwork", "-NetworkName none")
        self.assertTrue(
            any("-NetworkName $smokeNetwork" in finding for finding in self.audit(service_script=isolated))
        )

        no_alias = self.service_script.replace("-NetworkAlias $networkAlias", "-NetworkAlias removed")
        self.assertTrue(
            any("-NetworkAlias $networkAlias" in finding for finding in self.audit(service_script=no_alias))
        )

    def test_native_dash_c_arguments_are_preserved_by_real_script_helpers(self) -> None:
        powershell = shutil.which("pwsh") or shutil.which("powershell")
        self.assertIsNotNone(powershell, "PowerShell is required to validate container scripts")
        payload = "set -eu; test native-argument-preserved = native-argument-preserved"
        harness = r"""
param(
    [string]$SourcePath,
    [string]$FunctionName,
    [string]$PythonPath,
    [string]$OutputPath,
    [string]$Payload
)
$ErrorActionPreference = "Stop"
$tokens = $null
$parseErrors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile(
    $SourcePath,
    [ref]$tokens,
    [ref]$parseErrors
)
if ($parseErrors.Count -ne 0) {
    throw "failed to parse source helper: $($parseErrors[0].Message)"
}
$definition = $ast.Find({
    param($node)
    $node -is [System.Management.Automation.Language.FunctionDefinitionAst] -and
        $node.Name -eq $FunctionName
}, $true)
if ($null -eq $definition) {
    throw "missing helper: $FunctionName"
}
Invoke-Expression $definition.Extent.Text
if ($FunctionName -eq "Invoke-Checked") {
    Invoke-Checked $PythonPath -c `
        'import json,pathlib,sys; pathlib.Path(sys.argv[2]).write_text(json.dumps(sys.argv[1:2]))' `
        $Payload $OutputPath
}
elseif ($FunctionName -eq "Invoke-Captured") {
    $captured = Invoke-Captured $PythonPath -c 'import sys; sys.stdout.write(sys.argv[1])' $Payload
    [System.IO.File]::WriteAllText($OutputPath, $captured)
}
else {
    throw "unsupported helper: $FunctionName"
}
"""
        cases = (
            ("container-supply-chain.ps1", "Invoke-Checked", [payload]),
            ("service-image-contract.ps1", "Invoke-Checked", [payload]),
            ("service-image-contract.ps1", "Invoke-Captured", payload),
        )
        with tempfile.TemporaryDirectory() as directory:
            temporary = Path(directory)
            harness_path = temporary / "native-argument-harness.ps1"
            harness_path.write_text(harness, encoding="utf-8")
            for index, (source_name, function_name, expected) in enumerate(cases):
                with self.subTest(source=source_name, helper=function_name):
                    output_path = temporary / f"result-{index}.json"
                    result = subprocess.run(
                        [
                            powershell,
                            "-NoProfile",
                            "-File",
                            str(harness_path),
                            str(ROOT / "scripts" / source_name),
                            function_name,
                            sys.executable,
                            str(output_path),
                            payload,
                        ],
                        cwd=ROOT,
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    self.assertEqual(0, result.returncode, result.stderr)
                    actual = (
                        json.loads(output_path.read_text(encoding="utf-8"))
                        if isinstance(expected, list)
                        else output_path.read_text(encoding="utf-8")
                    )
                    self.assertEqual(expected, actual)

    def test_service_binary_ownership_ignores_host_globs_and_fails_closed(self) -> None:
        powershell = shutil.which("pwsh") or shutil.which("powershell")
        self.assertIsNotNone(powershell, "PowerShell is required to validate container scripts")
        harness = r"""
param([string]$SourcePath, [string]$PythonPath)
$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest
$tokens = $null
$parseErrors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile(
    $SourcePath, [ref]$tokens, [ref]$parseErrors
)
if ($parseErrors.Count -ne 0) {
    throw "failed to parse service image script: $($parseErrors[0].Message)"
}
foreach ($functionName in @("Invoke-Captured", "Assert-ServiceImageBinaries")) {
    $definition = $ast.Find({
        param($node)
        $node -is [System.Management.Automation.Language.FunctionDefinitionAst] -and
            $node.Name -eq $functionName
    }, $true)
    if ($null -eq $definition) {
        throw "missing helper: $functionName"
    }
    Invoke-Expression $definition.Extent.Text
}
# Python executes the fixture named 'run', preserving the real native argument
# binding path (a PowerShell mock function would hide Unix wildcard expansion).
Set-Alias -Name docker -Value $PythonPath
Assert-ServiceImageBinaries -ServiceName broker -ImageRef test-image -ExpectedBinary rocketmq-broker-rust
"""
        probe = r"""
import json
import sys
from pathlib import Path

expected = [
    "--rm", "--network", "none", "--entrypoint", "/usr/bin/find", "test-image",
    "/usr/local/bin", "-maxdepth", "1", "-type", "f", "-printf", "%f\\n",
]
if sys.argv[1:] != expected:
    sys.exit("unexpected container find arguments: " + repr(sys.argv[1:]))
fixture = json.loads(Path("fixture.json").read_text(encoding="utf-8"))
print("\n".join(fixture["binaries"]))
sys.exit(fixture["exit_code"])
"""
        cases = (
            ("owner", ["rocketmq-broker-rust"], 0, None),
            ("unrelated", ["helper", "RocketMQ-helper", "rocketmq-broker-rust"], 0, None),
            ("extra", ["rocketmq-broker-rust", "rocketmq-namesrv-rust"], 0, "owner boundary"),
            ("wrong", ["rocketmq-namesrv-rust"], 0, "owner boundary"),
            ("missing", ["helper"], 0, "owner boundary"),
            ("empty", [], 0, "owner boundary"),
            ("command-failure", ["rocketmq-broker-rust"], 3, "failed with exit code 3"),
        )
        with tempfile.TemporaryDirectory() as directory:
            temporary = Path(directory)
            # These host paths must never become arguments to the container's find.
            for name in ("rocketmq-ai", "rocketmq-auth"):
                (temporary / name).mkdir()
            harness_path = temporary / "binary-ownership-harness.ps1"
            harness_path.write_text(harness, encoding="utf-8")
            (temporary / "run").write_text(probe, encoding="utf-8")
            for name, binaries, exit_code, error in cases:
                with self.subTest(case=name):
                    (temporary / "fixture.json").write_text(
                        json.dumps({"binaries": binaries, "exit_code": exit_code}), encoding="utf-8"
                    )
                    result = subprocess.run(
                        [
                            powershell, "-NoProfile", "-File", str(harness_path),
                            str(ROOT / "scripts" / "service-image-contract.ps1"), sys.executable,
                        ],
                        cwd=temporary,
                        capture_output=True,
                        text=True,
                        encoding="utf-8",
                        check=False,
                    )
                    if error is None:
                        self.assertEqual(0, result.returncode, result.stderr)
                    else:
                        self.assertNotEqual(0, result.returncode)
                        self.assertIn(error, result.stderr)

    def test_native_runner_parameter_collision_is_rejected(self) -> None:
        supply_script = self.supply_script.replace("[string]$Executable", "[string]$Command", 1)
        findings = self.audit(supply_script=supply_script)
        self.assertTrue(any("reserve -c" in finding for finding in findings))

        service_script = self.service_script.replace("[string]$Executable", "[string]$Command", 1)
        findings = self.audit(service_script=service_script)
        self.assertTrue(any("reserve -c" in finding for finding in findings))

    def test_unfixed_vulnerability_summary_handles_missing_fixed_version(self) -> None:
        powershell = shutil.which("pwsh") or shutil.which("powershell")
        self.assertIsNotNone(powershell, "PowerShell is required to validate container scripts")
        harness = r"""
param(
    [string]$SourcePath
)
$ErrorActionPreference = "Stop"
$tokens = $null
$parseErrors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile(
    $SourcePath,
    [ref]$tokens,
    [ref]$parseErrors
)
if ($parseErrors.Count -ne 0) {
    throw "failed to parse source helper: $($parseErrors[0].Message)"
}
$definition = $ast.Find({
    param($node)
    $node -is [System.Management.Automation.Language.FunctionDefinitionAst] -and
        $node.Name -eq "Format-CriticalVulnerabilitySummary"
}, $true)
if ($null -eq $definition) {
    throw "missing vulnerability summary helper"
}
Invoke-Expression $definition.Extent.Text
$vulnerability = [pscustomobject]@{
    VulnerabilityID = "CVE-2099-0001"
    PkgName = "example"
    InstalledVersion = "1.0.0"
    Severity = "CRITICAL"
}
Format-CriticalVulnerabilitySummary -Vulnerabilities @($vulnerability)
"""
        with tempfile.TemporaryDirectory() as directory:
            harness_path = Path(directory) / "vulnerability-summary-harness.ps1"
            harness_path.write_text(harness, encoding="utf-8")
            for source_name in ("container-supply-chain.ps1", "service-image-contract.ps1"):
                with self.subTest(source=source_name):
                    result = subprocess.run(
                        [
                            powershell,
                            "-NoProfile",
                            "-File",
                            str(harness_path),
                            str(ROOT / "scripts" / source_name),
                        ],
                        cwd=ROOT,
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    self.assertEqual(0, result.returncode, result.stderr)
                    self.assertEqual(
                        "CVE-2099-0001 example 1.0.0 -> unfixed",
                        result.stdout.strip(),
                    )

    def test_direct_fixed_version_access_is_rejected(self) -> None:
        safe_access = '$_.PSObject.Properties["FixedVersion"]'
        supply_script = self.supply_script.replace(safe_access, "$_.FixedVersion", 1)
        findings = self.audit(supply_script=supply_script)
        self.assertTrue(any("missing FixedVersion" in finding for finding in findings))

        service_script = self.service_script.replace(safe_access, "$_.FixedVersion", 1)
        findings = self.audit(service_script=service_script)
        self.assertTrue(any("missing FixedVersion" in finding for finding in findings))

    def test_root_owned_tmpfs_regression_is_rejected(self) -> None:
        ownership = ",uid=$($policy.runtime.uid),gid=$($policy.runtime.gid),mode=0700"
        supply_script = self.supply_script.replace(ownership, "", 1)
        findings = self.audit(supply_script=supply_script)
        self.assertTrue(any("tmpfs must be owned" in finding for finding in findings))

        service_script = self.service_script.replace(ownership, "", 1)
        findings = self.audit(service_script=service_script)
        self.assertTrue(any("tmpfs must be owned" in finding for finding in findings))


if __name__ == "__main__":
    unittest.main()
