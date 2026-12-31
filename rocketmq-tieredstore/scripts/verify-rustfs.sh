#!/usr/bin/env bash
# Copyright 2023 The RocketMQ Rust Authors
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

# Use an isolated, pre-created local RustFS bucket. The two ignored tests exercise
# conditional writes, multipart, ownership transfer, publication and cold reads.
# TIERED_RUN_SECONDS=0 runs one cycle. TIERED_BATCH_MESSAGES defaults to 256.
# The JSON report estimates a hypothetical monthly workload. Override the assumptions
# with TIERED_MONTHLY_MESSAGES, TIERED_WRITE_USD_PER_1000, TIERED_READ_USD_PER_1000
# and TIERED_STORAGE_USD_PER_GIB_MONTH. This script cannot certify a cloud service.
set -euo pipefail
set +x
: "${TIERED_S3_ENDPOINT:?set a loopback RustFS endpoint}"
: "${TIERED_S3_BUCKET:?set a dedicated writable test bucket}"
: "${AWS_ACCESS_KEY_ID:?set the local test access key}"
: "${AWS_SECRET_ACCESS_KEY:?set the local test secret key}"
if [[ ! "$TIERED_S3_ENDPOINT" =~ ^https?://127\.0\.0\.1:[0-9]{1,5}/?$ ]]; then
    echo "This local test only accepts 127.0.0.1 with an explicit port." >&2
    exit 2
fi
export NO_PROXY=127.0.0.1 no_proxy=127.0.0.1
export AWS_EC2_METADATA_DISABLED=true
if [[ -z "${TIERED_REPORT:-}" ]]; then
    TIERED_REPORT="$(mktemp -d)/rustfs.json"
fi
if [[ "$TIERED_REPORT" != /* || -e "$TIERED_REPORT" ]]; then
    echo "TIERED_REPORT must be an unused absolute path." >&2
    exit 2
fi
export TIERED_REPORT
cd "$(dirname "$0")/../.."
test_args=(--locked -p rocketmq-tieredstore --features tiered-s3 --lib)
cargo test "${test_args[@]}" object_store::backend::s3::tests::s3_backend_contract -- --ignored --exact
cargo test "${test_args[@]}" object_store::acceptance::rustfs_object_lifecycle -- --ignored --exact
test -s "$TIERED_REPORT"
printf 'Local RustFS acceptance report saved to %s\n' "$TIERED_REPORT"
