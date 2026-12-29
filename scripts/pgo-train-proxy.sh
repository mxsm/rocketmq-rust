#!/usr/bin/env bash
#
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

# Trains the profile-guided optimization (PGO) profile of the Proxy for release images.
#
# Runs an instrumented Proxy on loopback twice and drives the same gRPC workload through it with
# the gRPC benchmarks: synchronous sends, one connection with many sends in flight, several and
# many concurrent clients, and consumers that receive and acknowledge while messages are sent.
# The compiler treats code that the training never runs as cold, so both modes are trained:
#
# - cluster mode, with a NameServer and a Broker;
# - local mode, where the Proxy also runs the embedded Broker.
#
# Both Brokers load the topics and consumer groups from the configuration in their store.
#
# Each run writes a raw profile when the Proxy exits after SIGTERM; merge the files in
# <profile-dir> with llvm-profdata.
#
# usage: pgo-train-proxy.sh <instrumented-proxy> <namesrv> <broker> <grpc-send-benchmark> \
#            <grpc-consume-benchmark> <work-dir> <profile-dir>

set -euo pipefail

if [[ $# -ne 7 ]]; then
  echo "usage: $0 <instrumented-proxy> <namesrv> <broker> <grpc-send-benchmark> <grpc-consume-benchmark>" \
    "<work-dir> <profile-dir>" >&2
  exit 2
fi

PROXY_BIN="$(realpath "$1")"
NAMESRV_BIN="$(realpath "$2")"
BROKER_BIN="$(realpath "$3")"
SEND_BIN="$(realpath "$4")"
CONSUME_BIN="$(realpath "$5")"
WORK_DIR="$6"
PROFILE_DIR="$7"
TOPICS=(PgoProxySync PgoProxyAsync PgoProxyMulti PgoProxyConsume)
CONSUMER_GROUPS=(PgoConsumers1 PgoConsumers8)
HOME_DIR="${WORK_DIR}/home"

rm -rf "${HOME_DIR}" "${PROFILE_DIR}"
mkdir -p "${HOME_DIR}/data" "${PROFILE_DIR}"
HOME_DIR="$(realpath "${HOME_DIR}")"
PROFILE_DIR="$(realpath "${PROFILE_DIR}")"

cat > "${HOME_DIR}/namesrv.toml" <<EOF
rocketmqHome = "${HOME_DIR}"
listenPort = 9876
bindAddress = "127.0.0.1"
allowInsecurePublicListener = false
kvConfigPath = "${HOME_DIR}/data/kvConfig.json"
configStorePath = "${HOME_DIR}/data/namesrv.properties"
authenticationEnabled = false
authorizationEnabled = false
enableControllerInNamesrv = false
EOF

cat > "${HOME_DIR}/broker.toml" <<EOF
[broker]
listenPort = 10911
brokerIp1 = "127.0.0.1"
brokerIp2 = "127.0.0.1"
storePathRootDir = "${HOME_DIR}/store"
namesrvAddr = "127.0.0.1:9876"
autoCreateTopicEnable = true
enableControllerMode = false

[broker.brokerIdentity]
brokerName = "pgo-broker"
brokerClusterName = "PgoCluster"
brokerId = 0

[broker.brokerServerConfig]
bindAddress = "127.0.0.1"

[store]
storePathRootDir = "${HOME_DIR}/store"
storePathBrokerIdentity = "${HOME_DIR}/store/brokerIdentity"
brokerRole = "ASYNC_MASTER"
flushDiskType = "ASYNC_FLUSH"
haListenAddress = "127.0.0.1"
haListenPort = 10912
totalReplicas = 1
inSyncReplicas = 1
minInSyncReplicas = 1
mappedFileSizeCommitLog = 268435456
EOF

cat > "${HOME_DIR}/cluster.toml" <<EOF
mode = "cluster"

[grpc]
listenAddr = "127.0.0.1:8081"

[grpc.tls]
enabled = false

[remoting]
enabled = false

[cluster]
namesrvAddr = "127.0.0.1:9876"
brokerClusterName = "PgoCluster"
EOF

cat > "${HOME_DIR}/local.toml" <<EOF
mode = "local"

[grpc]
listenAddr = "127.0.0.1:8081"

[grpc.tls]
enabled = false

[remoting]
enabled = false

[local]
brokerClusterName = "PgoCluster"
brokerName = "pgo-local-broker"
brokerIp = "127.0.0.1"
brokerListenPort = 10911
storeRootDir = "${HOME_DIR}/local-store"
EOF

# Writes the topics and consumer groups of the training to the configuration of a store.
seed_store() {
  local config_dir="$1/config" separator topic group
  local version='"dataVersion":{"stateVersion":0,"timestamp":0,"counter":0}'
  mkdir -p "${config_dir}"
  {
    printf '{%s,"topicConfigTable":{' "${version}"
    separator=""
    for topic in "${TOPICS[@]}"; do
      printf '%s"%s":{"topicName":"%s","readQueueNums":8,"writeQueueNums":8,"perm":6,' "${separator}" "${topic}" "${topic}"
      printf '"topicFilterType":"SINGLE_TAG","topicSysFlag":0,"order":false,"attributes":{}}'
      separator=","
    done
    printf '}}\n'
  } > "${config_dir}/topics.json"
  {
    printf '{%s,"forbiddenTable":{},"subscriptionGroupTable":{' "${version}"
    separator=""
    for group in "${CONSUMER_GROUPS[@]}"; do
      printf '%s"%s":{"groupName":"%s"}' "${separator}" "${group}" "${group}"
      separator=","
    done
    printf '}}\n'
  } > "${config_dir}/subscriptionGroup.json"
}
seed_store "${HOME_DIR}/store"
seed_store "${HOME_DIR}/local-store"

export ROCKETMQ_HOME="${HOME_DIR}"
export ROCKETMQ_SECURITY_PROFILE="development-insecure-loopback"
export ROCKETMQ_SHUTDOWN_TIMEOUT_SECONDS=30
export RUST_LOG=warn

NAMESRV_PID=""
BROKER_PID=""
PROXY_PID=""

# Prints the HTTP status of a request to a loopback health endpoint, or nothing.
http_status() {
  local port="$1" method="$2" path="$3" line=""
  exec 3<>"/dev/tcp/127.0.0.1/${port}" || return 0
  printf '%s %s HTTP/1.0\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\n\r\n' "${method}" "${path}" >&3
  IFS= read -r line <&3 || true
  exec 3<&- 3>&-
  printf '%s' "${line}" | cut -d' ' -f2
}

wait_ready() {
  local name="$1" port="$2" pid="$3"
  for _ in $(seq 1 240); do
    if ! kill -0 "${pid}" 2>/dev/null; then
      echo "${name} exited before it became ready; log:" >&2
      tail -n 50 "${HOME_DIR}/${name}.log" >&2 || true
      return 1
    fi
    if [[ "$(http_status "${port}" GET /readyz 2>/dev/null)" == "200" ]]; then
      return 0
    fi
    sleep 0.5
  done
  echo "${name} did not become ready" >&2
  return 1
}

# Stops a process with SIGTERM and waits for it; the Proxy writes its profile on this exit.
stop_process() {
  local pid="$1"
  [[ -n "${pid}" ]] || return 0
  kill -TERM "${pid}" 2>/dev/null || return 0
  for _ in $(seq 1 120); do
    if ! kill -0 "${pid}" 2>/dev/null; then
      wait "${pid}" 2>/dev/null || true
      return 0
    fi
    sleep 0.5
  done
  echo "process ${pid} did not stop after SIGTERM; killing it" >&2
  kill -KILL "${pid}" 2>/dev/null || true
  wait "${pid}" 2>/dev/null || true
  return 1
}

cleanup() {
  stop_process "${PROXY_PID}" || true
  stop_process "${BROKER_PID}" || true
  stop_process "${NAMESRV_PID}" || true
}
trap cleanup EXIT

send() {
  local topic="$1" count="$2" connections="$3" inflight="$4"
  local log="${HOME_DIR}/send-${topic}-${connections}-${inflight}.log"
  if ! RUST_LOG=error "${SEND_BIN}" --endpoint http://127.0.0.1:8081 --topic "${topic}" --message-count "${count}" \
    --connections "${connections}" --inflight "${inflight}" --message-size 1024 > "${log}" 2>&1; then
    echo "training sends on ${topic} failed; log:" >&2
    tail -n 50 "${log}" >&2 || true
    return 1
  fi
}

# Receives and acknowledges messages of PgoProxyConsume while <count> of them are sent. A new
# group may start at the end of the topic, so the consumers start first. They stop a little before
# the last message, which leaves room for messages sent before a queue has its start offset.
consume() {
  local count="$1" connections="$2" consumer
  local log="${HOME_DIR}/consume-${connections}.log"
  RUST_LOG=error "${CONSUME_BIN}" --endpoint http://127.0.0.1:8081 --topic PgoProxyConsume \
    --group "PgoConsumers${connections}" --message-count "$((count * 9 / 10))" --connections "${connections}" \
    --ack-inflight 32 > "${log}" 2>&1 &
  consumer=$!
  sleep 3
  send PgoProxyConsume "${count}" 4 64
  if ! wait "${consumer}"; then
    echo "training ${connections} consumers failed; log:" >&2
    tail -n 50 "${log}" >&2 || true
    return 1
  fi
}

# Runs the workload through an instrumented Proxy in the given mode and lets it write its profile.
train() {
  local mode="$1" started
  LLVM_PROFILE_FILE="${PROFILE_DIR}/proxy-${mode}-%p-%m.profraw" ROCKETMQ_HEALTH_BIND_ADDR=127.0.0.1:18002 \
    "${PROXY_BIN}" -c "${HOME_DIR}/${mode}.toml" > "${HOME_DIR}/proxy-${mode}.log" 2>&1 &
  PROXY_PID=$!
  wait_ready "proxy-${mode}" 18002 "${PROXY_PID}"

  started=${SECONDS}
  send PgoProxySync 20000 1 1
  send PgoProxyAsync 200000 1 256
  send PgoProxyMulti 200000 4 64
  send PgoProxyMulti 200000 32 4
  consume 200000 1
  consume 200000 8
  echo "trained the Proxy in ${mode} mode in $((SECONDS - started)) s"

  stop_process "${PROXY_PID}"
  PROXY_PID=""
}

ROCKETMQ_HEALTH_BIND_ADDR=127.0.0.1:18000 "${NAMESRV_BIN}" -c "${HOME_DIR}/namesrv.toml" \
  > "${HOME_DIR}/namesrv.log" 2>&1 &
NAMESRV_PID=$!
wait_ready namesrv 18000 "${NAMESRV_PID}"

ROCKETMQ_HEALTH_BIND_ADDR=127.0.0.1:18001 "${BROKER_BIN}" -c "${HOME_DIR}/broker.toml" \
  > "${HOME_DIR}/broker.log" 2>&1 &
BROKER_PID=$!
wait_ready broker 18001 "${BROKER_PID}"

train cluster
stop_process "${BROKER_PID}" || true
BROKER_PID=""
stop_process "${NAMESRV_PID}" || true
NAMESRV_PID=""

# The embedded Broker uses the port of the stopped Broker.
train local

shopt -s nullglob
profiles=("${PROFILE_DIR}"/*.profraw)
if [[ ${#profiles[@]} -lt 2 ]]; then
  echo "the instrumented Proxy did not write a profile for each mode to ${PROFILE_DIR}" >&2
  exit 1
fi
echo "raw profiles: ${#profiles[@]} in ${PROFILE_DIR}"
