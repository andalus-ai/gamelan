#!/usr/bin/env bash
# Cross-process acceptance test for Gamelan's gRPC executor task stream.
#
# Arguments:
#   1. gamelan-runtime-standalone/target/quarkus-app
#   2. gamelan-test-executor/target/quarkus-app
#   3. gamelan-test-client/target/quarkus-app
#
# The engine, worker and client are three independent JVM processes. The test
# passes only when a workflow node is consumed by the remote worker and the
# completed run exposes the worker's deterministic output marker.
set -euo pipefail

ENGINE_APP="$(cd "${1:?Gamelan runtime quarkus-app}" && pwd)"
WORKER_APP="$(cd "${2:?remote worker quarkus-app}" && pwd)"
CLIENT_APP="$(cd "${3:?test client quarkus-app}" && pwd)"

ENGINE_PORT="${GAMELAN_E2E_ENGINE_PORT:-3100}"
WORKER_PORT="${GAMELAN_E2E_WORKER_PORT:-8084}"
CLIENT_PORT="${GAMELAN_E2E_CLIENT_PORT:-8083}"
WORK="$(mktemp -d)"
STORE="$WORK/gamelan"
mkdir -p "$STORE"
ENGINE_PID=""
WORKER_PID=""
CLIENT_PID=""

cleanup() {
  for pid in "$CLIENT_PID" "$WORKER_PID" "$ENGINE_PID"; do
    if [ -n "$pid" ]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  if [ "${KEEP_GAMELAN_E2E_LOGS:-false}" = "true" ]; then
    echo "E2E logs retained at $WORK"
  else
    rm -rf "$WORK"
  fi
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  for name in engine worker client; do
    file="$WORK/$name.log"
    if [ -f "$file" ]; then
      echo "--- $name log (last 100 lines)" >&2
      tail -100 "$file" >&2
    fi
  done
  exit 1
}

wait_http() {
  local url="$1"
  local pid="$2"
  local name="$3"
  for _ in $(seq 1 120); do
    if curl --silent --fail "$url" >/dev/null 2>&1; then
      return 0
    fi
    kill -0 "$pid" 2>/dev/null || fail "$name process exited before readiness"
    sleep 1
  done
  fail "$name did not become ready at $url"
}

wait_tcp() {
  local port="$1"
  local pid="$2"
  local name="$3"
  for _ in $(seq 1 120); do
    if (echo >/dev/tcp/127.0.0.1/"$port") >/dev/null 2>&1; then
      return 0
    fi
    kill -0 "$pid" 2>/dev/null || fail "$name process exited before opening port $port"
    sleep 1
  done
  fail "$name did not open port $port"
}

start_engine() {
  (
    cd "$WORK"
    # Override standalone's quarkus.security.enabled=false so the engine verifies worker JWTs.
    exec env \
      GAMELAN_WORKFLOW_STORE_DIR="$STORE/workflow" \
      GAMELAN_AGENT_CONTEXT_DIR="$STORE/agent-context" \
      QUARKUS_GRPC_SERVER_ENABLE=true \
      QUARKUS_GRPC_SERVER_HOST=127.0.0.1 \
      QUARKUS_GRPC_SERVER_PORT="$ENGINE_PORT" \
      GAMELAN_GRPC_TASK_STREAM_DEFAULT_ENABLED=true \
      QUARKUS_SECURITY_AUTH_ENABLED=true \
      GAMELAN_JWT_PUBLIC_KEY_LOCATION="$WORK/jwt-public.pem" \
      GAMELAN_JWT_ISSUER="gamelan-remote-e2e" \
      java -Dquarkus.http.host=127.0.0.1 \
        -Dquarkus.http.port="$ENGINE_PORT" \
        -Dmp.jwt.verify.publickey.location="file:$WORK/jwt-public.pem" \
        -Dmp.jwt.verify.issuer="gamelan-remote-e2e" \
        -jar "$ENGINE_APP/quarkus-run.jar"
  ) >"$WORK/engine.log" 2>&1 &
  ENGINE_PID=$!
  wait_http "http://127.0.0.1:$ENGINE_PORT/api/v1/workflow-definitions" "$ENGINE_PID" engine
}

start_worker() {
  local worker_jwt
  worker_jwt="$(cat "$WORK/worker.jwt")"
  (
    cd "$WORK"
    exec env \
      GAMELAN_ENGINE_GRPC_HOST=127.0.0.1 \
      GAMELAN_ENGINE_GRPC_PORT="$ENGINE_PORT" \
      GAMELAN_EXECUTOR_RUNTIME_ID="remote-e2e-worker" \
      GAMELAN_EXECUTOR_TYPES="remote-stream-e2e" \
      SECURITY_JWT_TOKEN="$worker_jwt" \
      java -Dquarkus.profile=remote-e2e \
        -Dgamelan.executor.runtime-id=remote-e2e-worker \
        -Dsecurity.jwt.enabled=true \
        -Dsecurity.jwt.token="$worker_jwt" \
        -Dquarkus.http.host=127.0.0.1 \
        -Dquarkus.http.port="$WORKER_PORT" \
        -jar "$WORKER_APP/quarkus-run.jar"
  ) >"$WORK/worker.log" 2>&1 &
  WORKER_PID=$!
  wait_tcp "$WORKER_PORT" "$WORKER_PID" worker
}

start_client() {
  (
    cd "$WORK"
    exec env \
      GAMELAN_ENGINE_GRPC_HOST=127.0.0.1 \
      GAMELAN_ENGINE_GRPC_PORT="$ENGINE_PORT" \
      GAMELAN_ENGINE_HTTP_HOST=127.0.0.1 \
      GAMELAN_ENGINE_HTTP_PORT="$ENGINE_PORT" \
      java -Dquarkus.profile=remote-e2e \
        -Dquarkus.http.host=127.0.0.1 \
        -Dquarkus.http.port="$CLIENT_PORT" \
        -jar "$CLIENT_APP/quarkus-run.jar"
  ) >"$WORK/client.log" 2>&1 &
  CLIENT_PID=$!
  wait_tcp "$CLIENT_PORT" "$CLIENT_PID" client
}

wait_for_executor_registration() {
  local registry
  local expected_executor_id
  expected_executor_id="$(cat "$WORK/expected-executor-id")"
  for _ in $(seq 1 90); do
    registry="$(curl --silent "http://127.0.0.1:$ENGINE_PORT/api/v1/executors?communicationType=GRPC" || true)"
    if printf '%s' "$registry" | EXPECTED_EXECUTOR_ID="$expected_executor_id" python3 -c '
import json, os, sys
expected_executor_id = os.environ["EXPECTED_EXECUTOR_ID"]
try:
    entries = json.load(sys.stdin)
except (json.JSONDecodeError, TypeError):
    sys.exit(1)
if not isinstance(entries, list):
    sys.exit(1)
for entry in entries:
    if not isinstance(entry, dict):
        continue
    metadata = entry.get("metadata") or {}
    if (entry.get("executorType") == "remote-stream-e2e"
            and str(entry.get("communicationType", "")).upper() == "GRPC"
            and metadata.get("gamelan.grpc.delivery") == "stream"
            and metadata.get("gamelan.task.delivery") == "stream"
            and metadata.get("gamelan.executor.runtime-id") == "remote-e2e-worker"
            and metadata.get("gamelan.executor.id") == expected_executor_id):
        sys.exit(0)
sys.exit(1)
' >/dev/null 2>&1; then
      echo "OBSERVED: remote-stream-e2e registered with gRPC stream delivery"
      return 0
    fi
    sleep 1
  done
  echo "Executor registry: $registry" >&2
  return 1
}

# Generate an ephemeral test-only JWT keypair. The engine validates the worker's
# workload JWT; the worker is restricted to one deterministic executor identity so
# the strict executor_id claim is exact and cannot be reused for another executor.
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$WORK/jwt-private.pem" >/dev/null 2>&1
openssl pkey -in "$WORK/jwt-private.pem" -pubout -out "$WORK/jwt-public.pem" >/dev/null 2>&1
python3 - "$WORK" <<'PY'
import base64
import json
import pathlib
import re
import subprocess
import sys
import time

work = pathlib.Path(sys.argv[1])
runtime_id = "remote-e2e-worker"
executor_type = "remote-stream-e2e"

def java_hash(value):
    result = 0
    for char in value:
        result = (31 * result + ord(char)) & 0xffffffff
    return result

def base36(value):
    alphabet = "0123456789abcdefghijklmnopqrstuvwxyz"
    if value == 0:
        return "0"
    out = ""
    while value:
        value, remainder = divmod(value, 36)
        out = alphabet[remainder] + out
    return out

segment = re.sub(r"[^a-z0-9._-]+", "-", executor_type.lower()).strip("-") or "executor"
executor_id = f"{runtime_id}-{segment}-{base36(java_hash(executor_type))}"

def b64url(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")

header = {"alg": "RS256", "typ": "JWT"}
now = int(time.time())
payload = {
    "iss": "gamelan-remote-e2e",
    "sub": "remote-e2e-worker",
    "iat": now,
    "exp": now + 600,
    "groups": ["gamelan-executor"],
    "executor_id": executor_id,
}
signing_input = b64url(json.dumps(header, separators=(",", ":")).encode()) + "." + b64url(
    json.dumps(payload, separators=(",", ":")).encode()
)
input_path = work / "jwt-signing-input"
signature_path = work / "jwt-signature.bin"
input_path.write_text(signing_input, encoding="ascii")
subprocess.run(
    ["openssl", "dgst", "-sha256", "-sign", str(work / "jwt-private.pem"),
     "-out", str(signature_path), str(input_path)],
    check=True,
)
(work / "worker.jwt").write_text(signing_input + "." + b64url(signature_path.read_bytes()), encoding="ascii")
(work / "expected-executor-id").write_text(executor_id, encoding="ascii")
print(f"Prepared strict executor JWT for {executor_id}")
PY

echo "== 1. Start standalone Gamelan engine"
start_engine

echo "== 2. Start the independent remote gRPC worker"
start_worker
if ! grep -q "Configuring JWT interceptor for gRPC channel" "$WORK/worker.log"; then
  fail "remote worker started without applying its JWT credentials"
fi
wait_for_executor_registration || fail "remote gRPC worker did not register"

echo "== 3. Start the independent workflow client"
start_client

echo "== 4. Trigger a workflow routed to the remote worker"
RUN_ID="$(curl --silent --show-error --fail \
  "http://127.0.0.1:$CLIENT_PORT/test-workflow/remote-stream/trigger")"
[ -n "$RUN_ID" ] || fail "workflow trigger returned an empty run ID"
echo "OBSERVED: run id $RUN_ID"

echo "== 5. Wait for the remote task result and workflow completion"
RUN_JSON=""
for _ in $(seq 1 90); do
  RUN_JSON="$(curl --silent --show-error \
    "http://127.0.0.1:$CLIENT_PORT/test-workflow/remote-stream/runs/$RUN_ID" || true)"
  if printf '%s' "$RUN_JSON" | python3 -c '
import json, sys
try:
    run = json.load(sys.stdin)
except (json.JSONDecodeError, TypeError):
    sys.exit(1)
sys.exit(0 if str(run.get("status", "")).upper() == "COMPLETED" else 1)
' >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

printf '%s' "$RUN_JSON" | python3 -c '
import json, sys
run = json.load(sys.stdin)
if str(run.get("status", "")).upper() != "COMPLETED":
    raise SystemExit("workflow did not complete: " + str(run.get("status")))
serialized = json.dumps(run.get("outputs") or {})
if "remote-task-executed" not in serialized or "remote-worker" not in serialized:
    raise SystemExit("completed run is missing the deterministic remote-worker output: " + serialized)
print("PASS: workflow completed with deterministic remote-worker output")
print(serialized)
' || fail "workflow did not prove remote task execution"

echo "RESULT: remote gRPC task delivery, execution, result reporting, and workflow completion verified"
