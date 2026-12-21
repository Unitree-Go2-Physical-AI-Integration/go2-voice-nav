#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${ROOT_DIR}"

if [[ ! -d .venv ]]; then
  echo ".venv not found in ${ROOT_DIR}" >&2
  exit 1
fi

# shellcheck disable=SC1091
source .venv/bin/activate

export PYTHONPATH="${ROOT_DIR}:${PYTHONPATH:-}"

# Optional local overrides.
if [[ -f .env ]]; then
  # shellcheck disable=SC1091
  set -a
  source .env
  set +a
fi

if [[ -z "${OPENAI_API_KEY:-}" ]]; then
  echo "OPENAI_API_KEY is not set in shell environment." >&2
  exit 1
fi

# Runtime defaults (can be overridden via environment or .env).
export GO2_IP="${GO2_IP:-192.168.123.161}"
export MIC_DEVICE_NAME="${MIC_DEVICE_NAME:-default}"
export NAV_LOCK_TIMEOUT_S="${NAV_LOCK_TIMEOUT_S:-0}"
export NAV_CLARIFY_TIMEOUT_S="${NAV_CLARIFY_TIMEOUT_S:-15.0}"
export NAV_ACK_TIMEOUT_S="${NAV_ACK_TIMEOUT_S:-25.0}"
export NAV_ACK_MAX_RETRIES="${NAV_ACK_MAX_RETRIES:-1}"
export NAV_RESULT_WAIT_S="${NAV_RESULT_WAIT_S:-0}"
export NAV_USE_ROSOUT_SUCCESS="${NAV_USE_ROSOUT_SUCCESS:-1}"
export NAV_ROSOUT_SUCCESS_WINDOW_S="${NAV_ROSOUT_SUCCESS_WINDOW_S:-8.0}"
export NAV_ARRIVAL_RADIUS_M="${NAV_ARRIVAL_RADIUS_M:-2.5}"
# Workspace that provides the go2_mapping package (goal_pose_relay).
GO2_MAPPING_SETUP="${GO2_MAPPING_SETUP:-${HOME}/odom/install/setup.bash}"

mkdir -p run

REALTIME_LOG="${ROOT_DIR}/run/realtime_voice_node.log"
SPEAKER_LOG="${ROOT_DIR}/run/go2_speaker_bridge_node.log"
NAV_ROUTER_LOG="${ROOT_DIR}/run/nav_intent_router.log"
GOAL_RELAY_LOG="${ROOT_DIR}/run/goal_pose_relay.log"

: > "${REALTIME_LOG}"
: > "${SPEAKER_LOG}"
: > "${NAV_ROUTER_LOG}"
: > "${GOAL_RELAY_LOG}"

declare -a PIDS=()
declare -a AUX_PIDS=()

start_proc() {
  local module="$1"
  local log_file="$2"
  local console_mode="${3:-false}"
  echo "Starting ${module} -> ${log_file}"
  if [[ "${console_mode}" == "true" ]]; then
    python -u -m "${module}" > >(tee -a "${log_file}") 2>&1 &
  else
    python -u -m "${module}" >>"${log_file}" 2>&1 &
  fi
  PIDS+=("$!")
}

start_aux_cmd() {
  local name="$1"
  local cmd="$2"
  local log_file="$3"
  echo "Starting ${name} -> ${log_file}"
  bash -lc "${cmd}" >>"${log_file}" 2>&1 &
  AUX_PIDS+=("$!")
}

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    if kill -0 "${pid}" >/dev/null 2>&1; then
      kill "${pid}" >/dev/null 2>&1 || true
    fi
  done
  for pid in "${AUX_PIDS[@]:-}"; do
    if kill -0 "${pid}" >/dev/null 2>&1; then
      kill "${pid}" >/dev/null 2>&1 || true
    fi
  done
  wait || true
}

trap cleanup EXIT INT TERM

echo "Runtime mode: realtime + nav router"
echo "Runtime config:"
echo "  GO2_IP=${GO2_IP}"
echo "  MIC_DEVICE_NAME=${MIC_DEVICE_NAME}"
echo "  NAV_LOCK_TIMEOUT_S=${NAV_LOCK_TIMEOUT_S}"
echo "  NAV_CLARIFY_TIMEOUT_S=${NAV_CLARIFY_TIMEOUT_S}"
echo "  NAV_ACK_TIMEOUT_S=${NAV_ACK_TIMEOUT_S}"
echo "  NAV_ACK_MAX_RETRIES=${NAV_ACK_MAX_RETRIES}"
echo "  NAV_RESULT_WAIT_S=${NAV_RESULT_WAIT_S}"
echo "  NAV_USE_ROSOUT_SUCCESS=${NAV_USE_ROSOUT_SUCCESS}"
echo "  NAV_ROSOUT_SUCCESS_WINDOW_S=${NAV_ROSOUT_SUCCESS_WINDOW_S}"
echo "  NAV_ARRIVAL_RADIUS_M=${NAV_ARRIVAL_RADIUS_M}"

mapfile -t GOAL_RELAY_PIDS < <(pgrep -f "goal_pose_relay" || true)
if [[ "${#GOAL_RELAY_PIDS[@]}" -gt 1 ]]; then
  echo "Warning: multiple goal_pose_relay processes detected: ${GOAL_RELAY_PIDS[*]}"
  echo "         Please stop extra instances to avoid duplicated goal forwarding."
fi

if [[ "${#GOAL_RELAY_PIDS[@]}" -gt 0 ]]; then
  echo "goal_pose_relay already running; skipping auto-start."
elif [[ -f /opt/ros/foxy/setup.bash && -f "${GO2_MAPPING_SETUP}" ]]; then
  start_aux_cmd \
    "goal_pose_relay" \
    "source /opt/ros/foxy/setup.bash >/dev/null 2>&1; source \"${GO2_MAPPING_SETUP}\" >/dev/null 2>&1; exec ros2 run go2_mapping goal_pose_relay" \
    "${GOAL_RELAY_LOG}"
else
  echo "Skipping goal_pose_relay auto-start (missing /opt/ros/foxy/setup.bash or ${GO2_MAPPING_SETUP})." | tee -a "${GOAL_RELAY_LOG}"
fi

start_proc "voice_agent_runtime.realtime_voice_node" "${REALTIME_LOG}" "true"
start_proc "voice_agent_runtime.go2_speaker_bridge_node" "${SPEAKER_LOG}"
start_proc "voice_agent_runtime.nav_intent_router" "${NAV_ROUTER_LOG}"

echo "Voice agent started."
echo "Logs:"
echo "  ${REALTIME_LOG}"
echo "  ${SPEAKER_LOG}"
echo "  ${NAV_ROUTER_LOG}"
echo "  ${GOAL_RELAY_LOG}"

while true; do
  for pid in "${PIDS[@]}"; do
    if ! kill -0 "${pid}" >/dev/null 2>&1; then
      wait "${pid}"
      exit $?
    fi
  done
  sleep 1
done
