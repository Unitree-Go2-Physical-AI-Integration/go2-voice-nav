#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PORT="${ROSBRIDGE_PORT:-9090}"
ADDRESS="${ROSBRIDGE_ADDRESS:-0.0.0.0}"
LOCALHOST_ONLY="${ROS_LOCALHOST_ONLY:-0}"

if [[ ! -f /opt/ros/foxy/setup.bash ]]; then
  echo "Missing /opt/ros/foxy/setup.bash" >&2
  exit 1
fi

export PATH="/usr/bin:/bin:${PATH}"
set +u
source /opt/ros/foxy/setup.bash

if [[ -f "${HOME}/unitree_ros2/setup_default.sh" ]]; then
  source "${HOME}/unitree_ros2/setup_default.sh" || true
fi
if [[ -f "${HOME}/unitree_ros2/cyclonedds_ws/install/setup.bash" ]]; then
  source "${HOME}/unitree_ros2/cyclonedds_ws/install/setup.bash" || true
fi
if [[ -f "${HOME}/go2_bringup_ws/install/setup.bash" ]]; then
  source "${HOME}/go2_bringup_ws/install/setup.bash" || true
fi
if [[ -f "${HOME}/go2_desc_ws/install/setup.bash" ]]; then
  source "${HOME}/go2_desc_ws/install/setup.bash" || true
fi
if [[ -f "${HOME}/xt16_ws/install/local_setup.bash" ]]; then
  source "${HOME}/xt16_ws/install/local_setup.bash" || true
fi
if [[ -f "${ROOT_DIR}/install/setup.bash" ]]; then
  source "${ROOT_DIR}/install/setup.bash" || true
fi
set -u

echo "python3=$(command -v python3)"
python3 --version
echo "Starting rosbridge on ${ADDRESS}:${PORT} (ROS_LOCALHOST_ONLY=${LOCALHOST_ONLY})"

export ROS_LOCALHOST_ONLY="${LOCALHOST_ONLY}"

exec ros2 launch rosbridge_server rosbridge_websocket_launch.xml \
  address:="${ADDRESS}" \
  port:="${PORT}"
