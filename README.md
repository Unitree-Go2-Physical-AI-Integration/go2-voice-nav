# Unitree Go2 Voice to Nav

Python 3.11 runtime that connects OpenAI Realtime speech with ROS 2 navigation through rosbridge.

## Demo Video

- [Watch demo (1000393561.mp4)](1000393561.mp4)

## What It Runs

- `voice_agent_runtime.realtime_voice_node`
  - Mic input -> OpenAI Realtime -> publishes:
  - `/from_human_text` (`std_msgs/String`)
  - `/to_human_text` (`std_msgs/String`)
  - `/to_human_audio` (`std_msgs/String`, JSON chunk/final packets)
- `voice_agent_runtime.nav_intent_router`
  - Reads `/from_human_text`
  - Resolves destination from YAML + LLM + heuristics
  - Publishes `/goal_pose` (`geometry_msgs/PoseStamped`)
  - Publishes nav lifecycle events to `/voice_nav_events` (`std_msgs/String`, JSON)
- `voice_agent_runtime.go2_speaker_bridge_node`
  - Reads `/to_human_audio`
  - Plays audio on Go2 AudioHub through per-utterance WebRTC sessions
  - Emits speech completion/failure events to `/voice_nav_events`

`run_voice_agent_py311.sh` also auto-starts `go2_mapping goal_pose_relay` when available.

## Runtime Behavior

- Destination source of truth: `voice_agent_runtime/nav_destinations.yaml`.
- Clarification loop supports top-3 candidates, up to 2 turns.
- Navigation turn is serialized:
  - acknowledge destination
  - start navigation after ack playback completes
  - announce result
  - unlock mic after nav-result speech completes (or fails)
- Ack retry policy:
  - retries `NAV_ACK_MAX_RETRIES` times
  - if still failing/timing out, navigation still starts (fails open)

## Repository Layout

- `voice_agent_runtime/realtime_voice_node.py`
- `voice_agent_runtime/nav_intent_router.py`
- `voice_agent_runtime/go2_speaker_bridge_node.py`
- `voice_agent_runtime/rosbridge_raw_connector.py`
- `voice_agent_runtime/device_probe.py`
- `voice_agent_runtime/nav_destinations.yaml`
- `run_rosbridge_clean.sh`
- `run_voice_agent_py311.sh`
- `.env.example`

## Prerequisites

- ROS 2 Foxy environment with `rosbridge_server`.
- Python 3.11 virtualenv (`.venv`) in repo root.
- Working Go2 network access from this machine.

Install/check Python dependencies in `.venv`:

```bash
source .venv/bin/activate
pip install -U openai roslibpy numpy sounddevice pyyaml websockets go2-webrtc-driver
python -c "import openai, roslibpy, numpy, sounddevice, yaml, go2_webrtc_driver"
```

## Configuration

Create `.env` from `.env.example` if needed. `run_voice_agent_py311.sh` auto-loads `.env`.

Required:

- `OPENAI_API_KEY`

Common optional:

- `GO2_IP` (default: `192.168.123.161`)
- `MIC_DEVICE_NAME` (default: `default`; supports index or substring match)

Navigation controls:

- `NAV_LOCK_TIMEOUT_S` (default in launcher: `0`; `0` means no timeout)
- `NAV_CLARIFY_TIMEOUT_S` (default: `15.0`)
- `NAV_ACK_TIMEOUT_S` (default: `25.0`, min clamp `8.0`)
- `NAV_ACK_MAX_RETRIES` (default: `1`)
- `NAV_RESULT_WAIT_S` (default in launcher: `0`; router code default is `20.0`)
- `NAV_USE_ROSOUT_SUCCESS` (default: `1`)
- `NAV_ROSOUT_SUCCESS_WINDOW_S` (default: `8.0`)
- `NAV_ARRIVAL_RADIUS_M` (default: `2.5`)
- `NAV_FAIL_GRACE_S` (router default: `7.0`)
- `NAV_TERMINAL_CONFIRM_S` (router default: `0.5`)

Rosbridge launch controls (`run_rosbridge_clean.sh`):

- `ROSBRIDGE_PORT` (default: `9090`)
- `ROSBRIDGE_ADDRESS` (default: `0.0.0.0`)
- `ROS_LOCALHOST_ONLY` (default: `0`)

Note: runtime Python nodes currently connect to rosbridge at fixed `127.0.0.1:9090`.

## Destination YAML

Edit `voice_agent_runtime/nav_destinations.yaml`:

```yaml
map_id: floor10
frame_id: map
destinations:
  - id: Pantry
    name: Pantry
    aliases: [snack area]
    pose: {x: 2.1, y: -1.4, yaw_deg: 90.0}
```

Validation at startup:

- root must be an object with non-empty `destinations`
- every destination needs `id`, `pose.x`, `pose.y`, `pose.yaw_deg`
- aliases are normalized and must be globally unique across all destinations

## Run

Terminal 1:

```bash
./run_rosbridge_clean.sh
```

Terminal 2:

```bash
./run_voice_agent_py311.sh
```

Logs:

- `run/realtime_voice_node.log`
- `run/nav_intent_router.log`
- `run/go2_speaker_bridge_node.log`
- `run/goal_pose_relay.log`

## Topics

- `/from_human_text` (`std_msgs/String`) input transcript
- `/to_human_text` (`std_msgs/String`) assistant transcript
- `/to_human_audio` (`std_msgs/String`) JSON audio packets:
  - `type`: `chunk` or `final`
  - `stream_id`, `seq`, `sample_rate`, `encoding`, `speech_kind`
  - optional `nav_request_id`, `audio_b64` (for chunk)
- `/goal_pose` (`geometry_msgs/PoseStamped`) destination pose for navigation
- `/voice_nav_events` (`std_msgs/String`) JSON event envelope
- `/navigate_to_pose/_action/status` (`action_msgs/GoalStatusArray`) nav status input
- `/navigate_to_pose/_action/feedback` (`nav2_msgs/action/NavigateToPose_FeedbackMessage`) nav feedback input
- `/rosout` (`rcl_interfaces/Log`) optional success/failure hints
- `/voice_commands` (`std_msgs/String`) speaker controls: `pause`, `play`, `stop`

## `/voice_nav_events` Contract

Common fields:

- `type`
- `timestamp`
- `source` (`nav_router` or `speaker_bridge`)
- optional `nav_request_id`

`nav_router` event types:

- `nav_ack_requested`
- `nav_start`
- `nav_succeeded`
- `nav_failed`
- `nav_canceled`
- `nav_clarification_needed`
- `nav_clarification_timeout`
- `nav_unresolved`

`speaker_bridge` event types:

- `speech_done`
- `speech_failed`

Speech events include:

- `speech_kind` (`nav_ack`, `nav_result`, `nav_clarification`, `general`)
- `stream_id`
- optional `reason`

## Useful Commands

```bash
ros2 topic list | grep -E '^/from_human_text$|^/goal_pose$|^/voice_nav_events$|^/to_human_text$|^/to_human_audio$'
ros2 topic echo /voice_nav_events
ros2 topic echo /goal_pose
ros2 topic pub /voice_commands std_msgs/msg/String '{data: "pause"}' -1
ros2 topic pub /voice_commands std_msgs/msg/String '{data: "play"}' -1
ros2 topic pub /voice_commands std_msgs/msg/String '{data: "stop"}' -1
python -m voice_agent_runtime.device_probe --name default
```

## Troubleshooting

- Missing `OPENAI_API_KEY`: realtime node and nav router exit immediately.
- Bad destination YAML: nav router exits with validation error.
- Rosbridge unavailable: connector times out to `127.0.0.1:9090`.
- `go2_mapping` overlay missing: goal relay auto-start is skipped.
- Go2 unreachable: speaker playback fails, but nav routing still runs.
- Missing realtime transport deps: install `websockets` in `.venv`.
