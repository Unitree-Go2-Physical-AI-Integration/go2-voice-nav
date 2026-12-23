# go2-voice-nav

Voice navigation for the Unitree Go2 EDU. OpenAI Realtime transcribes speech, a destination router looks up named places in YAML and asks for clarification, and rosbridge forwards the goal to Nav2. The robot announces the result through its speaker.

![ROS 2 Foxy](https://img.shields.io/badge/ROS%202-Foxy-22314E?logo=ros)
![Python 3.11](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Unitree Go2 EDU](https://img.shields.io/badge/Robot-Unitree%20Go2%20EDU-orange)
![OpenAI Realtime](https://img.shields.io/badge/Speech-OpenAI%20Realtime-412991)

![Voice-commanded navigation on the Go2](docs/media/voice_nav_demo.gif)

[Watch the demo on YouTube](https://youtu.be/5J1wU6w2iPk)

## Highlights

- **Layered destination resolution.** Utterances that contain a navigation phrase (22 triggers such as "take me to", "where is", "show me") are first checked against normalized YAML aliases. An unambiguous alias match goes straight to navigation. Otherwise a fuzzy ranker (`difflib` ratio × 0.7 + token overlap × 0.3) picks the top 3 for clarification. Other utterances go to `gpt-4o-mini` through the Responses API with a strict JSON schema at temperature 0. The router accepts its pick at confidence ≥ 0.70; below that, the LLM's alternatives seed the clarification. If the LLM call fails, the fuzzy ranker takes over.
- **Clarification loop.** The robot offers the top 3 candidates for up to 2 turns. The user can answer with a name or an ordinal ("the second one", "3"). The 15 s timeout starts only after the question has finished playing on the robot, not when it was generated.
- **Serialized turns and mic locking.** Mic audio is dropped while the assistant is speaking, after each utterance until the reply finishes (60 s cap), and for the whole navigation turn: from the acknowledgement until the result announcement has played. The Realtime model's automatic reply to a nav-like utterance is cancelled, and any reply in progress is cut when a router event arrives, so the router's announcement is the one spoken.
- **Ack-gated goals, fail-open.** `/goal_pose` is published only after the speaker bridge reports `speech_done` for the `nav_ack` utterance. If playback fails or times out (25 s), the ack is retried `NAV_ACK_MAX_RETRIES` times, then navigation starts anyway.
- **Result detection on a legged robot.** The router latches the goal UUID from `/navigate_to_pose/_action/status` and filters out stale rows from older goals by stamp. It ignores an abort or cancel that arrives before execution within a 7 s grace window, and requires a repeat 0.5 s later. A pending abort or cancel is then resolved by `/rosout` hints from `bt_navigator` and `controller_server`. Optionally, a timeout reports success if Nav2 feedback put the robot within `NAV_ARRIVAL_RADIUS_M` (2.5 m) of the goal.
- **Speech on the Go2's speaker.** 24 kHz PCM16 chunks stream over `/to_human_audio` as JSON. The bridge assembles each reply into a WAV and uploads it to the Go2 AudioHub over WebRTC in 16 KB base64 blocks. It plays the file and detects completion from the `AUDIO_HUB_PLAY_STATE` topic, with a duration-based fallback and one retry.

## Architecture

```mermaid
flowchart LR
  MIC["Microphone"] --> RT["realtime_voice_node"]
  RT <-->|"PCM16 24 kHz, server VAD"| OAI["OpenAI Realtime<br/>gpt-realtime-mini"]
  RT -->|"/from_human_text"| NR["nav_intent_router"]
  YAML[("nav_destinations.yaml")] --> NR
  NR <-->|"strict JSON schema"| LLM["OpenAI Responses<br/>gpt-4o-mini"]
  NR -->|"/goal_pose"| RELAY["goal_pose_relay<br/>(go2_mapping)"]
  RELAY -->|"NavigateToPose"| NAV2["Nav2"]
  NAV2 -->|"action status + feedback, /rosout"| NR
  NR -->|"/voice_nav_events"| RT
  RT -->|"/to_human_audio"| SPK["go2_speaker_bridge_node"]
  SPK -->|"WebRTC AudioHub"| GO2["Go2 speaker"]
  SPK -->|"/voice_nav_events<br/>speech_done / speech_failed"| NR
  SPK -.-> RT
```

- **`realtime_voice_node`** captures the mic and resamples it to 24 kHz. It streams to OpenAI Realtime and publishes transcripts and reply audio. It also turns router events into spoken lines (`nav_ack`, `nav_clarification`, `nav_result`).
- **`nav_intent_router`** runs a state machine: `IDLE` → `AWAITING_CLARIFICATION` → `AWAITING_ACK_PLAYBACK` → `AWAITING_NAV_RESULT`. It emits JSON lifecycle events on `/voice_nav_events`.
- **`go2_speaker_bridge_node`** plays each reply on the robot and reports `speech_done` or `speech_failed`. Those events drive both goal release and mic unlock.
- **`goal_pose_relay`** (from `go2-slam-nav2`) forwards `/goal_pose` to the Nav2 `navigate_to_pose` action.
- All ROS traffic goes through rosbridge at `ws://127.0.0.1:9090` (`roslibpy`), so no node imports `rclpy`.

![Nav2 planned path in RViz](docs/media/nav_planned_path.jpg)

## Hardware & software

| | |
|---|---|
| Robot | Unitree Go2 EDU (built-in speaker via WebRTC AudioHub, default IP `192.168.123.161`) |
| Audio in | Any microphone `sounddevice` can open, selected by name substring or index |
| Navigation | ROS 2 Foxy, Nav2 with a saved map and AMCL, `rosbridge_server` |
| Runtime | Python 3.11 venv: `openai`, `roslibpy`, `sounddevice`, `numpy`, `pyyaml`, `websockets`, `go2_webrtc_driver` |
| Models | `gpt-realtime-mini` (voice `alloy`), `gpt-4o-mini-transcribe`, `gpt-4o-mini` (intent) |

## Quick start

Prerequisites: Nav2 is running on the Go2 with a saved map and the robot is localized. You also need an OpenAI API key.

```bash
git clone https://github.com/Unitree-Go2-Physical-AI-Integration/go2-voice-nav.git go2-voice-nav
cd go2-voice-nav

python3.11 -m venv .venv
source .venv/bin/activate
pip install -U "openai[realtime]" roslibpy numpy sounddevice pyyaml websockets go2-webrtc-driver

cp .env.example .env          # set OPENAI_API_KEY, GO2_IP, MIC_DEVICE_NAME
python -m voice_agent_runtime.device_probe --name default   # list mics / check a name
```

Edit `voice_agent_runtime/nav_destinations.yaml` with poses from your own map, then:

```bash
./run_rosbridge_clean.sh      # terminal 1: rosbridge on 0.0.0.0:9090
./run_voice_agent_py311.sh    # terminal 2: goal_pose_relay (if found) + the three nodes
```

Logs go to `run/*.log`. Watch the event stream with `ros2 topic echo /voice_nav_events`. Pause, resume or flush the speaker with `ros2 topic pub /voice_commands std_msgs/msg/String '{data: "pause"}' -1` (`play`, `stop`).

## Configuration

Destinations (`voice_agent_runtime/nav_destinations.yaml`). Ids must be unique, and normalized aliases must be unique across all destinations. Each entry needs `pose.x`, `pose.y` and `pose.yaw_deg`:

```yaml
frame_id: map
destinations:
  - id: Pantry
    name: Pantry
    aliases: [kitchen, snack area]
    pose: {x: 2.1, y: -1.4, yaw_deg: 90.0}
```

Environment variables (read from the shell or `.env`):

| Variable | Default | Meaning |
|---|---|---|
| `OPENAI_API_KEY` | required | Realtime node and router exit without it |
| `GO2_IP` | `192.168.123.161` | Go2 address for WebRTC audio |
| `MIC_DEVICE_NAME` | `default` | Mic name substring or device index |
| `NAV_CLARIFY_TIMEOUT_S` | `15.0` (min 3) | Wait for a clarification reply after the question plays |
| `NAV_ACK_TIMEOUT_S` | `25.0` (min 8) | Wait for ack playback to finish |
| `NAV_ACK_MAX_RETRIES` | `1` | Ack retries before starting navigation anyway |
| `NAV_LOCK_TIMEOUT_S` | `0` | Mic lock limit during navigation; `0` = until the result is spoken |
| `NAV_RESULT_WAIT_S` | `20.0` in code, `0` in launcher | Timeout fallback for a pending abort/cancel; `0` disables it |
| `NAV_FAIL_GRACE_S` | `7.0` | Ignore abort/cancel before execution for this long |
| `NAV_TERMINAL_CONFIRM_S` | `0.5` | Abort/cancel must repeat after this delay |
| `NAV_USE_ROSOUT_SUCCESS` | `1` | Accept `/rosout` "Navigation succeeded" / "Reached the goal" |
| `NAV_ROSOUT_SUCCESS_WINDOW_S` | `8.0` | Window after goal start in which `/rosout` hints count (always counted while an abort/cancel is pending) |
| `NAV_ARRIVAL_RADIUS_M` | `2.5` | Feedback distance counted as arrival in the timeout fallback |
| `GO2_MAPPING_SETUP` | `$HOME/odom/install/setup.bash` | Workspace that provides `go2_mapping goal_pose_relay` |
| `ROSBRIDGE_PORT` / `ROSBRIDGE_ADDRESS` | `9090` / `0.0.0.0` | Used by `run_rosbridge_clean.sh` only |

## Repository layout

```text
voice_agent_runtime/
  realtime_voice_node.py       # mic -> OpenAI Realtime, transcripts, reply audio, mic/turn locks
  nav_intent_router.py         # destination resolution, clarification, ack gating, Nav2 result tracking
  go2_speaker_bridge_node.py   # /to_human_audio -> WAV -> Go2 AudioHub over WebRTC
  rosbridge_raw_connector.py   # thin roslibpy publish/subscribe wrapper
  device_probe.py              # list audio devices, validate a mic name
  nav_destinations.yaml        # named destinations and poses in the map frame
run_rosbridge_clean.sh         # sources ROS 2 Foxy (+ optional Go2 workspaces), launches rosbridge
run_voice_agent_py311.sh       # loads .env, starts the relay and the three nodes, logs to run/
.env.example                   # environment template
```

## Limitations & next steps

- The three nodes connect to rosbridge at a fixed `127.0.0.1:9090`. `ROSBRIDGE_HOST` in `.env.example` is not read yet.
- No voice "stop": utterances are ignored while a goal is active. Adding a cancel intent that cancels the `navigate_to_pose` goal is the next step.
- The launcher sets `NAV_RESULT_WAIT_S=0` and `NAV_LOCK_TIMEOUT_S=0`. If an abort is never confirmed by `/rosout`, the turn stays open and the mic stays locked. Set both above 0 for unattended use.
- Each reply opens a new WebRTC session and uploads a new AudioHub file. This adds latency before speech, and uploaded files are not cleaned up.
- Speech and intent depend on the OpenAI API. Only intent parsing has an offline fallback (fuzzy alias ranking).
- Destinations are fixed poses on one map. There are no automated tests yet.

## Related projects

- [go2-slam-nav2](https://github.com/Unitree-Go2-Physical-AI-Integration/go2-slam-nav2): real-robot SLAM Toolbox + AMCL + Nav2 with the Hesai XT-16 (provides `goal_pose_relay`)
- [go2-react-controller](https://github.com/Unitree-Go2-Physical-AI-Integration/go2-react-controller): ReAct agent with robot tools via the Unitree SDK
- [go2-visitor-assistant](https://github.com/Unitree-Go2-Physical-AI-Integration/go2-visitor-assistant): face-recognition reception agent with escort navigation
- [go2-gazebo-slam](https://github.com/Unitree-Go2-Physical-AI-Integration/go2-gazebo-slam): Gazebo simulation of Go2 SLAM
- [go2-scratch-bridge](https://github.com/Unitree-Go2-Physical-AI-Integration/go2-scratch-bridge): Scratch blocks to ROS 2 `/cmd_vel`
- Medium: [From Mapping to Movement: Nav2 Navigation and AI-Agent Control on the Unitree Go2 EDU](https://medium.com/@sahaseashangalle/from-mapping-to-movement-nav2-navigation-and-ai-agent-control-on-the-unitree-go2-edu-e37041259d08)
- Medium: [From Simulation to Reality: SLAM-Based Mapping with the Unitree Go2 EDU](https://medium.com/@sahaseashangalle/from-simulation-to-reality-slam-based-mapping-with-the-unitree-go2-edu-3d77af8b30df)

## Credits

Built by Sahas Eashan during the Robotics Engineering internship at WSO2 (now Choreo Labs), 2025–26.

## License

Apache-2.0, see [LICENSE](LICENSE). `go2_webrtc_driver` is a separate third-party dependency under its own license.
