"""Realtime voice node: microphone audio to OpenAI Realtime, then publish text/audio to rosbridge topics."""

from __future__ import annotations

import base64
import contextlib
import json
import logging
import os
import re
import signal
import sys
import time
import uuid
from datetime import datetime
from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from typing import Any

import numpy as np
import sounddevice as sd
from openai import OpenAI, OpenAIError

from .rosbridge_raw_connector import RosbridgeRawConnector


def _msg_ts() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def _env_float(name: str, default: float, minimum: float | None = None) -> float:
    raw = os.getenv(name)
    if raw is None:
        value = float(default)
    else:
        try:
            value = float(raw)
        except ValueError:
            logging.warning("Invalid %s=%r, using default %s", name, raw, default)
            value = float(default)

    if minimum is not None and value < minimum:
        logging.warning("%s=%s below minimum %.3f, clamping.", name, value, minimum)
        value = float(minimum)
    return value


class RealtimeVoiceBridge:
    def __init__(self) -> None:
        host = "127.0.0.1"
        port = 9090
        timeout_s = 5.0
        self.raw_connector = RosbridgeRawConnector(
            host=host,
            port=port,
            connect_timeout_s=timeout_s,
        )

        self.from_human_raw_topic = "/from_human_text"
        self.to_human_raw_topic = "/to_human_text"
        self.to_human_audio_topic = "/to_human_audio"
        self.voice_nav_events_topic = "/voice_nav_events"

        self.realtime_model = "gpt-realtime-mini"
        self.system_prompt = (
            "You are wso2 oxy. "
            "You must describe yourself as wso2 oxy when asked about identity or skills. "
            "Do not use any role title in self-introduction. "
            "Your real capabilities are limited to: "
            "1) understanding spoken commands, "
            "2) mapping destination requests to known configured places, "
            "3) asking clarification questions for ambiguous destinations, "
            "4) announcing navigation start/progress/result updates, "
            "5) short conversational Q&A while idle. "
            "Never claim capabilities outside this list. "
            "Keep replies concise but complete and never end mid-sentence."
        )
        self.language = "en"
        self.transcription_model = "gpt-4o-mini-transcribe"
        self.realtime_output_voice = "alloy"
        self.realtime_output_audio_speed = 1.0
        self.realtime_interrupt_response = False
        self.suppress_input_while_speaking = True
        self.nav_announce_post_response_gap_s = 0.35
        self.nav_announce_retry_delay_s = 0.25
        # 0 means "no timeout": keep mic locked until explicit nav-result unlock event.
        self.nav_lock_timeout_s = _env_float("NAV_LOCK_TIMEOUT_S", 0.0, minimum=0.0)
        self.turn_lock_timeout_s = 60.0

        self.sample_rate = 24000
        self.block_size = 480
        self.capture_sample_rate_hint = 0
        self.capture_block_size_hint = 0
        self.mic_device_name = os.getenv("MIC_DEVICE_NAME", "default").strip() or "default"
        self.log_rms = False
        self.vad_silence_ms = 150
        self.vad_prefix_ms = 180
        self.vad_threshold = 0.5
        self.send_batch_chunks = 4
        self.overflow_warn_interval_s = 1.0

        self._stop = Event()
        self._send_lock = Lock()
        self._state_lock = Lock()
        self._conn: Any = None
        self._audio_queue: Queue[bytes] = Queue(maxsize=256)
        self._sender = Thread(target=self._sender_loop, daemon=True)
        self._capture = Thread(target=self._capture_loop, daemon=True)
        self._nav_event_queue: Queue[dict[str, str]] = Queue(maxsize=64)
        self._nav_event_worker = Thread(target=self._nav_event_loop, daemon=True)
        self._last_rms_log_at = 0.0
        self._last_overflow_warn_at = 0.0
        self._capture_sample_rate = self.sample_rate
        self._audio_stream_state: dict[str, dict[str, Any]] = {}
        self._pending_response_context: list[dict[str, str]] = []
        self._response_context_by_id: dict[str, dict[str, str]] = {}
        self._response_active = False
        self._active_response_id = ""
        self._suppressed_response_ids: set[str] = set()
        self._cancel_requested_response_id = ""
        self._cancel_next_general_response = False
        self._last_response_done_at = 0.0
        self._nav_lock_active = False
        self._nav_lock_deadline = 0.0
        self._turn_lock_active = False
        self._turn_lock_deadline = 0.0

    def _looks_like_navigation_request(self, utterance: str) -> bool:
        normalized = utterance.strip().lower()
        if not normalized:
            return False
        triggers = (
            "go to",
            "goto",
            "move to",
            "move the",
            "take me to",
            "take me",
            "guide me to",
            "guide me",
            "navigate to",
            "head to",
            "go near",
            "near",
            "bring me to",
            "reach",
            "come to",
            "show me",
            "can you show me",
            "where is",
            "where s",
            "find",
            "locate",
            "know the place",
        )
        if any(token in normalized for token in triggers):
            return True

        if re.search(r"\bdo you know where\b", normalized):
            return True
        if re.search(r"\bwhere\b.*\b(is|are)\b", normalized):
            return True
        return False

    def _cancel_active_response_for_nav(self, reason: str) -> None:
        active_response_id = ""
        cancel_key = "__active__"
        with self._state_lock:
            if not self._response_active:
                return
            active_response_id = self._active_response_id
            if active_response_id:
                self._suppressed_response_ids.add(active_response_id)
                cancel_key = active_response_id
            if self._cancel_requested_response_id == cancel_key:
                return
            self._cancel_requested_response_id = cancel_key
        conn = self._conn
        if conn is None:
            return
        try:
            with self._send_lock:
                conn.response.cancel()
            logging.info("Canceled active realtime response due to %s.", reason)
        except Exception:
            logging.warning("Failed to cancel active realtime response (%s).", reason)

    def _is_response_suppressed(self, response_id: str) -> bool:
        if not response_id:
            return False
        with self._state_lock:
            return response_id in self._suppressed_response_ids

    def _set_response_active(self, active: bool) -> None:
        with self._state_lock:
            self._response_active = active
            if not active:
                self._last_response_done_at = time.monotonic()

    def _is_response_active(self) -> bool:
        with self._state_lock:
            return self._response_active

    def _last_response_done_elapsed(self) -> float:
        with self._state_lock:
            if self._last_response_done_at <= 0.0:
                return float("inf")
            return time.monotonic() - self._last_response_done_at

    def _set_nav_lock(self, active: bool) -> None:
        with self._state_lock:
            self._nav_lock_active = active
            if active:
                if self.nav_lock_timeout_s > 0.0:
                    self._nav_lock_deadline = time.monotonic() + self.nav_lock_timeout_s
                else:
                    self._nav_lock_deadline = 0.0
            else:
                self._nav_lock_deadline = 0.0

    def _is_nav_locked(self) -> bool:
        with self._state_lock:
            if (
                self._nav_lock_active
                and self._nav_lock_deadline > 0.0
                and time.monotonic() > self._nav_lock_deadline
            ):
                self._nav_lock_active = False
                self._nav_lock_deadline = 0.0
                logging.warning(
                    "Nav lock timed out after %.1fs; unlocking microphone input.",
                    self.nav_lock_timeout_s,
                )
            return self._nav_lock_active

    def _set_turn_lock(self) -> None:
        with self._state_lock:
            self._turn_lock_active = True
            self._turn_lock_deadline = time.monotonic() + self.turn_lock_timeout_s

    def _clear_turn_lock(self) -> bool:
        with self._state_lock:
            was_active = self._turn_lock_active
            self._turn_lock_active = False
            self._turn_lock_deadline = 0.0
            return was_active

    def _is_turn_locked(self) -> bool:
        with self._state_lock:
            if not self._turn_lock_active:
                return False
            if self._turn_lock_deadline > 0.0 and time.monotonic() > self._turn_lock_deadline:
                self._turn_lock_active = False
                self._turn_lock_deadline = 0.0
                logging.warning("Turn lock timed out; unlocking microphone input.")
                return False
            return True

    def _describe_device(self, device_index: int | None) -> str:
        try:
            if device_index is None:
                default_in, _ = sd.default.device
                if default_in is None or int(default_in) < 0:
                    return "system-default"
                dev = sd.query_devices(int(default_in))
                return f"default[{int(default_in)}]={dev.get('name', 'unknown')}"
            dev = sd.query_devices(int(device_index))
            return f"[{int(device_index)}]={dev.get('name', 'unknown')}"
        except Exception:
            return str(device_index if device_index is not None else "default")

    def _resolve_input_device(self) -> int | None:
        if self.mic_device_name.lower() == "default":
            return None
        if self.mic_device_name.isdigit():
            return int(self.mic_device_name)

        devices = sd.query_devices()
        needle = self.mic_device_name.lower()
        for idx, dev in enumerate(devices):
            name = str(dev.get("name", ""))
            max_in = int(dev.get("max_input_channels", 0))
            if max_in > 0 and needle in name.lower():
                return idx

        input_devices = [
            str(dev.get("name", ""))
            for dev in devices
            if int(dev.get("max_input_channels", 0)) > 0
        ]
        raise RuntimeError(
            f"Microphone '{self.mic_device_name}' not found. "
            f"Available input devices: {input_devices}"
        )

    def _publish_input(self, text: str) -> None:
        logging.info("[%s] INPUT: %s", _msg_ts(), text)
        self.raw_connector.send_message(
            topic_name=self.from_human_raw_topic,
            topic_type="std_msgs/String",
            payload={"data": text},
        )

    def _publish_output(self, text: str) -> None:
        logging.info("[%s] OUTPUT: %s", _msg_ts(), text)
        self.raw_connector.send_message(
            topic_name=self.to_human_raw_topic,
            topic_type="std_msgs/String",
            payload={"data": text},
        )

    def _audio_stream_key(self, event: Any) -> str:
        item_id = str(getattr(event, "item_id", "")).strip()
        response_id = str(getattr(event, "response_id", "")).strip()
        if item_id:
            return f"item:{item_id}"
        if response_id:
            return f"response:{response_id}"
        return "default"

    def _queue_response_context(self, context: dict[str, str]) -> None:
        with self._state_lock:
            self._pending_response_context.append(dict(context))

    def _discard_last_queued_response_context(self) -> None:
        with self._state_lock:
            if self._pending_response_context:
                self._pending_response_context.pop()

    def _pop_queued_response_context(self) -> dict[str, str] | None:
        with self._state_lock:
            if not self._pending_response_context:
                return None
            return self._pending_response_context.pop(0)

    def _set_response_context(self, response_id: str, context: dict[str, str]) -> None:
        if not response_id:
            return
        with self._state_lock:
            self._response_context_by_id[response_id] = dict(context)

    def _get_response_context(self, response_id: str) -> dict[str, str]:
        if not response_id:
            return {}
        with self._state_lock:
            return dict(self._response_context_by_id.get(response_id, {}))

    def _clear_response_context(self, response_id: str) -> None:
        if not response_id:
            return
        with self._state_lock:
            self._response_context_by_id.pop(response_id, None)

    def _publish_output_audio_packet(self, packet: dict[str, Any]) -> None:
        self.raw_connector.send_message(
            topic_name=self.to_human_audio_topic,
            topic_type="std_msgs/String",
            payload={"data": json.dumps(packet, separators=(",", ":"))},
        )

    def _publish_output_audio_delta(self, event: Any) -> None:
        delta_b64 = str(getattr(event, "delta", "")).strip()
        if not delta_b64:
            return

        response_id = str(getattr(event, "response_id", "")).strip()
        if self._is_response_suppressed(response_id):
            return
        context = self._get_response_context(response_id)
        speech_kind = context.get("speech_kind", "general")
        nav_request_id = context.get("nav_request_id", "")

        stream_key = self._audio_stream_key(event)
        state = self._audio_stream_state.get(stream_key)
        if state is None:
            state = {
                "stream_id": str(uuid.uuid4()),
                "seq": 0,
                "speech_kind": speech_kind,
                "nav_request_id": nav_request_id,
            }
            self._audio_stream_state[stream_key] = state

        packet = {
            "type": "chunk",
            "stream_id": state["stream_id"],
            "response_id": response_id,
            "item_id": str(getattr(event, "item_id", "")),
            "seq": int(state["seq"]),
            "sample_rate": self.sample_rate,
            "encoding": "pcm16",
            "audio_b64": delta_b64,
            "speech_kind": str(state.get("speech_kind", "general") or "general"),
        }
        packet_nav_request_id = str(state.get("nav_request_id", "")).strip()
        if packet_nav_request_id:
            packet["nav_request_id"] = packet_nav_request_id
        self._publish_output_audio_packet(packet)
        state["seq"] = int(state["seq"]) + 1

    def _publish_output_audio_done(self, event: Any) -> None:
        response_id = str(getattr(event, "response_id", "")).strip()
        if self._is_response_suppressed(response_id):
            stream_key = self._audio_stream_key(event)
            self._audio_stream_state.pop(stream_key, None)
            return

        stream_key = self._audio_stream_key(event)
        state = self._audio_stream_state.pop(stream_key, None)
        if state is None:
            return

        packet = {
            "type": "final",
            "stream_id": state["stream_id"],
            "response_id": response_id,
            "item_id": str(getattr(event, "item_id", "")),
            "seq": int(state["seq"]),
            "sample_rate": self.sample_rate,
            "encoding": "pcm16",
            "speech_kind": str(state.get("speech_kind", "general") or "general"),
        }
        packet_nav_request_id = str(state.get("nav_request_id", "")).strip()
        if packet_nav_request_id:
            packet["nav_request_id"] = packet_nav_request_id
        self._publish_output_audio_packet(packet)
        logging.info(
            "[%s] OUTPUT_AUDIO: stream=%s chunks=%s",
            _msg_ts(),
            packet["stream_id"],
            packet["seq"],
        )

    def _build_nav_event_instruction(self, payload: dict[str, Any]) -> dict[str, str] | None:
        ev_type = str(payload.get("type", "")).strip().lower()
        destination_name = str(payload.get("destination_name", "")).strip()
        reason = str(payload.get("reason", "")).strip()
        nav_request_id = str(payload.get("nav_request_id", "")).strip()

        if ev_type == "nav_ack_requested":
            return {
                "instruction": (
                    "Generate one short spoken acknowledgement sentence confirming the destination. "
                    f"Destination: {destination_name or 'the selected destination'}. "
                    "Do not mention internal states."
                ),
                "speech_kind": "nav_ack",
                "nav_request_id": nav_request_id,
            }

        if ev_type == "nav_start":
            return None

        if ev_type == "nav_succeeded":
            return {
                "instruction": (
                    "Generate one or two short spoken sentences confirming navigation completion and "
                    "asking what to do next. "
                    f"Destination: {destination_name or 'the destination'}."
                ),
                "speech_kind": "nav_result",
                "nav_request_id": nav_request_id,
            }

        if ev_type in {"nav_failed", "nav_canceled"}:
            status_text = str(payload.get("status_text", "")).strip()
            return {
                "instruction": (
                    "Generate one or two short spoken sentences explaining navigation did not complete and "
                    "suggesting retrying or choosing another destination. "
                    f"Destination: {destination_name or 'the destination'}. "
                    f"Status: {status_text or ev_type}."
                ),
                "speech_kind": "nav_result",
                "nav_request_id": nav_request_id,
            }

        if ev_type == "nav_clarification_needed":
            candidates = payload.get("candidates")
            names: list[str] = []
            if isinstance(candidates, list):
                for row in candidates:
                    if isinstance(row, dict):
                        name = str(row.get("name", "")).strip()
                        if name:
                            names.append(name)
            options = ", ".join(names[:3]) if names else "the available options"
            return {
                "instruction": (
                    "Generate one short clarification question for destination disambiguation. "
                    f"Offer these options: {options}. "
                    "Ask the user to answer with destination name or option number."
                ),
                "speech_kind": "nav_clarification",
                "nav_request_id": nav_request_id,
            }

        if ev_type == "nav_clarification_timeout":
            return {
                "instruction": (
                    "Generate one short spoken sentence saying clarification timed out "
                    "and ask the user to repeat the destination."
                ),
                "speech_kind": "nav_clarification",
                "nav_request_id": nav_request_id,
            }

        if ev_type == "nav_unresolved":
            return {
                "instruction": (
                    "Generate one short spoken sentence saying destination was not understood. "
                    f"Reason: {reason or 'unknown'}. Ask for destination rephrase."
                ),
                "speech_kind": "nav_clarification",
                "nav_request_id": nav_request_id,
            }

        return None

    def _on_nav_event_raw(self, payload: dict[str, Any]) -> None:
        raw_data = str(payload.get("data", "")).strip()
        if not raw_data:
            return

        try:
            event_payload = json.loads(raw_data)
        except json.JSONDecodeError:
            logging.warning("Ignoring invalid nav event payload: not JSON")
            return

        if not isinstance(event_payload, dict):
            logging.warning("Ignoring invalid nav event payload: expected object")
            return

        ev_type = str(event_payload.get("type", "")).strip().lower()
        speech_kind = str(event_payload.get("speech_kind", "")).strip().lower()
        nav_request_id = str(event_payload.get("nav_request_id", "")).strip()
        event_source = str(event_payload.get("source", "")).strip().lower()

        # Nav-router announcements should take precedence over any in-flight generic response.
        if event_source == "nav_router" and ev_type in {
            "nav_ack_requested",
            "nav_clarification_needed",
            "nav_clarification_timeout",
            "nav_unresolved",
            "nav_failed",
            "nav_canceled",
            "nav_succeeded",
        }:
            self._cancel_active_response_for_nav(reason=ev_type)

        if ev_type == "nav_ack_requested":
            self._set_nav_lock(True)
            logging.info("Serial nav turn: mic locked while handling request=%s.", nav_request_id or "unknown")
        elif ev_type in {"nav_start", "nav_succeeded", "nav_failed", "nav_canceled"}:
            self._set_nav_lock(True)
        elif ev_type == "speech_done" and speech_kind == "nav_result":
            self._set_nav_lock(False)
            logging.info(
                "Serial nav turn: mic unlocked after nav result speech completion (request=%s).",
                nav_request_id or "unknown",
            )
            return
        elif ev_type == "speech_failed" and speech_kind == "nav_result":
            self._set_nav_lock(False)
            logging.warning(
                "Serial nav turn: mic unlocked after nav result speech failure (request=%s).",
                nav_request_id or "unknown",
            )
            return

        instruction = self._build_nav_event_instruction(event_payload)
        if not instruction:
            return

        try:
            self._nav_event_queue.put_nowait(instruction)
        except Full:
            logging.warning("Dropping nav event instruction because queue is full")

    def _nav_event_loop(self) -> None:
        while not self._stop.is_set():
            try:
                queued = self._nav_event_queue.get(timeout=0.1)
            except Empty:
                continue

            instruction = str(queued.get("instruction", "")).strip()
            speech_kind = str(queued.get("speech_kind", "general") or "general").strip()
            nav_request_id = str(queued.get("nav_request_id", "")).strip()
            if not instruction:
                continue

            while not self._stop.is_set() and (
                self._is_response_active()
                or self._last_response_done_elapsed()
                < self.nav_announce_post_response_gap_s
            ):
                time.sleep(0.05)
            if self._stop.is_set():
                break

            conn = self._conn
            if conn is None:
                continue
            queued_context = False
            try:
                response_context = {"speech_kind": speech_kind}
                if nav_request_id:
                    response_context["nav_request_id"] = nav_request_id
                with self._send_lock:
                    conn.conversation.item.create(
                        item={
                            "type": "message",
                            "role": "user",
                            "content": [{"type": "input_text", "text": instruction}],
                        }
                    )
                    self._queue_response_context(response_context)
                    queued_context = True
                    conn.response.create(response={})
            except Exception as exc:
                msg = str(exc).lower()
                if "active response" in msg or "conversation_already_has_active_response" in msg:
                    logging.info(
                        "Delaying nav announcement because another response is active."
                    )
                else:
                    logging.exception("Failed to trigger realtime nav announcement")
                if queued_context:
                    self._discard_last_queued_response_context()
                try:
                    self._nav_event_queue.put_nowait(queued)
                except Full:
                    logging.warning("Dropping nav event instruction because queue is full")
                time.sleep(self.nav_announce_retry_delay_s)

    def _capture_rate_candidates(self, device: int | None) -> list[int]:
        candidates: list[int] = []

        if self.capture_sample_rate_hint > 0:
            candidates.append(self.capture_sample_rate_hint)

        try:
            if device is None:
                default_in, _ = sd.default.device
                query_idx = None if default_in is None or int(default_in) < 0 else int(default_in)
            else:
                query_idx = int(device)
            if query_idx is not None:
                info = sd.query_devices(query_idx)
                default_sr = int(round(float(info.get("default_samplerate", 0.0))))
                if default_sr > 0:
                    candidates.append(default_sr)
        except Exception:
            pass

        candidates.extend([48000, 44100, 32000, 24000, 16000])

        out: list[int] = []
        for rate in candidates:
            if rate > 0 and rate not in out:
                out.append(rate)
        return out

    def _choose_capture_rate(self, device: int | None) -> int:
        last_err: Exception | None = None
        for rate in self._capture_rate_candidates(device):
            try:
                sd.check_input_settings(
                    device=device,
                    samplerate=rate,
                    channels=1,
                    dtype="float32",
                )
                return int(rate)
            except Exception as exc:
                last_err = exc

        raise RuntimeError(
            "Unable to find a valid microphone sample rate for realtime capture."
        ) from last_err

    def _resample_to_realtime_rate(self, chunk: np.ndarray) -> np.ndarray:
        if self._capture_sample_rate == self.sample_rate:
            return chunk
        if chunk.size == 0:
            return chunk

        in_len = int(chunk.shape[0])
        out_len = int(round(in_len * (self.sample_rate / float(self._capture_sample_rate))))
        if out_len <= 0:
            return np.empty(0, dtype=np.float32)
        if in_len == 1:
            return np.full((out_len,), float(chunk[0]), dtype=np.float32)

        x_old = np.linspace(0.0, 1.0, num=in_len, endpoint=False, dtype=np.float64)
        x_new = np.linspace(0.0, 1.0, num=out_len, endpoint=False, dtype=np.float64)
        return np.interp(x_new, x_old, chunk.astype(np.float64)).astype(np.float32)

    def _audio_callback(
        self,
        indata: np.ndarray,
        frames: int,
        time_info: dict[str, object],
        status: sd.CallbackFlags,
    ) -> None:
        del frames, time_info
        if status:
            logging.warning("Input stream status: %s", status)
        if self._stop.is_set():
            return
        if (
            (self.suppress_input_while_speaking and self._is_response_active())
            or self._is_nav_locked()
            or self._is_turn_locked()
        ):
            return

        chunk = np.asarray(indata, dtype=np.float32).copy().reshape(-1)
        chunk = self._resample_to_realtime_rate(chunk)
        if self.log_rms:
            now = time.monotonic()
            if now - self._last_rms_log_at >= 0.5:
                rms = float(np.sqrt(np.mean(np.square(chunk)))) if chunk.size else 0.0
                logging.info("Realtime mic RMS=%.4f", rms)
                self._last_rms_log_at = now

        pcm = np.clip(chunk, -1.0, 1.0)
        pcm_i16 = np.round(pcm * 32767.0).astype(np.int16)
        pcm_bytes = pcm_i16.tobytes()

        try:
            self._audio_queue.put_nowait(pcm_bytes)
        except Full:
            dropped_oldest = False
            try:
                self._audio_queue.get_nowait()
                self._audio_queue.put_nowait(pcm_bytes)
                dropped_oldest = True
            except Empty:
                pass
            except Full:
                pass

            now = time.monotonic()
            if now - self._last_overflow_warn_at >= self.overflow_warn_interval_s:
                self._last_overflow_warn_at = now
                action = "dropping oldest chunk" if dropped_oldest else "dropping incoming chunk"
                logging.warning(
                    "Realtime audio queue full (qsize=%s); %s.",
                    self._audio_queue.qsize(),
                    action,
                )

    def _capture_loop(self) -> None:
        try:
            device = self._resolve_input_device()
            self._capture_sample_rate = self._choose_capture_rate(device)
            capture_block_size = self.capture_block_size_hint
            if capture_block_size <= 0:
                capture_block_size = int(
                    max(1, round(self.block_size * self._capture_sample_rate / self.sample_rate))
                )
            logging.info(
                "Realtime capture started (capture_rate=%s -> realtime_rate=%s capture_block_size=%s realtime_block_size=%s device=%s)",
                self._capture_sample_rate,
                self.sample_rate,
                capture_block_size,
                self.block_size,
                self._describe_device(device),
            )
            with sd.InputStream(
                samplerate=self._capture_sample_rate,
                channels=1,
                dtype="float32",
                blocksize=capture_block_size,
                device=device,
                callback=self._audio_callback,
            ):
                while not self._stop.wait(timeout=0.1):
                    pass
        except Exception:
            logging.exception("Realtime capture loop stopped unexpectedly.")
            self._stop.set()
            with contextlib.suppress(Exception):
                conn = self._conn
                if conn is not None:
                    conn.close()

    def _sender_loop(self) -> None:
        while not self._stop.is_set():
            try:
                chunk = self._audio_queue.get(timeout=0.1)
            except Empty:
                continue

            conn = self._conn
            if conn is None:
                continue

            batch = [chunk]
            for _ in range(self.send_batch_chunks - 1):
                try:
                    batch.append(self._audio_queue.get_nowait())
                except Empty:
                    break
            audio_b64 = base64.b64encode(b"".join(batch)).decode("ascii")
            try:
                with self._send_lock:
                    conn.input_audio_buffer.append(audio=audio_b64)
            except Exception:
                logging.exception("Failed to append audio chunk to realtime buffer")
                self._stop.set()
                return

    def _configure_session(self, conn: Any) -> None:
        if self.sample_rate != 24000:
            raise RuntimeError(
                f"REALTIME_SAMPLE_RATE must be 24000 (got {self.sample_rate})."
            )

        session: dict[str, Any] = {
            "type": "realtime",
            "instructions": self.system_prompt,
            "output_modalities": ["audio"],
            "audio": {
                "input": {
                    "format": {"type": "audio/pcm", "rate": self.sample_rate},
                    "noise_reduction": {"type": "near_field"},
                    "transcription": {
                        "model": self.transcription_model,
                        "language": self.language,
                    },
                    "turn_detection": {
                        "type": "server_vad",
                        "create_response": True,
                        "interrupt_response": self.realtime_interrupt_response,
                        "silence_duration_ms": self.vad_silence_ms,
                        "prefix_padding_ms": self.vad_prefix_ms,
                        "threshold": self.vad_threshold,
                    },
                },
                "output": {
                    "format": {"type": "audio/pcm", "rate": self.sample_rate},
                    "voice": self.realtime_output_voice,
                    "speed": self.realtime_output_audio_speed,
                },
            },
        }
        conn.session.update(session=session)

    def run(self) -> None:
        if not os.getenv("OPENAI_API_KEY"):
            raise RuntimeError("OPENAI_API_KEY is required for realtime voice mode.")

        self.raw_connector.connect()
        self.raw_connector.register_callback(
            self.voice_nav_events_topic,
            "std_msgs/String",
            self._on_nav_event_raw,
        )

        client = OpenAI()

        try:
            with client.realtime.connect(model=self.realtime_model) as conn:
                self._conn = conn
                self._configure_session(conn)
                self._sender.start()
                self._capture.start()
                self._nav_event_worker.start()
                nav_lock_text = (
                    "disabled"
                    if self.nav_lock_timeout_s <= 0.0
                    else f"{self.nav_lock_timeout_s:.1f}s"
                )
                logging.info(
                    "Realtime connection ready (model=%s, server_vad=%sms, nav_events_topic=%s, nav_lock_timeout=%s).",
                    self.realtime_model,
                    self.vad_silence_ms,
                    self.voice_nav_events_topic,
                    nav_lock_text,
                )

                for event in conn:
                    if self._stop.is_set():
                        break

                    ev_type = getattr(event, "type", "")
                    if ev_type == "response.created":
                        self._set_response_active(True)
                        response_obj = getattr(event, "response", None)
                        response_id = str(getattr(response_obj, "id", "")).strip()
                        queued_context = None
                        if response_id:
                            queued_context = self._pop_queued_response_context()
                            if queued_context:
                                self._set_response_context(response_id, queued_context)
                            should_cancel_general = False
                            with self._state_lock:
                                self._active_response_id = response_id
                                if (not queued_context) and self._cancel_next_general_response:
                                    self._cancel_next_general_response = False
                                    self._suppressed_response_ids.add(response_id)
                                    should_cancel_general = True
                            if should_cancel_general:
                                try:
                                    with self._send_lock:
                                        conn.response.cancel()
                                    logging.info(
                                        "Canceled auto realtime response for nav-like utterance (response=%s).",
                                        response_id,
                                    )
                                except Exception:
                                    logging.warning(
                                        "Failed to cancel auto realtime response for nav-like utterance."
                                    )
                        continue

                    if ev_type in {
                        "response.done",
                        "response.completed",
                        "response.cancelled",
                        "response.canceled",
                        "response.failed",
                    }:
                        response_obj = getattr(event, "response", None)
                        if response_obj is not None:
                            response_id = str(getattr(response_obj, "id", "")).strip()
                            logging.info(
                                "Realtime response terminal event=%s status=%s id=%s",
                                ev_type,
                                str(getattr(response_obj, "status", "")),
                                response_id,
                            )
                            self._clear_response_context(response_id)
                            with self._state_lock:
                                if self._active_response_id == response_id:
                                    self._active_response_id = ""
                                self._suppressed_response_ids.discard(response_id)
                                self._cancel_requested_response_id = ""
                        self._set_response_active(False)
                        if self._clear_turn_lock():
                            logging.info("Turn lock released after response completion.")
                        continue

                    if ev_type == "conversation.item.input_audio_transcription.completed":
                        text = str(getattr(event, "transcript", "")).strip()
                        if text:
                            if self._looks_like_navigation_request(text):
                                with self._state_lock:
                                    self._cancel_next_general_response = True
                                # Handle race where server starts a response before transcription callback.
                                self._cancel_active_response_for_nav("nav_like_utterance")
                            self._set_turn_lock()
                            logging.info("Turn lock engaged after utterance detection.")
                            self._publish_input(text)
                        continue

                    if ev_type in {"response.output_audio_transcript.done", "response.output_text.done"}:
                        response_id = str(getattr(event, "response_id", "")).strip()
                        if self._is_response_suppressed(response_id):
                            continue
                        text = str(
                            getattr(event, "transcript", "") or getattr(event, "text", "")
                        ).strip()
                        if text:
                            self._publish_output(text)
                        continue

                    if ev_type in {"response.output_audio.delta", "response.audio.delta"}:
                        self._publish_output_audio_delta(event)
                        continue

                    if ev_type in {"response.output_audio.done", "response.audio.done"}:
                        self._publish_output_audio_done(event)
                        continue

                    if ev_type == "error":
                        err = getattr(event, "error", None)
                        code = str(getattr(err, "code", "") or "")
                        if code == "conversation_already_has_active_response":
                            self._set_response_active(True)
                        elif code == "response_cancel_not_active":
                            with self._state_lock:
                                self._cancel_requested_response_id = ""
                        elif not self._is_response_active() and not self._is_nav_locked():
                            if self._clear_turn_lock():
                                logging.warning(
                                    "Turn lock released due realtime error code=%s.",
                                    code or "unknown",
                                )
                        logging.error("Realtime API error event: %s", event)
        except OpenAIError as exc:
            raise RuntimeError(
                "Realtime connection failed. Ensure `pip install openai[realtime]` "
                "or `pip install websockets` is installed in this .venv."
            ) from exc
        finally:
            self.stop()

    def stop(self) -> None:
        self._stop.set()

        with contextlib.suppress(Exception):
            conn = self._conn
            if conn is not None:
                conn.close()
        self._conn = None
        self._audio_stream_state.clear()
        with self._state_lock:
            self._pending_response_context.clear()
            self._response_context_by_id.clear()
            self._active_response_id = ""
            self._suppressed_response_ids.clear()
            self._cancel_requested_response_id = ""
            self._cancel_next_general_response = False
        self._set_response_active(False)
        self._set_nav_lock(False)
        self._clear_turn_lock()

        if self._capture.is_alive():
            self._capture.join(timeout=2.0)
        if self._sender.is_alive():
            self._sender.join(timeout=2.0)
        if self._nav_event_worker.is_alive():
            self._nav_event_worker.join(timeout=2.0)

        self.raw_connector.shutdown()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("openai").setLevel(logging.WARNING)
    bridge = RealtimeVoiceBridge()

    shutdown_state = {"done": False}

    def _shutdown(*_: object) -> None:
        if shutdown_state["done"]:
            return
        shutdown_state["done"] = True
        bridge.stop()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    try:
        bridge.run()
    except KeyboardInterrupt:
        pass
    finally:
        _shutdown()

    sys.exit(0)


if __name__ == "__main__":
    main()
