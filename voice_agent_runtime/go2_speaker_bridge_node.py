"""Go2 speaker bridge for realtime audio packets from rosbridge."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import io
import json
import logging
import os
import signal
import sys
import tempfile
import time
import wave
from pathlib import Path
from queue import Empty, Queue
from threading import Event, Lock, Thread
from typing import Any

from go2_webrtc_driver.constants import AUDIO_API, RTC_TOPIC, WebRTCConnectionMethod
from go2_webrtc_driver.webrtc_audiohub import WebRTCAudioHub
from go2_webrtc_driver.webrtc_driver import Go2WebRTCConnection

from .rosbridge_raw_connector import RosbridgeRawConnector

def _parse_audiohub_payload(resp: dict) -> list[dict]:
    raw = resp.get("data", {}).get("data", "{}")
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError:
            raw = {}
    if not isinstance(raw, dict):
        return []
    items = raw.get("audio_list", [])
    return items if isinstance(items, list) else []


def _parse_data_json_field(resp: dict) -> dict:
    raw = resp.get("data", {}).get("data", {})
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return {}
    if isinstance(raw, dict):
        return raw
    return {}


async def _set_vui_volume(conn: Go2WebRTCConnection, level: int) -> bool:
    level = int(level)
    if level < 0 or level > 10:
        raise ValueError("Volume level must be in range 0..10")

    resp = await conn.datachannel.pub_sub.publish_request_new(
        "rt/api/vui/request",
        {"api_id": 1003, "parameter": json.dumps({"volume": level})},
    )
    status = resp.get("data", {}).get("header", {}).get("status", {}).get("code", 1)
    return status == 0


async def _get_vui_volume(conn: Go2WebRTCConnection) -> int | None:
    resp = await conn.datachannel.pub_sub.publish_request_new(
        "rt/api/vui/request", {"api_id": 1004, "parameter": json.dumps({})}
    )
    status = resp.get("data", {}).get("header", {}).get("status", {}).get("code", 1)
    if status != 0:
        return None
    data = _parse_data_json_field(resp)
    vol = data.get("volume")
    if isinstance(vol, int):
        return vol
    if isinstance(vol, str) and vol.isdigit():
        return int(vol)
    return None


def _pick_latest(items: list[dict], name_contains: str = "") -> dict | None:
    needle = name_contains.lower().strip()
    candidates = []
    for item in items:
        name = str(item.get("CUSTOM_NAME") or item.get("name") or "")
        if needle and needle not in name.lower():
            continue
        candidates.append(item)
    if not candidates:
        return None
    return max(candidates, key=lambda x: int(x.get("ADD_TIME", 0)))


async def _play_item(hub: WebRTCAudioHub, item: dict) -> None:
    uid = item.get("UNIQUE_ID") or item.get("unique_id") or item.get("uuid")
    if not uid:
        raise RuntimeError("No UUID found in AudioHub item")
    await hub.play_by_uuid(uid)


def _wav_duration_seconds(path: Path) -> float:
    with wave.open(str(path), "rb") as wavf:
        frames = wavf.getnframes()
        fr = wavf.getframerate()
    if fr <= 0:
        return 1.0
    return max(0.5, frames / float(fr))


class Go2SpeakerBridge:
    def __init__(self) -> None:
        host = "127.0.0.1"
        port = 9090
        timeout_s = 5.0
        self.raw_connector = RosbridgeRawConnector(
            host=host,
            port=port,
            connect_timeout_s=timeout_s,
        )

        self.go2_ip = os.getenv("GO2_IP", "192.168.123.161").strip() or "192.168.123.161"
        self.volume = 10
        self.playback_wait_buffer_sec = 0.20
        self.min_playback_wait_sec = 0.60
        self.playback_startup_grace_sec = 0.20
        self.playback_wait_multiplier = 1.05
        self.play_state_timeout_extra_sec = 2.0
        self.play_state_max_wait_sec = 20.0
        self.play_state_poll_interval_s = 0.03
        self.upload_chunk_base64_size = 16384
        self.upload_chunk_sleep_s = 0.01
        self.tail_silence_sec = 0.20
        self.verify_volume = False

        self.playback_queue: Queue[dict[str, Any]] = Queue()
        self.stop_event = Event()
        self.paused = False
        self._audio_stream_lock = Lock()
        self._audio_streams: dict[str, dict[str, Any]] = {}

        self.to_human_audio_topic = "/to_human_audio"
        self.voice_commands_topic = "/voice_commands"
        self.voice_nav_events_topic = "/voice_nav_events"

        self.raw_connector.register_callback(
            self.to_human_audio_topic,
            "std_msgs/String",
            self._on_to_human_audio_raw,
        )
        self.raw_connector.register_callback(
            self.voice_commands_topic,
            "std_msgs/String",
            self._on_voice_command,
        )
        logging.info(
            "Speaker bridge ready (audio_topic=%s)",
            self.to_human_audio_topic,
        )

        self.worker = Thread(target=self._worker_loop, daemon=True)
        self.worker.start()

    def _on_voice_command(self, payload: dict[str, Any]) -> None:
        cmd = str(payload.get("data", "")).strip().lower()
        if cmd == "pause":
            self.paused = True
            logging.info("Speaker bridge paused")
        elif cmd == "play":
            self.paused = False
            logging.info("Speaker bridge resumed")
        elif cmd == "stop":
            self.paused = False
            self._clear_queue()
            logging.info("Speaker bridge queue cleared")

    def _emit_voice_event(
        self,
        event_type: str,
        speech_kind: str,
        stream_id: str,
        nav_request_id: str = "",
        reason: str = "",
    ) -> None:
        payload: dict[str, Any] = {
            "type": event_type,
            "timestamp": time.time(),
            "source": "speaker_bridge",
            "speech_kind": speech_kind or "general",
            "stream_id": stream_id,
        }
        nav_request_id = nav_request_id.strip()
        if nav_request_id:
            payload["nav_request_id"] = nav_request_id
        reason = reason.strip()
        if reason:
            payload["reason"] = reason[:240]

        self.raw_connector.send_message(
            topic_name=self.voice_nav_events_topic,
            topic_type="std_msgs/String",
            payload={"data": json.dumps(payload, separators=(",", ":"))},
        )

    def _classify_player_state(self, message: dict[str, Any]) -> str | None:
        def _iter_values(value: Any) -> list[Any]:
            out: list[Any] = []
            if isinstance(value, dict):
                for item in value.values():
                    out.extend(_iter_values(item))
            elif isinstance(value, list):
                for item in value:
                    out.extend(_iter_values(item))
            else:
                out.append(value)
            return out

        def _iter_state_like_values(value: Any) -> list[Any]:
            out: list[Any] = []
            if isinstance(value, dict):
                for key, item in value.items():
                    key_norm = str(key).strip().lower()
                    if any(token in key_norm for token in ("state", "status", "play")):
                        out.extend(_iter_values(item))
                    out.extend(_iter_state_like_values(item))
            elif isinstance(value, list):
                for item in value:
                    out.extend(_iter_state_like_values(item))
            return out

        normalized = json.dumps(message, ensure_ascii=False).lower()
        if any(tok in normalized for tok in ("completed", "finished", "stopped", "idle", "done")):
            return "done"
        if any(tok in normalized for tok in ("playing", "started", "running")):
            return "playing"

        for value in _iter_state_like_values(message):
            if isinstance(value, int):
                if value == 0:
                    return "done"
                if value > 0:
                    return "playing"
        return None

    async def _upload_audio_file_fast(self, hub: WebRTCAudioHub, wav_path: Path) -> None:
        audio_data = wav_path.read_bytes()
        file_md5 = hashlib.md5(audio_data).hexdigest()
        b64_data = base64.b64encode(audio_data).decode("ascii")
        chunks = [
            b64_data[i : i + self.upload_chunk_base64_size]
            for i in range(0, len(b64_data), self.upload_chunk_base64_size)
        ]
        total_chunks = len(chunks)
        if total_chunks <= 0:
            raise RuntimeError("No audio chunks generated for upload.")

        for idx, chunk in enumerate(chunks, start=1):
            payload = {
                "file_name": wav_path.stem,
                "file_type": "wav",
                "file_size": len(audio_data),
                "current_block_index": idx,
                "total_block_number": total_chunks,
                "block_content": chunk,
                "current_block_size": len(chunk),
                "file_md5": file_md5,
                "create_time": int(time.time() * 1000),
            }
            await hub.data_channel.pub_sub.publish_request_new(
                "rt/api/audiohub/request",
                {
                    "api_id": AUDIO_API["UPLOAD_AUDIO_FILE"],
                    "parameter": json.dumps(payload, ensure_ascii=True),
                },
            )
            if self.upload_chunk_sleep_s > 0.0 and idx < total_chunks:
                await asyncio.sleep(self.upload_chunk_sleep_s)

    async def _wait_for_playback_completion(
        self, state_messages: list[dict[str, Any]], wav_duration: float
    ) -> str:
        fallback_wait_s = max(
            self.min_playback_wait_sec,
            self.playback_startup_grace_sec
            + (wav_duration * self.playback_wait_multiplier)
            + self.playback_wait_buffer_sec,
        )
        deadline = time.monotonic() + min(
            self.play_state_max_wait_sec, fallback_wait_s + self.play_state_timeout_extra_sec
        )
        seen_playing = False
        cursor = 0
        while time.monotonic() < deadline:
            while cursor < len(state_messages):
                state = self._classify_player_state(state_messages[cursor])
                cursor += 1
                if state == "playing":
                    seen_playing = True
                    continue
                if state == "done" and seen_playing:
                    return "play_state"
            await asyncio.sleep(self.play_state_poll_interval_s)

        logging.warning(
            "Playback state completion not observed; using timed fallback wait %.2fs.",
            fallback_wait_s,
        )
        await asyncio.sleep(fallback_wait_s)
        return "timed_fallback"

    def _on_to_human_audio_raw(self, payload: dict[str, Any]) -> None:
        raw_data = str(payload.get("data", "")).strip()
        if not raw_data:
            return

        try:
            msg = json.loads(raw_data)
        except json.JSONDecodeError:
            logging.warning("Ignoring invalid /to_human_audio packet: non-JSON payload")
            return

        stream_id = str(msg.get("stream_id", "")).strip()
        packet_type = str(msg.get("type", "")).strip().lower()
        if not stream_id:
            logging.warning("Ignoring /to_human_audio packet without stream_id")
            return

        if packet_type == "chunk":
            audio_b64 = str(msg.get("audio_b64", "")).strip()
            if not audio_b64:
                return
            try:
                chunk = base64.b64decode(audio_b64)
            except Exception:
                logging.warning("Ignoring /to_human_audio chunk with invalid base64")
                return
            sample_rate = int(msg.get("sample_rate", 24000))
            self._append_audio_chunk(
                stream_id=stream_id,
                sample_rate=sample_rate,
                seq=int(msg.get("seq", 0)),
                chunk=chunk,
                speech_kind=str(msg.get("speech_kind", "general") or "general"),
                nav_request_id=str(msg.get("nav_request_id", "") or ""),
            )
            return

        if packet_type == "final":
            self._finalize_audio_stream(stream_id=stream_id)
            return

        logging.debug("Ignoring /to_human_audio packet with unknown type=%s", packet_type)

    def _append_audio_chunk(
        self,
        stream_id: str,
        sample_rate: int,
        seq: int,
        chunk: bytes,
        speech_kind: str,
        nav_request_id: str,
    ) -> None:
        with self._audio_stream_lock:
            state = self._audio_streams.get(stream_id)
            if state is None:
                state = {
                    "pcm": bytearray(),
                    "sample_rate": max(8000, int(sample_rate)),
                    "chunks": 0,
                    "last_seq": -1,
                    "speech_kind": speech_kind or "general",
                    "nav_request_id": nav_request_id,
                }
                self._audio_streams[stream_id] = state
            state["pcm"].extend(chunk)
            state["sample_rate"] = max(8000, int(sample_rate))
            state["chunks"] = int(state["chunks"]) + 1
            state["last_seq"] = int(seq)
            state["speech_kind"] = speech_kind or str(state.get("speech_kind", "general"))
            state["nav_request_id"] = nav_request_id or str(state.get("nav_request_id", ""))

    def _finalize_audio_stream(self, stream_id: str) -> None:
        with self._audio_stream_lock:
            state = self._audio_streams.pop(stream_id, None)
        if state is None:
            return

        pcm_bytes = bytes(state["pcm"])
        if not pcm_bytes:
            return

        sample_rate = int(state["sample_rate"])
        chunks = int(state["chunks"])
        logging.info(
            "Received realtime audio stream=%s chunks=%s bytes=%s",
            stream_id,
            chunks,
            len(pcm_bytes),
        )
        self.playback_queue.put(
            {
                "kind": "audio_pcm",
                "stream_id": stream_id,
                "pcm_bytes": pcm_bytes,
                "sample_rate": sample_rate,
                "speech_kind": str(state.get("speech_kind", "general") or "general"),
                "nav_request_id": str(state.get("nav_request_id", "") or ""),
            }
        )

    def _clear_queue(self) -> None:
        with self.playback_queue.mutex:
            self.playback_queue.queue.clear()
        with self._audio_stream_lock:
            self._audio_streams.clear()

    def _worker_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                item = self.playback_queue.get(timeout=0.05)
            except Empty:
                continue

            while self.paused and not self.stop_event.wait(timeout=0.1):
                pass
            if self.stop_event.is_set():
                break

            try:
                kind = str(item.get("kind", ""))
                if kind == "audio_pcm":
                    self._speak_pcm_audio(
                        stream_id=str(item.get("stream_id", "")).strip(),
                        pcm_bytes=bytes(item.get("pcm_bytes", b"")),
                        sample_rate=int(item.get("sample_rate", 24000)),
                        speech_kind=str(item.get("speech_kind", "general") or "general"),
                        nav_request_id=str(item.get("nav_request_id", "") or ""),
                    )
                else:
                    logging.warning("Ignoring playback item with unknown kind=%s", kind)
            except Exception:
                logging.exception("Failed to play audio on Go2 speaker")

    def _speak_pcm_audio(
        self,
        stream_id: str,
        pcm_bytes: bytes,
        sample_rate: int,
        speech_kind: str,
        nav_request_id: str,
    ) -> None:
        if not pcm_bytes:
            return
        sample_rate = max(8000, int(sample_rate))
        if self.tail_silence_sec > 0.0:
            tail_samples = int(round(sample_rate * self.tail_silence_sec))
            if tail_samples > 0:
                pcm_bytes = pcm_bytes + (b"\x00\x00" * tail_samples)
        with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as tmpf:
            wav_path = Path(tmpf.name)

        try:
            with wave.open(str(wav_path), "wb") as wavf:
                wavf.setnchannels(1)
                wavf.setsampwidth(2)
                wavf.setframerate(sample_rate)
                wavf.writeframes(pcm_bytes)
            wav_duration = _wav_duration_seconds(wav_path)
            logging.info(
                "Playing realtime audio (%s bytes @ %s Hz, %.2fs)",
                len(pcm_bytes),
                sample_rate,
                wav_duration,
            )
            asyncio.run(self._upload_and_play(wav_path, wav_duration))
            self._emit_voice_event(
                event_type="speech_done",
                speech_kind=speech_kind,
                stream_id=stream_id,
                nav_request_id=nav_request_id,
            )
        except Exception as exc:
            logging.exception("Realtime audio playback failed for stream=%s", stream_id)
            self._emit_voice_event(
                event_type="speech_failed",
                speech_kind=speech_kind,
                stream_id=stream_id,
                nav_request_id=nav_request_id,
                reason=str(exc) or "playback_error",
            )
            raise
        finally:
            wav_path.unlink(missing_ok=True)

    async def _upload_and_play_once(self, wav_path: Path, wav_duration: float) -> None:
        conn = Go2WebRTCConnection(WebRTCConnectionMethod.LocalSTA, ip=self.go2_ip)
        await conn.connect()
        play_state_topic = RTC_TOPIC["AUDIO_HUB_PLAY_STATE"]
        subscribed_play_state = False
        try:
            volume_ok = await _set_vui_volume(conn, self.volume)
            if not volume_ok:
                logging.warning("Failed to set Go2 volume to %s", self.volume)
            if self.verify_volume:
                readback = await _get_vui_volume(conn)
                logging.info("Go2 volume set=%s readback=%s", self.volume, readback)

            hub = WebRTCAudioHub(conn)
            try:
                await self._upload_audio_file_fast(hub, wav_path)
            except Exception:
                logging.exception("Fast AudioHub upload failed, falling back to library upload.")
                with contextlib.redirect_stdout(io.StringIO()):
                    await hub.upload_audio_file(str(wav_path))
            items = _parse_audiohub_payload(await hub.get_audio_list())
            chosen = _pick_latest(items, name_contains=wav_path.stem) or _pick_latest(items)
            if chosen is None:
                raise RuntimeError("Upload completed but no AudioHub item was found")

            play_state_messages: list[dict[str, Any]] = []

            def _on_play_state(message: dict[str, Any]) -> None:
                if isinstance(message, dict):
                    play_state_messages.append(message)

            conn.datachannel.pub_sub.subscribe(play_state_topic, _on_play_state)
            subscribed_play_state = True
            await _play_item(hub, chosen)
            wait_mode = await self._wait_for_playback_completion(play_state_messages, wav_duration)
            logging.info(
                "Go2 playback completion detected via %s (wav=%.2fs).",
                wait_mode,
                wav_duration,
            )
        finally:
            if subscribed_play_state:
                with contextlib.suppress(Exception):
                    conn.datachannel.pub_sub.unsubscribe(play_state_topic)
            with contextlib.suppress(Exception):
                await conn.disconnect()

    async def _upload_and_play(self, wav_path: Path, wav_duration: float) -> None:
        try:
            await self._upload_and_play_once(wav_path, wav_duration)
            return
        except Exception:
            logging.exception("Per-utterance Go2 audio play failed. Retrying once.")
        await self._upload_and_play_once(wav_path, wav_duration)

    def stop(self) -> None:
        self.stop_event.set()
        self.worker.join(timeout=3.0)
        self.raw_connector.shutdown()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
    bridge = Go2SpeakerBridge()

    shutdown_state = {"done": False}

    def _shutdown(*_: object) -> None:
        if shutdown_state["done"]:
            return
        shutdown_state["done"] = True
        try:
            bridge.stop()
        except Exception as exc:  # pragma: no cover
            logging.error("Error stopping Go2 speaker bridge: %s", exc)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    try:
        while not shutdown_state["done"]:
            time.sleep(0.25)
    except KeyboardInterrupt:
        pass
    finally:
        _shutdown()

    sys.exit(0)


if __name__ == "__main__":
    main()
