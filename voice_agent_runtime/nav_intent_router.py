"""Voice navigation intent router with destination mapping, clarification loop, and Nav2 status tracking."""

from __future__ import annotations

import contextlib
import difflib
import json
import logging
import math
import os
import re
import signal
import sys
import time
import uuid
from dataclasses import dataclass
from queue import Empty, Queue
from threading import Event, Lock, Thread
from typing import Any

import yaml
from openai import OpenAI

from .rosbridge_raw_connector import RosbridgeRawConnector


NAV_INTENT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "intent": {"type": "string", "enum": ["navigate", "none"]},
        "destination_id": {"type": ["string", "null"]},
        "confidence": {"type": "number", "minimum": 0.0, "maximum": 1.0},
        "alternatives": {
            "type": "array",
            "maxItems": 3,
            "items": {
                "type": "object",
                "properties": {
                    "destination_id": {"type": "string"},
                    "confidence": {
                        "type": "number",
                        "minimum": 0.0,
                        "maximum": 1.0,
                    },
                },
                "required": ["destination_id", "confidence"],
                "additionalProperties": False,
            },
        },
        "reason": {"type": ["string", "null"]},
    },
    "required": ["intent", "destination_id", "confidence", "alternatives", "reason"],
    "additionalProperties": False,
}

CLARIFY_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "selected_destination_id": {"type": ["string", "null"]},
        "confidence": {"type": "number", "minimum": 0.0, "maximum": 1.0},
    },
    "required": ["selected_destination_id", "confidence"],
    "additionalProperties": False,
}

STATUS_ACCEPTED = 1
STATUS_EXECUTING = 2
STATUS_CANCELING = 3
STATUS_SUCCEEDED = 4
STATUS_CANCELED = 5
STATUS_ABORTED = 6
TERMINAL_STATUSES = {STATUS_SUCCEEDED, STATUS_CANCELED, STATUS_ABORTED}


@dataclass(frozen=True)
class Destination:
    dest_id: str
    name: str
    frame_id: str
    x: float
    y: float
    yaw_rad: float
    aliases: tuple[str, ...]


def _normalize_key(text: str) -> str:
    lowered = text.strip().lower()
    lowered = re.sub(r"[^a-z0-9\s]", " ", lowered)
    return re.sub(r"\s+", " ", lowered).strip()


def _to_quaternion(yaw_rad: float) -> dict[str, float]:
    half = yaw_rad / 2.0
    return {
        "x": 0.0,
        "y": 0.0,
        "z": math.sin(half),
        "w": math.cos(half),
    }


def _now_stamp() -> dict[str, int]:
    now = time.time()
    sec = int(now)
    nanosec = int((now - sec) * 1_000_000_000)
    return {"sec": sec, "nanosec": nanosec}


def _status_name(code: int) -> str:
    mapping = {
        STATUS_ACCEPTED: "accepted",
        STATUS_EXECUTING: "executing",
        STATUS_CANCELING: "canceling",
        STATUS_SUCCEEDED: "succeeded",
        STATUS_CANCELED: "canceled",
        STATUS_ABORTED: "aborted",
    }
    return mapping.get(code, "unknown")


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


def _env_int(name: str, default: int, minimum: int | None = None) -> int:
    raw = os.getenv(name)
    if raw is None:
        value = int(default)
    else:
        try:
            value = int(raw)
        except ValueError:
            logging.warning("Invalid %s=%r, using default %s", name, raw, default)
            value = int(default)

    if minimum is not None and value < minimum:
        logging.warning("%s=%s below minimum %s, clamping.", name, value, minimum)
        value = int(minimum)
    return value


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return bool(default)
    norm = str(raw).strip().lower()
    if norm in {"1", "true", "yes", "on"}:
        return True
    if norm in {"0", "false", "no", "off"}:
        return False
    logging.warning("Invalid %s=%r, using default %s", name, raw, default)
    return bool(default)


class NavIntentRouter:
    def __init__(self) -> None:
        host = "127.0.0.1"
        port = 9090
        timeout_s = 5.0
        self.raw_connector = RosbridgeRawConnector(
            host=host,
            port=port,
            connect_timeout_s=timeout_s,
        )

        self.from_human_topic = "/from_human_text"
        self.goal_topic = "/goal_pose"
        self.nav_status_topic = "/navigate_to_pose/_action/status"
        self.nav_feedback_topic = "/navigate_to_pose/_action/feedback"
        self.rosout_topic = "/rosout"
        self.nav_events_topic = "/voice_nav_events"

        self.nav_intent_model = "gpt-4o-mini"
        self.nav_intent_confidence_threshold = 0.70
        self.max_options = 3
        self.max_clarify_turns = 2
        self.clarify_timeout_s = _env_float("NAV_CLARIFY_TIMEOUT_S", 15.0, minimum=3.0)
        # Ack waits for end-of-playback event from speaker bridge; keep generous default.
        self.ack_timeout_s = _env_float("NAV_ACK_TIMEOUT_S", 25.0, minimum=8.0)
        self.max_ack_retries = _env_int("NAV_ACK_MAX_RETRIES", 1, minimum=0)
        # Guard against stale status rows causing false early nav_failed events.
        self.nav_fail_grace_s = _env_float("NAV_FAIL_GRACE_S", 7.0, minimum=1.0)
        self.nav_terminal_confirm_s = _env_float("NAV_TERMINAL_CONFIRM_S", 0.5, minimum=0.0)
        # 0 means disabled: no terminal fallback timeout; wait for status/rosout resolution.
        self.nav_result_wait_s = _env_float("NAV_RESULT_WAIT_S", 20.0, minimum=0.0)
        self.use_rosout_success = _env_bool("NAV_USE_ROSOUT_SUCCESS", True)
        self.rosout_success_window_s = _env_float("NAV_ROSOUT_SUCCESS_WINDOW_S", 8.0, minimum=0.0)
        self.arrival_radius_m = _env_float("NAV_ARRIVAL_RADIUS_M", 2.5, minimum=0.1)

        default_dest_file = os.path.join(
            os.path.dirname(__file__), "nav_destinations.yaml"
        )
        self.destinations_file = default_dest_file

        default_goal_frame = "map"
        self.destinations = self._load_destinations(self.destinations_file, default_goal_frame)

        self._openai = OpenAI()

        self._stop = Event()
        self._lock = Lock()
        self._command_queue: Queue[str] = Queue()
        self._worker = Thread(target=self._worker_loop, daemon=True)
        self._watchdog = Thread(target=self._watchdog_loop, daemon=True)

        self._mode = "IDLE"
        self._clarify_candidates: list[str] = []
        self._clarify_turn = 0
        self._clarify_deadline = 0.0
        self._clarify_utterance = ""

        self._pending_nav_request_id: str | None = None
        self._pending_destination_id: str | None = None
        self._pending_request_source: str = ""
        self._pending_confidence = 0.0
        self._pending_ack_retry_count = 0
        self._pending_ack_deadline = 0.0

        self._active_nav_request_id: str | None = None
        self._active_destination_id: str | None = None
        self._active_goal_uuid: str | None = None
        self._active_goal_sent_wall_s = 0.0
        self._active_goal_started_at = 0.0
        self._active_seen_executing = False
        self._active_pending_terminal_code: int | None = None
        self._active_pending_terminal_uuid: str | None = None
        self._active_pending_terminal_since = 0.0
        self._active_reached_proximity = False

    def _load_destinations(
        self, file_path: str, default_goal_frame: str
    ) -> dict[str, Destination]:
        if not os.path.isfile(file_path):
            raise RuntimeError(f"Destination file not found: {file_path}")

        with open(file_path, "r", encoding="utf-8") as f:
            parsed = yaml.safe_load(f)

        if not isinstance(parsed, dict):
            raise RuntimeError("Destination file must contain a YAML object at root.")

        frame_id = str(parsed.get("frame_id", default_goal_frame)).strip() or default_goal_frame
        rows = parsed.get("destinations")
        if not isinstance(rows, list) or not rows:
            raise RuntimeError("Destination file must contain non-empty 'destinations' list.")

        by_id: dict[str, Destination] = {}
        alias_owner: dict[str, str] = {}

        for row in rows:
            if not isinstance(row, dict):
                raise RuntimeError("Each destination entry must be an object.")

            dest_id = str(row.get("id", "")).strip()
            if not dest_id:
                raise RuntimeError("Each destination must have a non-empty 'id'.")
            if dest_id in by_id:
                raise RuntimeError(f"Duplicate destination id: {dest_id}")

            name = str(row.get("name") or dest_id).strip() or dest_id

            pose = row.get("pose")
            if not isinstance(pose, dict):
                raise RuntimeError(f"Destination '{dest_id}' is missing 'pose' object.")

            if "x" not in pose or "y" not in pose:
                raise RuntimeError(f"Destination '{dest_id}' must define pose.x and pose.y.")
            if "yaw_deg" not in pose:
                raise RuntimeError(f"Destination '{dest_id}' must define pose.yaw_deg.")

            try:
                x = float(pose["x"])
                y = float(pose["y"])
                yaw_deg = float(pose["yaw_deg"])
            except (TypeError, ValueError) as exc:
                raise RuntimeError(
                    f"Destination '{dest_id}' has non-numeric pose fields."
                ) from exc

            raw_aliases = row.get("aliases", [])
            if raw_aliases is None:
                raw_aliases = []
            if not isinstance(raw_aliases, list):
                raise RuntimeError(f"Destination '{dest_id}' aliases must be a list.")

            alias_values = [dest_id, name]
            alias_values.extend(str(v) for v in raw_aliases)

            normalized_aliases: list[str] = []
            for alias in alias_values:
                norm = _normalize_key(alias)
                if not norm:
                    continue
                if norm in alias_owner and alias_owner[norm] != dest_id:
                    raise RuntimeError(
                        "Duplicate alias detected across destinations: "
                        f"'{norm}' belongs to '{alias_owner[norm]}' and '{dest_id}'."
                    )
                alias_owner[norm] = dest_id
                if norm not in normalized_aliases:
                    normalized_aliases.append(norm)

            if not normalized_aliases:
                raise RuntimeError(f"Destination '{dest_id}' has no valid aliases.")

            by_id[dest_id] = Destination(
                dest_id=dest_id,
                name=name,
                frame_id=frame_id,
                x=x,
                y=y,
                yaw_rad=math.radians(yaw_deg),
                aliases=tuple(normalized_aliases),
            )

        logging.info("Loaded %s destinations from %s", len(by_id), file_path)
        return by_id

    def _emit_event(self, event_type: str, nav_request_id: str | None = None, **data: Any) -> None:
        payload = {
            "type": event_type,
            "timestamp": time.time(),
            "source": "nav_router",
        }
        if nav_request_id:
            payload["nav_request_id"] = nav_request_id
        payload.update(data)
        self.raw_connector.send_message(
            topic_name=self.nav_events_topic,
            topic_type="std_msgs/String",
            payload={"data": json.dumps(payload, separators=(",", ":"))},
        )

    def _candidate_payload(self, ids: list[str]) -> list[dict[str, str]]:
        out: list[dict[str, str]] = []
        for idx, dest_id in enumerate(ids, start=1):
            dest = self.destinations[dest_id]
            out.append({"index": str(idx), "id": dest.dest_id, "name": dest.name})
        return out

    def _intent_system_prompt(self) -> str:
        catalog = []
        for dest in self.destinations.values():
            catalog.append(
                {
                    "destination_id": dest.dest_id,
                    "destination_name": dest.name,
                    "aliases": list(dest.aliases),
                }
            )

        return (
            "You map voice commands into robot navigation intents. "
            "Return intent='navigate' for clear navigation commands and location-seeking requests "
            "(for example: show me, where is, take me to, guide me to, find). "
            "If user asks anything else, set intent='none'. "
            "When navigating, pick destination_id from provided catalog only. "
            "Use confidence close to 1.0 when exact and lower when uncertain. "
            "Provide up to 3 alternatives sorted best-first. "
            f"Destination catalog: {json.dumps(catalog, separators=(',', ':'))}"
        )

    def _clarify_system_prompt(self, candidate_ids: list[str]) -> str:
        candidates = []
        for dest_id in candidate_ids:
            dest = self.destinations[dest_id]
            candidates.append(
                {
                    "destination_id": dest.dest_id,
                    "destination_name": dest.name,
                    "aliases": list(dest.aliases),
                }
            )
        return (
            "Select one destination from candidates based on clarification reply. "
            "If not clear, return selected_destination_id=null. "
            "Never invent destination ids. "
            f"Candidates: {json.dumps(candidates, separators=(',', ':'))}"
        )

    def _responses_json_schema(
        self, user_text: str, system_prompt: str, schema_name: str, schema: dict[str, Any]
    ) -> dict[str, Any]:
        response = self._openai.responses.create(
            model=self.nav_intent_model,
            temperature=0,
            input=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_text},
            ],
            text={
                "format": {
                    "type": "json_schema",
                    "name": schema_name,
                    "strict": True,
                    "schema": schema,
                }
            },
        )

        output_text = getattr(response, "output_text", None)
        if output_text:
            return json.loads(output_text)

        if hasattr(response, "model_dump"):
            response_dict = response.model_dump()
        elif isinstance(response, dict):
            response_dict = response
        else:
            raise RuntimeError("Unsupported response payload from OpenAI API.")

        for item in response_dict.get("output", []):
            for content in item.get("content", []):
                text = content.get("text")
                if text:
                    return json.loads(text)

        raise RuntimeError("OpenAI API returned no schema JSON payload.")

    def _parse_intent(self, utterance: str) -> dict[str, Any]:
        try:
            parsed = self._responses_json_schema(
                user_text=utterance,
                system_prompt=self._intent_system_prompt(),
                schema_name="voice_nav_intent",
                schema=NAV_INTENT_SCHEMA,
            )
            return parsed
        except Exception:
            logging.exception("LLM intent parsing failed; falling back to heuristic matching")
            heuristic = self._rank_candidates(utterance)
            return {
                "intent": "navigate" if heuristic else "none",
                "destination_id": heuristic[0] if heuristic else None,
                "confidence": 0.51 if heuristic else 0.0,
                "alternatives": [
                    {"destination_id": dest_id, "confidence": 0.5 - i * 0.1}
                    for i, dest_id in enumerate(heuristic[: self.max_options])
                ],
                "reason": "heuristic_fallback",
            }

    def _parse_clarification(self, utterance: str, candidate_ids: list[str]) -> tuple[str | None, float]:
        direct = self._resolve_by_number_or_alias(utterance, candidate_ids)
        if direct is not None:
            return direct, 1.0

        try:
            parsed = self._responses_json_schema(
                user_text=utterance,
                system_prompt=self._clarify_system_prompt(candidate_ids),
                schema_name="voice_nav_clarify",
                schema=CLARIFY_SCHEMA,
            )
        except Exception:
            logging.exception("LLM clarification parsing failed")
            return None, 0.0

        candidate = parsed.get("selected_destination_id")
        confidence = float(parsed.get("confidence", 0.0))
        if isinstance(candidate, str) and candidate in candidate_ids:
            return candidate, confidence
        return None, confidence

    def _rank_candidates(self, utterance: str) -> list[str]:
        utter_norm = _normalize_key(utterance)
        if not utter_norm:
            return []

        utter_tokens = set(utter_norm.split())
        scored: list[tuple[float, str]] = []
        for dest in self.destinations.values():
            alias_scores = [
                difflib.SequenceMatcher(None, utter_norm, alias).ratio()
                for alias in dest.aliases
            ]
            seq_score = max(alias_scores) if alias_scores else 0.0

            overlap = 0.0
            for alias in dest.aliases:
                alias_tokens = set(alias.split())
                if not alias_tokens:
                    continue
                overlap = max(overlap, len(utter_tokens & alias_tokens) / len(alias_tokens))

            score = 0.7 * seq_score + 0.3 * overlap
            scored.append((score, dest.dest_id))

        scored.sort(key=lambda row: row[0], reverse=True)
        return [dest_id for _, dest_id in scored[: self.max_options]]

    def _looks_like_navigation_request(self, utterance: str) -> bool:
        normalized = _normalize_key(utterance)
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

    def _resolve_by_number_or_alias(
        self, utterance: str, candidate_ids: list[str]
    ) -> str | None:
        text = utterance.strip().lower()
        norm = _normalize_key(utterance)

        ordinal_to_index = {
            "1": 0,
            "first": 0,
            "one": 0,
            "2": 1,
            "second": 1,
            "two": 1,
            "3": 2,
            "third": 2,
            "three": 2,
        }
        for key, idx in ordinal_to_index.items():
            if re.search(rf"\b{re.escape(key)}\b", text) and idx < len(candidate_ids):
                return candidate_ids[idx]

        matches: list[str] = []
        for dest_id in candidate_ids:
            dest = self.destinations[dest_id]
            for alias in dest.aliases:
                if alias and (norm == alias or alias in norm):
                    matches.append(dest_id)
                    break

        unique = sorted(set(matches))
        if len(unique) == 1:
            return unique[0]
        return None

    def _begin_clarification(self, utterance: str, candidate_ids: list[str], reason: str) -> None:
        with self._lock:
            self._mode = "AWAITING_CLARIFICATION"
            self._clarify_utterance = utterance
            self._clarify_candidates = list(candidate_ids[: self.max_options])
            self._clarify_turn = 1
            # Start timeout after clarification prompt playback completes.
            self._clarify_deadline = 0.0

            candidates_payload = self._candidate_payload(self._clarify_candidates)

        self._emit_event(
            "nav_clarification_needed",
            utterance=utterance,
            candidates=candidates_payload,
            reason=reason,
            turn=1,
            max_turns=self.max_clarify_turns,
        )

    def _set_nav_active(self, destination_id: str, nav_request_id: str) -> None:
        with self._lock:
            self._mode = "AWAITING_NAV_RESULT"
            self._active_nav_request_id = nav_request_id
            self._active_destination_id = destination_id
            self._active_goal_uuid = None
            self._active_goal_sent_wall_s = time.time()
            self._active_goal_started_at = time.monotonic()
            self._active_seen_executing = False
            self._active_pending_terminal_code = None
            self._active_pending_terminal_uuid = None
            self._active_pending_terminal_since = 0.0
            self._active_reached_proximity = False
            self._pending_nav_request_id = None
            self._pending_destination_id = None
            self._pending_request_source = ""
            self._pending_confidence = 0.0
            self._pending_ack_retry_count = 0
            self._pending_ack_deadline = 0.0
            self._clarify_utterance = ""
            self._clarify_candidates = []
            self._clarify_turn = 0
            self._clarify_deadline = 0.0

    def _reset_to_idle(self) -> None:
        with self._lock:
            self._mode = "IDLE"
            self._pending_nav_request_id = None
            self._pending_destination_id = None
            self._pending_request_source = ""
            self._pending_confidence = 0.0
            self._pending_ack_retry_count = 0
            self._pending_ack_deadline = 0.0
            self._active_nav_request_id = None
            self._clarify_utterance = ""
            self._clarify_candidates = []
            self._clarify_turn = 0
            self._clarify_deadline = 0.0
            self._active_destination_id = None
            self._active_goal_uuid = None
            self._active_goal_sent_wall_s = 0.0
            self._active_goal_started_at = 0.0
            self._active_seen_executing = False
            self._active_pending_terminal_code = None
            self._active_pending_terminal_uuid = None
            self._active_pending_terminal_since = 0.0
            self._active_reached_proximity = False

    def _request_nav_ack(self, destination_id: str, request_source: str, confidence: float) -> None:
        destination = self.destinations[destination_id]
        nav_request_id = uuid.uuid4().hex
        with self._lock:
            # Navigation starts after nav_ack speech completion event.
            self._mode = "AWAITING_ACK_PLAYBACK"
            self._pending_nav_request_id = nav_request_id
            self._pending_destination_id = destination_id
            self._pending_request_source = request_source
            self._pending_confidence = float(confidence)
            self._pending_ack_retry_count = 0
            self._pending_ack_deadline = time.monotonic() + self.ack_timeout_s
            self._clarify_utterance = ""
            self._clarify_candidates = []
            self._clarify_turn = 0
            self._clarify_deadline = 0.0
        self._emit_event(
            "nav_ack_requested",
            nav_request_id=nav_request_id,
            destination_id=destination.dest_id,
            destination_name=destination.name,
            request_source=request_source,
            confidence=round(float(confidence), 3),
            attempt=1,
        )

    def _retry_or_abort_ack(self, reason: str) -> None:
        should_retry = False
        retry_payload: dict[str, Any] = {}
        start_without_ack: tuple[str, str, float, str] | None = None
        nav_request_id: str | None = None

        with self._lock:
            if (
                self._mode != "AWAITING_ACK_PLAYBACK"
                or not self._pending_nav_request_id
                or not self._pending_destination_id
            ):
                return

            nav_request_id = self._pending_nav_request_id
            destination = self.destinations[self._pending_destination_id]
            if self._pending_ack_retry_count < self.max_ack_retries:
                self._pending_ack_retry_count += 1
                self._pending_ack_deadline = time.monotonic() + self.ack_timeout_s
                should_retry = True
                retry_payload = {
                    "destination_id": destination.dest_id,
                    "destination_name": destination.name,
                    "request_source": self._pending_request_source,
                    "confidence": round(float(self._pending_confidence), 3),
                    "attempt": self._pending_ack_retry_count + 1,
                    "reason": reason,
                }
            else:
                start_without_ack = (
                    self._pending_destination_id,
                    self._pending_request_source or "unknown",
                    float(self._pending_confidence),
                    nav_request_id,
                )
                # _publish_goal() will move mode to AWAITING_NAV_RESULT.
                self._pending_nav_request_id = None
                self._pending_destination_id = None
                self._pending_request_source = ""
                self._pending_confidence = 0.0
                self._pending_ack_retry_count = 0
                self._pending_ack_deadline = 0.0

        if nav_request_id is None:
            return

        if should_retry:
            logging.warning(
                "Retrying nav acknowledgement (request=%s reason=%s attempt=%s).",
                nav_request_id,
                reason,
                retry_payload.get("attempt"),
            )
            self._emit_event("nav_ack_requested", nav_request_id=nav_request_id, **retry_payload)
            return

        logging.warning(
            "Navigation acknowledgement unavailable (request=%s reason=%s); starting navigation anyway.",
            nav_request_id,
            reason,
        )
        if start_without_ack is not None:
            destination_id, request_source, confidence, request_id = start_without_ack
            self._publish_goal(
                destination_id=destination_id,
                request_source=request_source,
                confidence=confidence,
                nav_request_id=request_id,
            )

    def _handle_nav_event(self, payload: dict[str, Any]) -> None:
        if str(payload.get("source", "")).strip().lower() == "nav_router":
            return

        ev_type = str(payload.get("type", "")).strip().lower()
        speech_kind = str(payload.get("speech_kind", "")).strip().lower()
        nav_request_id = str(payload.get("nav_request_id", "")).strip()
        reason = str(payload.get("reason", "")).strip() or "unknown"

        if speech_kind == "nav_clarification" and ev_type in {"speech_done", "speech_failed"}:
            with self._lock:
                if self._mode == "AWAITING_CLARIFICATION":
                    self._clarify_deadline = time.monotonic() + self.clarify_timeout_s
            return

        if not nav_request_id or speech_kind != "nav_ack":
            return

        if ev_type == "speech_done":
            goal_data: tuple[str, str, float, str] | None = None
            with self._lock:
                if (
                    self._mode != "AWAITING_ACK_PLAYBACK"
                    or self._pending_nav_request_id != nav_request_id
                    or not self._pending_destination_id
                ):
                    return
                goal_data = (
                    self._pending_destination_id,
                    self._pending_request_source or "unknown",
                    float(self._pending_confidence),
                    nav_request_id,
                )
            if goal_data is not None:
                destination_id, request_source, confidence, request_id = goal_data
                self._publish_goal(
                    destination_id=destination_id,
                    request_source=request_source,
                    confidence=confidence,
                    nav_request_id=request_id,
                )
            return

        if ev_type == "speech_failed":
            self._retry_or_abort_ack(reason=reason)

    def _on_nav_event_raw(self, payload: dict[str, Any]) -> None:
        raw_data = str(payload.get("data", "")).strip()
        if not raw_data:
            return

        try:
            event_payload = json.loads(raw_data)
        except json.JSONDecodeError:
            logging.warning("Ignoring invalid /voice_nav_events payload: non-JSON")
            return

        if not isinstance(event_payload, dict):
            logging.warning("Ignoring invalid /voice_nav_events payload: expected object")
            return

        try:
            self._handle_nav_event(event_payload)
        except Exception:
            logging.exception("Failed to process /voice_nav_events payload")

    def _publish_goal(
        self,
        destination_id: str,
        request_source: str,
        confidence: float,
        nav_request_id: str,
    ) -> None:
        destination = self.destinations[destination_id]
        pose = {
            "header": {
                "stamp": _now_stamp(),
                "frame_id": destination.frame_id,
            },
            "pose": {
                "position": {"x": destination.x, "y": destination.y, "z": 0.0},
                "orientation": _to_quaternion(destination.yaw_rad),
            },
        }
        self.raw_connector.send_message(
            topic_name=self.goal_topic,
            topic_type="geometry_msgs/PoseStamped",
            payload=pose,
        )

        self._set_nav_active(destination_id, nav_request_id)

        self._emit_event(
            "nav_start",
            nav_request_id=nav_request_id,
            destination_id=destination.dest_id,
            destination_name=destination.name,
            request_source=request_source,
            confidence=round(confidence, 3),
        )

    def _handle_utterance(self, utterance: str) -> None:
        with self._lock:
            mode = self._mode
            clarify_candidates = list(self._clarify_candidates)
            clarify_turn = self._clarify_turn

        if mode in {"AWAITING_NAV_RESULT", "AWAITING_ACK_PLAYBACK"}:
            logging.info("Ignoring utterance while navigation turn is active: %s", utterance)
            return

        if mode == "AWAITING_CLARIFICATION":
            selected, confidence = self._parse_clarification(utterance, clarify_candidates)
            if selected and confidence >= self.nav_intent_confidence_threshold:
                self._request_nav_ack(
                    destination_id=selected,
                    request_source="clarification",
                    confidence=confidence,
                )
                return

            next_turn = clarify_turn + 1
            if next_turn > self.max_clarify_turns:
                self._emit_event(
                    "nav_clarification_timeout",
                    utterance=utterance,
                    reason="clarification_attempts_exceeded",
                    last_candidates=self._candidate_payload(clarify_candidates),
                )
                self._reset_to_idle()
                return

            with self._lock:
                self._clarify_turn = next_turn
                # Start timeout after spoken clarification prompt completes.
                self._clarify_deadline = 0.0
                candidates_payload = self._candidate_payload(self._clarify_candidates)

            self._emit_event(
                "nav_clarification_needed",
                utterance=utterance,
                candidates=candidates_payload,
                reason="clarification_reply_unresolved",
                turn=next_turn,
                max_turns=self.max_clarify_turns,
            )
            return

        if self._looks_like_navigation_request(utterance):
            all_dest_ids = list(self.destinations.keys())
            direct_match = self._resolve_by_number_or_alias(utterance, all_dest_ids)
            if direct_match is not None:
                self._request_nav_ack(
                    destination_id=direct_match,
                    request_source="heuristic_direct",
                    confidence=0.9,
                )
                return

            heuristic_candidates = self._rank_candidates(utterance)
            if heuristic_candidates:
                self._begin_clarification(
                    utterance=utterance,
                    candidate_ids=heuristic_candidates,
                    reason="heuristic_navigation_request",
                )
                return

        parsed = self._parse_intent(utterance)
        intent = str(parsed.get("intent", "none"))
        if intent != "navigate" and not self._looks_like_navigation_request(utterance):
            return

        destination_id = parsed.get("destination_id")
        confidence = float(parsed.get("confidence", 0.0))

        if isinstance(destination_id, str) and destination_id in self.destinations:
            if confidence >= self.nav_intent_confidence_threshold:
                self._request_nav_ack(
                    destination_id=destination_id,
                    request_source="llm_direct",
                    confidence=confidence,
                )
                return

        candidates: list[str] = []
        for row in parsed.get("alternatives", []):
            if not isinstance(row, dict):
                continue
            alt_id = row.get("destination_id")
            if isinstance(alt_id, str) and alt_id in self.destinations and alt_id not in candidates:
                candidates.append(alt_id)

        for dest_id in self._rank_candidates(utterance):
            if dest_id not in candidates:
                candidates.append(dest_id)
            if len(candidates) >= self.max_options:
                break

        if not candidates:
            self._emit_event(
                "nav_unresolved",
                utterance=utterance,
                reason="no_destination_candidates",
            )
            return

        reason = str(parsed.get("reason") or "low_confidence_or_ambiguous")
        self._begin_clarification(utterance, candidates, reason)

    def _goal_uuid_from_status(self, status: dict[str, Any]) -> str | None:
        goal_info = status.get("goal_info", {})
        goal_id = goal_info.get("goal_id", {}) if isinstance(goal_info, dict) else {}
        uuid_raw = goal_id.get("uuid") if isinstance(goal_id, dict) else None

        if isinstance(uuid_raw, list):
            ints = []
            for item in uuid_raw:
                try:
                    value = int(item)
                except (TypeError, ValueError):
                    return None
                ints.append(value & 0xFF)
            if not ints:
                return None
            return "".join(f"{item:02x}" for item in ints)

        if isinstance(uuid_raw, str):
            return uuid_raw.strip() or None

        return None

    def _goal_stamp_secs_from_status(self, status: dict[str, Any]) -> float | None:
        goal_info = status.get("goal_info", {})
        if not isinstance(goal_info, dict):
            return None
        stamp = goal_info.get("stamp", {})
        if not isinstance(stamp, dict):
            return None
        try:
            sec = int(stamp.get("sec", 0))
            nanosec = int(stamp.get("nanosec", 0))
        except (TypeError, ValueError):
            return None
        if sec <= 0:
            return None
        return float(sec) + (float(nanosec) / 1_000_000_000.0)

    def _feedback_distance_to_goal(self, payload: dict[str, Any], destination: Destination) -> float | None:
        fb = payload.get("feedback")
        if not isinstance(fb, dict):
            fb = payload if isinstance(payload, dict) else {}

        for key in ("distance_remaining", "remaining_distance", "distance_to_goal"):
            try:
                value = fb.get(key)
            except Exception:
                value = None
            try:
                if value is not None:
                    return float(value)
            except (TypeError, ValueError):
                pass

        current_pose = fb.get("current_pose", {})
        if not isinstance(current_pose, dict):
            return None
        pose = current_pose.get("pose", {})
        if not isinstance(pose, dict):
            return None
        position = pose.get("position", {})
        if not isinstance(position, dict):
            return None

        try:
            x = float(position.get("x"))
            y = float(position.get("y"))
        except (TypeError, ValueError):
            return None

        return math.hypot(destination.x - x, destination.y - y)

    def _handle_feedback(self, payload: dict[str, Any]) -> None:
        with self._lock:
            if (
                self._mode != "AWAITING_NAV_RESULT"
                or not self._active_destination_id
                or not self._active_nav_request_id
            ):
                return
            destination = self.destinations[self._active_destination_id]
            dist = self._feedback_distance_to_goal(payload, destination)
            if dist is None:
                return

            self._active_seen_executing = True
            if dist <= self.arrival_radius_m:
                if not self._active_reached_proximity:
                    logging.info(
                        "Nav proximity reached (destination=%s distance=%.3fm radius=%.3fm).",
                        destination.name,
                        dist,
                        self.arrival_radius_m,
                    )
                self._active_reached_proximity = True

    def _is_rosout_in_active_window_locked(self, now_mono: float) -> bool:
        if (
            self._mode != "AWAITING_NAV_RESULT"
            or not self._active_nav_request_id
            or self._active_goal_started_at <= 0.0
            or now_mono < self._active_goal_started_at
        ):
            return False

        if self._active_pending_terminal_since > 0.0:
            if self.nav_result_wait_s <= 0.0:
                return True
            return now_mono <= (self._active_pending_terminal_since + self.nav_result_wait_s)

        if self.rosout_success_window_s <= 0.0:
            return True
        return (now_mono - self._active_goal_started_at) <= self.rosout_success_window_s

    def _classify_rosout_signal(self, payload: dict[str, Any]) -> tuple[str, str] | None:
        node_name = str(payload.get("name", "")).strip().lower()
        msg = str(payload.get("msg", "") or payload.get("message", "")).strip().lower()
        if not node_name or not msg:
            return None

        if ("bt_navigator" in node_name and "navigation succeeded" in msg) or (
            "controller_server" in node_name and "reached the goal" in msg
        ):
            return "success", node_name

        if (
            "bt_navigator" in node_name
            and any(token in msg for token in ("failed", "canceled"))
        ) or ("controller_server" in node_name and "failed" in msg):
            return "failure_hint", node_name

        return None

    def _finish_active_nav_locked(
        self,
        *,
        event_type: str,
        status_code: int,
        status_text: str,
        resolved_by: str,
        inferred_result: str = "",
    ) -> tuple[str, dict[str, Any]] | None:
        if (
            self._mode != "AWAITING_NAV_RESULT"
            or not self._active_destination_id
            or not self._active_nav_request_id
        ):
            return None

        nav_request_id = self._active_nav_request_id
        destination_id = self._active_destination_id
        destination = self.destinations[destination_id]

        event_payload: dict[str, Any] = {
            "destination_id": destination_id,
            "destination_name": destination.name,
            "goal_uuid": self._active_goal_uuid,
            "status_code": int(status_code),
            "status_text": status_text,
            "resolved_by": resolved_by,
        }
        if inferred_result:
            event_payload["inferred_result"] = inferred_result

        self._mode = "IDLE"
        self._active_nav_request_id = None
        self._active_destination_id = None
        self._active_goal_uuid = None
        self._active_goal_sent_wall_s = 0.0
        self._active_goal_started_at = 0.0
        self._active_seen_executing = False
        self._active_pending_terminal_code = None
        self._active_pending_terminal_uuid = None
        self._active_pending_terminal_since = 0.0
        self._active_reached_proximity = False

        return nav_request_id, event_payload

    def _handle_rosout(self, payload: dict[str, Any]) -> None:
        event_type: str | None = None
        resolved: tuple[str, dict[str, Any]] | None = None
        signal = self._classify_rosout_signal(payload)
        if signal is None:
            return
        signal_kind, signal_source = signal

        with self._lock:
            if not self._is_rosout_in_active_window_locked(time.monotonic()):
                return
            if (
                self._mode != "AWAITING_NAV_RESULT"
                or not self._active_destination_id
                or not self._active_nav_request_id
            ):
                return

            if signal_kind == "success" and self.use_rosout_success:
                event_type = "nav_succeeded"
                resolved = self._finish_active_nav_locked(
                    event_type=event_type,
                    status_code=STATUS_SUCCEEDED,
                    status_text="succeeded_by_rosout",
                    resolved_by="rosout_success",
                )
            elif signal_kind == "failure_hint" and self._active_pending_terminal_code == STATUS_CANCELED:
                event_type = "nav_canceled"
                resolved = self._finish_active_nav_locked(
                    event_type=event_type,
                    status_code=STATUS_CANCELED,
                    status_text="canceled",
                    resolved_by="rosout_failure_hint",
                )
            elif signal_kind == "failure_hint" and self._active_pending_terminal_code == STATUS_ABORTED:
                event_type = "nav_failed"
                resolved = self._finish_active_nav_locked(
                    event_type=event_type,
                    status_code=STATUS_ABORTED,
                    status_text="aborted",
                    resolved_by="rosout_failure_hint",
                )

        if event_type and resolved is not None:
            nav_request_id, event_payload = resolved
            logging.info(
                "Nav terminal resolved resolved_by=%s request=%s status=%s inferred=%s source=%s",
                event_payload.get("resolved_by", ""),
                nav_request_id,
                event_payload.get("status_text", ""),
                event_payload.get("inferred_result", ""),
                signal_source,
            )
            self._emit_event(event_type, nav_request_id=nav_request_id, **event_payload)

    def _pick_status_entry(
        self,
        status_list: list[dict[str, Any]],
        *,
        allow_terminal: bool,
        min_goal_stamp_s: float | None = None,
    ) -> dict[str, Any] | None:
        candidates: list[tuple[float, int, dict[str, Any]]] = []
        for idx, row in enumerate(status_list):
            if not isinstance(row, dict):
                continue
            try:
                code = int(row.get("status", 0))
            except (TypeError, ValueError):
                continue
            valid_codes = {
                STATUS_ACCEPTED,
                STATUS_EXECUTING,
                STATUS_CANCELING,
            }
            if allow_terminal:
                valid_codes.update({STATUS_SUCCEEDED, STATUS_CANCELED, STATUS_ABORTED})
            if code in valid_codes:
                stamp_s = self._goal_stamp_secs_from_status(row)
                if min_goal_stamp_s is not None:
                    if stamp_s is None or stamp_s < min_goal_stamp_s:
                        continue
                stamp_key = stamp_s if stamp_s is not None else -1.0
                candidates.append((stamp_key, idx, row))
        if not candidates:
            return None
        candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)
        return candidates[0][2]

    def _find_entry_by_uuid(
        self, status_list: list[dict[str, Any]], goal_uuid: str
    ) -> dict[str, Any] | None:
        best: tuple[float, int, dict[str, Any]] | None = None
        for row in status_list:
            if not isinstance(row, dict):
                continue
            row_uuid = self._goal_uuid_from_status(row)
            if row_uuid == goal_uuid:
                stamp_s = self._goal_stamp_secs_from_status(row)
                stamp_key = stamp_s if stamp_s is not None else -1.0
                try:
                    code = int(row.get("status", 0))
                except (TypeError, ValueError):
                    code = 0
                # Prefer newer stamps, and secondarily higher status code progression.
                if best is None or (stamp_key, code) > (best[0], best[1]):
                    best = (stamp_key, code, row)
        if best is None:
            return None
        return best[2]

    def _handle_status(self, payload: dict[str, Any]) -> None:
        status_list = payload.get("status_list")
        if not isinstance(status_list, list) or not status_list:
            return

        event_type: str | None = None
        event_payload: dict[str, Any] = {}

        with self._lock:
            if (
                self._mode != "AWAITING_NAV_RESULT"
                or not self._active_destination_id
                or not self._active_nav_request_id
            ):
                return

            nav_request_id = self._active_nav_request_id
            destination_id = self._active_destination_id
            destination = self.destinations[destination_id]

            entry: dict[str, Any] | None = None
            if self._active_goal_uuid:
                entry = self._find_entry_by_uuid(status_list, self._active_goal_uuid)
            else:
                # Before goal UUID is latched, ignore terminal-only snapshots.
                # This avoids false nav_failed from stale status entries of older goals.
                min_stamp_s = (
                    self._active_goal_sent_wall_s - 1.0
                    if self._active_goal_sent_wall_s > 0.0
                    else None
                )
                entry = self._pick_status_entry(
                    status_list,
                    allow_terminal=False,
                    min_goal_stamp_s=min_stamp_s,
                )
                if (
                    entry is None
                    and self._active_goal_started_at > 0.0
                    and (time.monotonic() - self._active_goal_started_at) > self.nav_fail_grace_s
                ):
                    # Fallback for stacks that omit usable goal stamps in status rows.
                    entry = self._pick_status_entry(
                        status_list,
                        allow_terminal=False,
                        min_goal_stamp_s=None,
                    )
                if entry is not None:
                    self._active_goal_uuid = self._goal_uuid_from_status(entry)

            if entry is None:
                return

            try:
                code = int(entry.get("status", 0))
            except (TypeError, ValueError):
                return

            current_uuid = self._goal_uuid_from_status(entry)
            if current_uuid and not self._active_goal_uuid:
                self._active_goal_uuid = current_uuid

            if code == STATUS_EXECUTING:
                self._active_seen_executing = True
                self._active_pending_terminal_code = None
                self._active_pending_terminal_uuid = None
                self._active_pending_terminal_since = 0.0

            if code not in TERMINAL_STATUSES:
                return

            now = time.monotonic()
            elapsed = (
                now - self._active_goal_started_at
                if self._active_goal_started_at > 0.0
                else 0.0
            )

            terminal_failure_like = code in {STATUS_CANCELED, STATUS_ABORTED}

            # Never announce failure/cancel instantly from a single early terminal status.
            # Wait until we've seen execution progress or grace time has passed.
            if terminal_failure_like and (
                (not self._active_seen_executing) and elapsed < self.nav_fail_grace_s
            ):
                logging.warning(
                    "Ignoring early terminal nav status=%s before execution (uuid=%s elapsed=%.2fs).",
                    _status_name(code),
                    current_uuid or self._active_goal_uuid or "unknown",
                    elapsed,
                )
                return

            # Require one stable repeat for terminal events to avoid stale/foreign status spikes.
            if terminal_failure_like:
                pending_uuid = current_uuid or self._active_goal_uuid or ""
                if (
                    self._active_pending_terminal_code != code
                    or self._active_pending_terminal_uuid != pending_uuid
                ):
                    self._active_pending_terminal_code = code
                    self._active_pending_terminal_uuid = pending_uuid
                    self._active_pending_terminal_since = now
                    logging.warning(
                        "Pending terminal nav status=%s (uuid=%s); waiting %.2fs for confirmation.",
                        _status_name(code),
                        pending_uuid or "unknown",
                        self.nav_terminal_confirm_s,
                    )
                    return
                if (now - self._active_pending_terminal_since) < self.nav_terminal_confirm_s:
                    return

            if code == STATUS_SUCCEEDED:
                event_type = "nav_succeeded"
                resolved = self._finish_active_nav_locked(
                    event_type=event_type,
                    status_code=code,
                    status_text="succeeded",
                    resolved_by="status",
                )
                if resolved is not None:
                    nav_request_id, event_payload = resolved
            else:
                # For canceled/aborted, do not fail immediately.
                # Wait for rosout success/failure hints, with watchdog timeout fallback.
                pending_uuid = current_uuid or self._active_goal_uuid or ""
                if (
                    self._active_pending_terminal_code != code
                    or self._active_pending_terminal_uuid != pending_uuid
                ):
                    self._active_pending_terminal_code = code
                    self._active_pending_terminal_uuid = pending_uuid
                    self._active_pending_terminal_since = now
                    logging.warning(
                        "Terminal nav status pending rosout confirmation status=%s (uuid=%s).",
                        _status_name(code),
                        pending_uuid or "unknown",
                    )
                return

        if event_type is not None:
            logging.info(
                "Nav terminal resolved resolved_by=%s request=%s destination=%s status=%s inferred=%s goal_uuid=%s",
                event_payload.get("resolved_by", ""),
                nav_request_id,
                event_payload.get("destination_name", destination_id),
                event_payload.get("status_text", "unknown"),
                event_payload.get("inferred_result", ""),
                event_payload.get("goal_uuid", ""),
            )
            self._emit_event(event_type, nav_request_id=nav_request_id, **event_payload)

    def _on_from_human_raw(self, payload: dict[str, Any]) -> None:
        utterance = str(payload.get("data", "")).strip()
        if not utterance:
            return
        self._command_queue.put(utterance)

    def _on_nav_status(self, payload: dict[str, Any]) -> None:
        try:
            self._handle_status(payload)
        except Exception:
            logging.exception("Failed to process nav status payload")

    def _on_nav_feedback(self, payload: dict[str, Any]) -> None:
        try:
            self._handle_feedback(payload)
        except Exception:
            logging.exception("Failed to process nav feedback payload")

    def _on_rosout(self, payload: dict[str, Any]) -> None:
        try:
            self._handle_rosout(payload)
        except Exception:
            logging.exception("Failed to process /rosout payload")

    def _worker_loop(self) -> None:
        while not self._stop.is_set():
            try:
                utterance = self._command_queue.get(timeout=0.1)
            except Empty:
                continue

            try:
                self._handle_utterance(utterance)
            except Exception:
                logging.exception("Failed to handle utterance: %s", utterance)

    def _watchdog_loop(self) -> None:
        while not self._stop.wait(timeout=0.2):
            timed_out_payload: dict[str, Any] | None = None
            ack_timed_out = False
            nav_terminal_fallback: tuple[str, str, dict[str, Any]] | None = None
            with self._lock:
                if self._mode != "AWAITING_CLARIFICATION":
                    if (
                        self._mode == "AWAITING_ACK_PLAYBACK"
                        and self._pending_ack_deadline > 0.0
                        and time.monotonic() > self._pending_ack_deadline
                    ):
                        ack_timed_out = True
                    if (
                        self._mode == "AWAITING_NAV_RESULT"
                        and self._active_pending_terminal_code is not None
                        and self._active_pending_terminal_since > 0.0
                        and self.nav_result_wait_s > 0.0
                        and (time.monotonic() - self._active_pending_terminal_since) > self.nav_result_wait_s
                    ):
                        term_code = int(self._active_pending_terminal_code)
                        if self._active_reached_proximity:
                            event_type = "nav_succeeded"
                            status_text = "succeeded_by_proximity_timeout"
                            inferred = "proximity_timeout"
                        elif term_code == STATUS_CANCELED:
                            event_type = "nav_canceled"
                            status_text = "canceled_timeout"
                            inferred = "terminal_timeout"
                        else:
                            event_type = "nav_failed"
                            status_text = "aborted_timeout"
                            inferred = "terminal_timeout"
                        resolved = self._finish_active_nav_locked(
                            event_type=event_type,
                            status_code=term_code,
                            status_text=status_text,
                            resolved_by=(
                                "proximity_timeout"
                                if self._active_reached_proximity
                                else "terminal_timeout_failure"
                            ),
                            inferred_result=inferred,
                        )
                        if resolved is not None:
                            nav_request_id, event_payload = resolved
                            nav_terminal_fallback = (event_type, nav_request_id, event_payload)
                else:
                    if self._clarify_deadline <= 0:
                        continue
                    if time.monotonic() <= self._clarify_deadline:
                        continue

                    timed_out_payload = {
                        "utterance": self._clarify_utterance,
                        "last_candidates": self._candidate_payload(self._clarify_candidates),
                        "reason": "clarification_timeout",
                    }
                    self._mode = "IDLE"
                    self._clarify_utterance = ""
                    self._clarify_candidates = []
                    self._clarify_turn = 0
                    self._clarify_deadline = 0.0

            if timed_out_payload is not None:
                self._emit_event("nav_clarification_timeout", **timed_out_payload)
            if ack_timed_out:
                self._retry_or_abort_ack(reason="ack_timeout")
            if nav_terminal_fallback is not None:
                event_type, nav_request_id, event_payload = nav_terminal_fallback
                logging.warning(
                    "Nav terminal fallback used resolved_by=%s request=%s status=%s inferred=%s",
                    event_payload.get("resolved_by", ""),
                    nav_request_id,
                    event_payload.get("status_text", ""),
                    event_payload.get("inferred_result", ""),
                )
                self._emit_event(event_type, nav_request_id=nav_request_id, **event_payload)

    def run(self) -> None:
        if not os.getenv("OPENAI_API_KEY"):
            raise RuntimeError("OPENAI_API_KEY is required for navigation intent routing.")

        self.raw_connector.connect()
        self.raw_connector.register_callback(
            self.from_human_topic,
            "std_msgs/String",
            self._on_from_human_raw,
        )
        self.raw_connector.register_callback(
            self.nav_status_topic,
            "action_msgs/GoalStatusArray",
            self._on_nav_status,
        )
        self.raw_connector.register_callback(
            self.nav_feedback_topic,
            "nav2_msgs/action/NavigateToPose_FeedbackMessage",
            self._on_nav_feedback,
        )
        self.raw_connector.register_callback(
            self.rosout_topic,
            "rcl_interfaces/Log",
            self._on_rosout,
        )
        self.raw_connector.register_callback(
            self.nav_events_topic,
            "std_msgs/String",
            self._on_nav_event_raw,
        )

        self._worker.start()
        self._watchdog.start()

        logging.info(
            "Nav intent router ready (input=%s, goal=%s, status=%s, feedback=%s, rosout=%s, events=%s, clarify_timeout=%.1fs, ack_timeout=%.1fs, ack_retries=%s, use_rosout_success=%s, rosout_window=%.1fs)",
            self.from_human_topic,
            self.goal_topic,
            self.nav_status_topic,
            self.nav_feedback_topic,
            self.rosout_topic,
            self.nav_events_topic,
            self.clarify_timeout_s,
            self.ack_timeout_s,
            self.max_ack_retries,
            self.use_rosout_success,
            self.rosout_success_window_s,
        )

        try:
            while not self._stop.wait(timeout=0.25):
                pass
        finally:
            self.stop()

    def stop(self) -> None:
        self._stop.set()
        if self._worker.is_alive():
            self._worker.join(timeout=2.0)
        if self._watchdog.is_alive():
            self._watchdog.join(timeout=2.0)
        self.raw_connector.shutdown()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")

    router = NavIntentRouter()
    shutdown_state = {"done": False}

    def _shutdown(*_: object) -> None:
        if shutdown_state["done"]:
            return
        shutdown_state["done"] = True
        with contextlib.suppress(Exception):
            router.stop()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    try:
        router.run()
    except KeyboardInterrupt:
        pass
    finally:
        _shutdown()

    sys.exit(0)


if __name__ == "__main__":
    main()
