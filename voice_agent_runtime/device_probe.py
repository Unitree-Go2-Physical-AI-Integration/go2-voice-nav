"""Audio device probing utility for microphone selection."""

from __future__ import annotations

import argparse
import sys

import sounddevice as sd


def main() -> int:
    parser = argparse.ArgumentParser(description="List audio devices and validate a mic name")
    parser.add_argument(
        "--name",
        default="",
        help="Optional device name substring to validate",
    )
    args = parser.parse_args()

    devices = sd.query_devices()
    print("Detected audio devices:")
    for idx, dev in enumerate(devices):
        print(
            f"[{idx}] {dev['name']} | in={dev['max_input_channels']} out={dev['max_output_channels']}"
        )

    if args.name:
        target = args.name.lower().strip()
        matched = [d for d in devices if target in d["name"].lower()]
        if not matched:
            print(f"\nNo device matched: '{args.name}'")
            return 1
        print(f"\nMatched {len(matched)} device(s) for '{args.name}':")
        for dev in matched:
            print(f"- {dev['name']}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
