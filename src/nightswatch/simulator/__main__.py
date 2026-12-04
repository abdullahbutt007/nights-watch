"""Command line: python -m nightswatch.simulator --help"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

from ..config import DATA_DIR, load_config
from .engine import Simulation
from .sinks import JsonlSink, KafkaSink, NullSink


def parse_duration(text: str) -> int:
    """'90' -> 90 minutes, '30m', '8h', '2d'."""
    m = re.fullmatch(r"(\d+)([mhd]?)", text.strip().lower())
    if not m:
        raise argparse.ArgumentTypeError(f"bad duration: {text!r} (try 30m, 8h, 2d)")
    n, unit = int(m.group(1)), m.group(2) or "m"
    return n * {"m": 1, "h": 60, "d": 1440}[unit]


def main(argv=None) -> int:
    p = argparse.ArgumentParser(
        prog="nightswatch.simulator", description="Simulate Meridian Logistics' security telemetry (with attacks)."
    )
    p.add_argument("--sink", choices=["kafka", "jsonl", "null"], default="kafka")
    p.add_argument("--duration", type=parse_duration, default="8h", help="simulated time to run: 30m, 8h, 2d")
    p.add_argument(
        "--speed",
        type=float,
        default=60.0,
        help="simulated minutes per real minute (60 = 1 sim-minute/sec, 0 = as fast as possible)",
    )
    p.add_argument("--rate-scale", type=float, default=None, help="multiply event volume (load testing)")
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--start", default=None, help="simulated start, e.g. 2026-12-07T07:30:00")
    p.add_argument("--out", type=Path, default=DATA_DIR / "sample", help="output dir for --sink jsonl")
    p.add_argument("--config", type=Path, default=None)
    p.add_argument(
        "--scenario", type=Path, default=None, help="YAML overriding parts of the config, e.g. scenarios/demo.yaml"
    )
    args = p.parse_args(argv)

    cfg = load_config(args.config)
    if args.scenario:
        overrides = load_config(args.scenario)
        for section, values in overrides.items():
            if isinstance(values, dict):
                cfg.setdefault(section, {}).update(values)
            else:
                cfg[section] = values
    if args.rate_scale is not None:
        cfg["rates"]["scale"] = args.rate_scale
    topics = cfg["kafka"]["topics"]

    if args.sink == "kafka":
        sink = KafkaSink(topics, cfg["kafka"]["bootstrap_servers"], cfg["kafka"]["schema_registry_url"])
    elif args.sink == "jsonl":
        sink = JsonlSink(topics, args.out)
    else:
        sink = NullSink(topics)

    sim = Simulation(cfg, sink, seed=args.seed, start=args.start)
    print(
        f"Night's Watch simulator — {sim.company.name}: {len(sim.company.employees)} employees, "
        f"{len(sim.company.servers)} servers | sink={args.sink} | {args.duration} sim-min at speed {args.speed}"
    )
    summary = sim.run(args.duration, speed=args.speed)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
