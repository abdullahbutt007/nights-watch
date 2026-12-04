"""The simulation loop: advance the clock a minute at a time, generate, mess up, deliver."""

from __future__ import annotations

import json
import random
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from ..config import DATA_DIR
from .attacks import AttackScheduler
from .behaviour import NormalActivity
from .chaos import Chaos
from .company import build_company
from .events import EventFactory
from .sinks import BaseSink


class Simulation:
    def __init__(
        self,
        cfg: dict,
        sink: BaseSink,
        seed: int | None = None,
        start: str | None = None,
        truth_file=DATA_DIR / "ground_truth" / "attacks.jsonl",
        quiet: bool = False,
    ):
        seed = cfg["simulation"]["seed"] if seed is None else seed
        tz = ZoneInfo(cfg["company"]["timezone"])
        self.now = datetime.fromisoformat(start or cfg["simulation"]["start"]).replace(tzinfo=tz)
        self.start = self.now
        self.rng = random.Random(seed)
        self.company = build_company(cfg, cfg["company"].get("seed", seed))
        v2_from = (cfg.get("contracts") or {}).get("network_flow_v2_from")
        self.factory = EventFactory(
            self.rng, self.company.domain, datetime.fromisoformat(v2_from).replace(tzinfo=tz) if v2_from else None
        )
        self.normal = NormalActivity(self.company, self.factory, self.rng, cfg["rates"], cfg)
        self.attacks = AttackScheduler(self.company, self.factory, self.rng, cfg, self.now)
        self.chaos = Chaos(self.rng, cfg["chaos"])
        self.sink = sink
        self.truth_file = truth_file
        self.quiet = quiet
        self.truths: list[dict] = []

    def _record_truth(self, records: list[dict]) -> None:
        for rec in records:
            self.truths.append(rec)
            self.sink.send_ground_truth(rec)
            if self.truth_file:
                self.truth_file.parent.mkdir(parents=True, exist_ok=True)
                with open(self.truth_file, "a", encoding="utf-8") as fh:
                    fh.write(json.dumps(rec) + "\n")
            if not self.quiet:
                print(
                    f"  [truth] {rec['attack_id']} {rec['attack_type']:<17} {rec['event_count']:>6} events  "
                    f"— {rec['description']}"
                )

    def _log_start(self) -> None:
        for a in self.attacks.active:
            if a.start == self.now and not self.quiet:
                print(f"  [attack] {self.now:%a %H:%M} {a.attack_id} {a.attack_type} started (actor: {a.actor})")

    def run(self, minutes: int, speed: float = 60.0, report_every_s: float = 5.0) -> dict:
        """speed = simulated minutes per real minute (60 => 1 sim minute per real second). 0 = flat out."""
        real_per_minute = 60.0 / speed if speed > 0 else 0.0
        t0 = last_report = time.monotonic()
        sent_at_last = 0

        try:
            for i in range(minutes):
                tick_started = time.monotonic()
                events = self.normal.generate(self.now)
                attack_events, finished = self.attacks.step(self.now)
                self._log_start()
                events.extend(attack_events)
                for ev in self.chaos.process(events, self.now):
                    self.sink.send(ev)
                self.sink.poll()
                self._record_truth(finished)
                self.now += timedelta(minutes=1)

                if real_per_minute:
                    sleep_for = real_per_minute - (time.monotonic() - tick_started)
                    if sleep_for > 0:
                        time.sleep(sleep_for)
                now_real = time.monotonic()
                if not self.quiet and (now_real - last_report >= report_every_s or i == minutes - 1):
                    total = self._sent()
                    rate = (total - sent_at_last) / max(now_real - last_report, 1e-6)
                    print(
                        f"sim {self.now:%a %d %b %H:%M} | sent {total:>9,} | {rate:>8,.0f} ev/s | "
                        f"dlq {self.sink.counts['dlq']:>4} | active attacks {len(self.attacks.active)}"
                    )
                    last_report, sent_at_last = now_real, total
        except KeyboardInterrupt:
            print("\nStopping early — flushing late events and open attacks...")

        for ev in self.chaos.drain():
            self.sink.send(ev)
        self._record_truth(self.attacks.flush(self.now))
        self.sink.close()
        elapsed = time.monotonic() - t0
        return {
            "sim_start": self.start.isoformat(),
            "sim_end": self.now.isoformat(),
            "real_seconds": round(elapsed, 1),
            "counts": dict(self.sink.counts),
            "chaos": dict(self.chaos.stats),
            "attacks": len(self.truths),
        }

    def _sent(self) -> int:
        """Messages produced: one per event (or DLQ reject). The per-contract-version counters
        ("schema:<name>") are a breakdown of the same events, so they're not added again."""
        return sum(v for k, v in self.sink.counts.items() if k != "ground_truth" and not k.startswith("schema:"))
