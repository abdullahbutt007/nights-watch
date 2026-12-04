"""Data-quality chaos: late events, duplicates and contract-breaking records.

Real telemetry is never clean. These are the three problems every streaming pipeline
has to handle, injected at known rates so we can prove Stage 2 handles them.
"""

from __future__ import annotations

import copy
import random
from datetime import datetime, timedelta

from .events import Event

# How a broken upstream system might mangle a record, per stream.
_CORRUPTIONS = {
    "auth": [("outcome", None), ("src_ip", 0)],
    "network": [("bytes_out", "N/A"), ("dst_port", "443/tcp"), ("src_ip", None)],
    "dns": [("query", None), ("client_ip", 12345)],
    "file": [("bytes", "unknown"), ("user", None)],
}


class Chaos:
    def __init__(self, rng: random.Random, cfg: dict):
        self.rng = rng
        self.late_fraction = cfg["late_fraction"]
        self.late_max = cfg["late_max_minutes"]
        self.dup_fraction = cfg["duplicate_fraction"]
        self.bad_fraction = cfg["malformed_fraction"]
        self._held: list[tuple[datetime, Event]] = []
        self.stats = {"late": 0, "duplicate": 0, "malformed": 0}

    def _corrupt(self, ev: Event) -> Event:
        bad = copy.deepcopy(ev)
        field, value = self.rng.choice(_CORRUPTIONS[ev.stream])
        if self.rng.random() < 0.3:
            bad.value.pop(field, None)  # missing required field
        else:
            bad.value[field] = value  # wrong type / null in non-null field
        return bad

    def process(self, events: list[Event], minute: datetime) -> list[Event]:
        """Returns what actually gets delivered this minute (on-time first, then late stragglers)."""
        on_time: list[Event] = []
        for ev in events:
            r = self.rng.random()
            if r < self.late_fraction:
                release = minute + timedelta(minutes=self.rng.randint(1, self.late_max))
                self._held.append((release, ev))
                self.stats["late"] += 1
                continue
            if r < self.late_fraction + self.bad_fraction:
                on_time.append(self._corrupt(ev))
                self.stats["malformed"] += 1
                continue
            on_time.append(ev)
            if self.rng.random() < self.dup_fraction:
                on_time.append(ev)
                self.stats["duplicate"] += 1
        on_time.sort()

        due = [ev for release, ev in self._held if release <= minute]
        self._held = [(release, ev) for release, ev in self._held if release > minute]
        return on_time + due

    def drain(self) -> list[Event]:
        """Deliver anything still held back when the run ends."""
        out = [ev for _, ev in sorted(self._held, key=lambda x: x[0])]
        self._held.clear()
        return out
