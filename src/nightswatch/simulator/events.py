"""The single event type that flows from generators to sinks, plus builders for each log source."""

from __future__ import annotations

import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from . import formats


@dataclass(order=True)
class Event:
    sim_time: datetime  # when it really happened (used for ordering)
    stream: str = field(compare=False)  # auth | network | dns | file
    key: str = field(compare=False)  # Kafka key -> partitioning by device/host
    value: dict[str, Any] = field(compare=False)


class EventFactory:
    """Builds raw records exactly as each source would log them."""

    def __init__(self, rng: random.Random, domain: str):
        self.rng = rng
        self.domain = domain

    def _id(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def auth(
        self,
        t: datetime,
        *,
        log_source: str,
        user: str | None,
        src_ip: str,
        src_host: str | None,
        dest_host: str,
        method: str,
        success: bool,
        reason: str | None = None,
        key: str | None = None,
    ) -> Event:
        ts = formats.ts_syslog(t) if log_source == "bastion01" else formats.ts_iso_offset(t)
        value = {
            "event_id": self._id(),
            "ts": ts,
            "log_source": log_source,
            "user": formats.messy_user(self.rng, user, log_source, self.domain) if user else None,
            "src_ip": src_ip,
            "src_host": src_host,
            "dest_host": dest_host,
            "auth_method": method,
            "outcome": "SUCCESS" if success else "FAILURE",
            "failure_reason": None if success else (reason or "bad_password"),
            "session_id": f"s-{self.rng.getrandbits(40):010x}" if success else None,
        }
        return Event(t, "auth", key or src_host or src_ip, value)

    def flow(
        self,
        t: datetime,
        *,
        src_ip: str,
        dst_ip: str,
        dst_port: int,
        bytes_out: int,
        bytes_in: int,
        duration_ms: int,
        src_hostname: str | None,
        protocol: str = "TCP",
        hide_hostname_prob: float = 0.4,
        key: str | None = None,
    ) -> Event:
        value = {
            "event_id": self._id(),
            "ts": formats.ts_epoch_millis(t),
            "sensor": "fw-core01",
            "src_ip": src_ip,
            "src_port": self.rng.randint(49152, 65535),
            "dst_ip": dst_ip,
            "dst_port": dst_port,
            "protocol": protocol,
            "bytes_out": max(int(bytes_out), 0),
            "bytes_in": max(int(bytes_in), 0),
            "duration_ms": max(int(duration_ms), 1),
            "src_hostname": formats.messy_hostname(self.rng, src_hostname, self.domain, hide_hostname_prob)
            if src_hostname
            else None,
        }
        return Event(t, "network", key or src_hostname or src_ip, value)

    def dns(
        self,
        t: datetime,
        *,
        client_ip: str,
        query: str,
        answer: str | None,
        qtype: str = "A",
        rcode: str = "NOERROR",
        key: str | None = None,
    ) -> Event:
        value = {
            "event_id": self._id(),
            "ts": formats.ts_syslog(t),
            "resolver": "dns01",
            "client_ip": client_ip,
            "query": query,
            "qtype": qtype,
            "rcode": rcode,
            "answer": answer,
        }
        return Event(t, "dns", key or client_ip, value)

    def file(
        self,
        t: datetime,
        *,
        user: str,
        client_host: str,
        share: str,
        path: str,
        action: str,
        nbytes: int,
        key: str | None = None,
    ) -> Event:
        value = {
            "event_id": self._id(),
            "ts": formats.ts_naive_local(t),
            "server": "fs01",
            "user": user,
            "client_host": client_host,
            "share": share,
            "path": path,
            "action": action,
            "bytes": max(int(nbytes), 0),
        }
        return Event(t, "file", key or client_host, value)
