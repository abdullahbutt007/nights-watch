"""Source-specific formatting — the deliberate mess that real log pipelines have to clean up.

Each log source writes timestamps and identifiers its own way. Stage 2 (Spark) will
normalise all of this into one clean schema.
"""

from __future__ import annotations

import random
from datetime import datetime

_MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def ts_iso_offset(dt: datetime) -> str:
    """2026-12-07T08:03:12.123+00:00 — domain controller and VPN gateway."""
    return dt.isoformat(timespec="milliseconds")


def ts_epoch_millis(dt: datetime) -> str:
    """'1765094592123' — firewall flow logs."""
    return str(int(dt.timestamp() * 1000))


def ts_syslog(dt: datetime) -> str:
    """'Dec  7 08:03:12' — no year, no timezone. DNS resolver and SSH bastion."""
    return f"{_MONTHS[dt.month - 1]} {dt.day:>2} {dt:%H:%M:%S}"


def ts_naive_local(dt: datetime) -> str:
    """'2026-12-07 08:03:12' — file server audit log, local time, no offset."""
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def messy_user(rng: random.Random, username: str, source: str, domain: str) -> str:
    """Same person, written differently depending on which system logged them."""
    if source == "dc01":
        return rng.choice([f"MERIDIAN\\{username}", f"{username}@{domain}", f"MERIDIAN\\{username.upper()}"])
    if source == "vpn-gw01":
        return username[0].upper() + username[1:] if rng.random() < 0.5 else username
    return username


def messy_hostname(rng: random.Random, hostname: str, domain: str, missing_prob: float = 0.4) -> str | None:
    """FIN-L042 / fin-l042 / fin-l042.meridian.local — or missing entirely."""
    if rng.random() < missing_prob:
        return None
    return rng.choice([hostname, hostname.lower(), f"{hostname.lower()}.{domain}"])
