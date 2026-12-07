"""Attack injection. Each attack is a small state machine that emits events minute by minute
and, when finished, produces a ground-truth label.

Detection (Stage 5) never sees these labels — they exist only to measure how well it works.
"""

from __future__ import annotations

import random
import string
from datetime import datetime, timedelta

from .company import Company, Employee, deterministic_public_ip
from .events import Event, EventFactory

EXFIL_DOMAIN = "upload.sharevault-transfer.io"  # fictional
C2_WORDS = ["metrics", "telemetry", "cdn-sync", "status-check", "edge-cache", "update-svc"]


class Attack:
    attack_type = "base"

    def __init__(
        self,
        attack_id: str,
        start: datetime,
        duration_min: int,
        actor: str,
        rng: random.Random,
        f: EventFactory,
        company: Company,
    ):
        self.attack_id = attack_id
        self.start = start
        self.end = start + timedelta(minutes=duration_min)
        self.actor = actor
        self.rng = rng
        self.f = f
        self.c = company
        self.targets: set[str] = set()
        self.event_count = 0
        self.description = ""

    def finished(self, minute: datetime) -> bool:
        return minute >= self.end

    def at(self, minute: datetime) -> datetime:
        return minute + timedelta(seconds=self.rng.uniform(0, 59.999))

    def step(self, minute: datetime) -> list[Event]:
        events = self._step(minute)
        self.event_count += len(events)
        return events

    def _step(self, minute: datetime) -> list[Event]:  # pragma: no cover - overridden
        raise NotImplementedError

    def ground_truth(self) -> dict:
        return {
            "attack_id": self.attack_id,
            "attack_type": self.attack_type,
            "start_ts_ms": int(self.start.timestamp() * 1000),
            "end_ts_ms": int(self.end.timestamp() * 1000),
            "actor": self.actor,
            "targets": sorted(self.targets),
            "event_count": self.event_count,
            "description": self.description,
        }


class BruteForce(Attack):
    """Low-and-slow password spray against the VPN from one outside IP.

    A few guesses a minute, spread over several real usernames (plus the usual generic ones), so no
    single account racks up a wall of failures. Sometimes the main target's password falls at the end.
    """

    attack_type = "brute_force"

    def __init__(self, *a, victim: Employee, **kw):
        super().__init__(*a, **kw)
        self.victim = victim
        self.succeeds = self.rng.random() < 0.4
        others = [e.username for e in self.c.employees if e is not victim]
        self.usernames = [victim.username] + self.rng.sample(others, 5) + ["admin", "backup"]
        self.targets.update(self.usernames)
        self.description = (
            f"Password spray against the VPN from {self.actor}: {len(self.usernames)} accounts, "
            f"focused on '{victim.username}'" + ("; succeeded at the end" if self.succeeds else "; no successful login")
        )

    def _step(self, minute):
        out = []
        last_minute = minute + timedelta(minutes=1) >= self.end
        for _ in range(self.rng.choice([1, 2, 2, 3, 4])):
            user = self.victim.username if self.rng.random() < 0.4 else self.rng.choice(self.usernames)
            t = self.at(minute)
            out.append(
                self.f.auth(
                    t,
                    log_source="vpn-gw01",
                    user=user,
                    src_ip=self.actor,
                    src_host=None,
                    dest_host="vpn-gw01",
                    method="vpn",
                    success=False,
                    reason="bad_password" if user != "admin" else "unknown_user",
                    key=self.actor,
                )
            )
            out.append(
                self.f.flow(
                    t,
                    src_ip=self.actor,
                    dst_ip=self.c.servers["vpn-gw01"].ip,
                    dst_port=443,
                    bytes_out=self.rng.randint(900, 2400),
                    bytes_in=self.rng.randint(400, 1200),
                    duration_ms=self.rng.randint(80, 400),
                    src_hostname=None,
                    key=self.actor,
                )
            )
        if last_minute and self.succeeds:
            out.append(
                self.f.auth(
                    minute + timedelta(seconds=59.9),
                    log_source="vpn-gw01",
                    user=self.victim.username,
                    src_ip=self.actor,
                    src_host=None,
                    dest_host="vpn-gw01",
                    method="vpn",
                    success=True,
                    key=self.actor,
                )
            )
        return out


class InsiderExfil(Attack):
    """An employee quietly reads files out of hours, including ONE share outside their department,
    and drip-feeds them to an outside file-transfer site in modest uploads."""

    attack_type = "insider_exfil"

    def __init__(self, *a, insider: Employee, **kw):
        super().__init__(*a, **kw)
        self.e = insider
        self.src_ip = insider.vpn_ip or insider.ip
        self.exfil_ip = deterministic_public_ip(EXFIL_DOMAIN)
        foreign = [s for s in ("finance", "hr", "sales", "engineering") if s not in insider.shares]
        self.foreign_share = self.rng.choice(foreign)
        self.targets.update({EXFIL_DOMAIN, self.exfil_ip, insider.hostname, f"share:{self.foreign_share}"})
        self.description = (
            f"'{insider.username}' ({insider.hostname}) read files out of hours, including the "
            f"{self.foreign_share} share, and uploaded them to {EXFIL_DOMAIN}"
        )
        self._started = False
        self._next_upload = self.start + timedelta(minutes=self.rng.randint(4, 8))

    def _step(self, minute):
        out = []
        if not self._started:
            self._started = True
            t = self.at(minute)
            out.append(
                self.f.auth(
                    t,
                    log_source="dc01",
                    user=self.e.username,
                    src_ip=self.src_ip,
                    src_host=self.e.hostname,
                    dest_host="dc01",
                    method="kerberos",
                    success=True,
                )
            )
            out.append(
                self.f.dns(
                    t + timedelta(seconds=3),
                    client_ip=self.src_ip,
                    query=EXFIL_DOMAIN,
                    answer=self.exfil_ip,
                    key=self.e.hostname,
                )
            )
        for _ in range(self.rng.choice([0, 1, 1, 2, 3])):
            share = self.foreign_share if self.rng.random() < 0.35 else self.e.shares[0]
            folder = self.rng.choice(self.c.share_folders[share])
            out.append(
                self.f.file(
                    self.at(minute),
                    user=self.e.username,
                    client_host=self.e.hostname,
                    share=share,
                    path=f"\\\\fs01\\{share}\\{folder}\\{self.rng.choice(['export', 'final', 'master'])}"
                    f"_{self.rng.randint(1, 400):03d}.{self.rng.choice(['xlsx', 'pdf', 'csv'])}",
                    action="READ",
                    nbytes=self.rng.randint(400_000, 8_000_000),
                )
            )
        if minute >= self._next_upload:
            self._next_upload = minute + timedelta(minutes=self.rng.randint(5, 10))
            out.append(
                self.f.flow(
                    self.at(minute),
                    src_ip=self.src_ip,
                    dst_ip=self.exfil_ip,
                    dst_port=443,
                    bytes_out=self.rng.randint(12_000_000, 60_000_000),
                    bytes_in=self.rng.randint(20_000, 200_000),
                    duration_ms=self.rng.randint(8_000, 40_000),
                    src_hostname=self.e.hostname,
                    key=self.e.hostname,
                )
            )
        return out


class LateralMovement(Attack):
    """A compromised laptop probes a short list of machines on admin ports (SMB/RDP/RPC/SSH) and
    tries harvested credentials, a couple of attempts a minute rather than a sweep of the network."""

    attack_type = "lateral_movement"

    def __init__(self, *a, patient_zero: Employee, **kw):
        super().__init__(*a, **kw)
        self.p0 = patient_zero
        peers = [e for e in self.c.employees if e is not patient_zero]
        servers = list(self.c.servers.values())
        self.hitlist = [(e.ip, e.hostname) for e in self.rng.sample(peers, self.rng.randint(5, 9))]
        self.hitlist += [(s.ip, s.name) for s in self.rng.sample(servers, 2)]
        self.creds = [patient_zero.username, "svc_backup", "svc_deploy"]
        self.targets.update(name for _, name in self.hitlist)
        self.description = (
            f"{patient_zero.hostname} probed {len(self.hitlist)} machines on SMB/RDP/RPC/SSH and "
            f"attempted NTLM logins with harvested credentials"
        )

    def _step(self, minute):
        out = []
        for _ in range(self.rng.choice([0, 1, 1, 2, 3])):
            dst_ip, dst_name = self.rng.choice(self.hitlist)
            refused = self.rng.random() < 0.6
            out.append(
                self.f.flow(
                    self.at(minute),
                    src_ip=self.p0.ip,
                    dst_ip=dst_ip,
                    dst_port=self.rng.choice([445, 445, 135, 3389, 22]),
                    bytes_out=self.rng.randint(60, 400),
                    bytes_in=0 if refused else self.rng.randint(200, 4000),
                    duration_ms=self.rng.randint(1, 30),
                    src_hostname=self.p0.hostname,
                    key=self.p0.hostname,
                )
            )
            if not refused and self.rng.random() < 0.5:
                out.append(
                    self.f.auth(
                        self.at(minute),
                        log_source="dc01",
                        user=self.rng.choice(self.creds),
                        src_ip=self.p0.ip,
                        src_host=self.p0.hostname,
                        dest_host=dst_name,
                        method="ntlm",
                        success=self.rng.random() < 0.3,
                        reason="bad_password",
                    )
                )
        return out


class DnsBeaconing(Attack):
    """Malware phones home every few minutes with jitter, via encoded subdomains of one domain.

    Mostly ordinary A lookups (only some TXT), so the record type alone gives nothing away: the
    tell is the rhythm, and a stream of never-repeating subdomains under a brand-new domain.
    """

    attack_type = "dns_beaconing"

    def __init__(self, *a, host: Employee, **kw):
        super().__init__(*a, **kw)
        self.h = host
        self.c2_domain = f"{self.rng.choice(C2_WORDS)}-{self.rng.randint(10, 99)}.net"
        self.c2_ip = deterministic_public_ip(self.c2_domain)
        self.period_s = self.rng.randint(120, 300)
        self._next = self.start + timedelta(seconds=self.rng.uniform(0, 59))
        self.targets.update({self.c2_domain, self.c2_ip, host.hostname})
        self.description = (
            f"{host.hostname} beaconing to command-and-control domain {self.c2_domain} "
            f"every ~{self.period_s // 60} min (with jitter)"
        )

    def _step(self, minute):
        out = []
        alphabet = string.ascii_lowercase + "234567"
        while self._next < minute + timedelta(minutes=1):
            t = max(self._next, minute)
            sub = "".join(self.rng.choice(alphabet) for _ in range(self.rng.randint(10, 16)))
            txt = self.rng.random() < 0.3
            out.append(
                self.f.dns(
                    t,
                    client_ip=self.h.ip,
                    query=f"{sub}.{self.c2_domain}",
                    answer=None if txt else self.c2_ip,
                    qtype="TXT" if txt else "A",
                    key=self.h.hostname,
                )
            )
            out.append(
                self.f.flow(
                    t + timedelta(milliseconds=self.rng.randint(40, 300)),
                    src_ip=self.h.ip,
                    dst_ip=self.c2_ip,
                    dst_port=443,
                    bytes_out=self.rng.randint(300, 900),
                    bytes_in=self.rng.randint(200, 600),
                    duration_ms=self.rng.randint(60, 250),
                    src_hostname=self.h.hostname,
                    key=self.h.hostname,
                )
            )
            self._next += timedelta(seconds=self.period_s * self.rng.uniform(0.75, 1.25))
        return out


class AttackScheduler:
    """Decides when attacks start, runs the active ones, and hands back finished ground truth."""

    def __init__(self, company: Company, factory: EventFactory, rng: random.Random, cfg: dict, sim_start: datetime):
        a = cfg["attacks"]
        self.c, self.f, self.rng = company, factory, rng
        self.rate_per_min = a["per_sim_day"] / 1440
        self.max_concurrent = a["max_concurrent"]
        self.types = a["types"]
        self.next_start = (
            sim_start + timedelta(minutes=a["first_attack_after_min"])
            if a["per_sim_day"] > 0
            else datetime.max.replace(tzinfo=sim_start.tzinfo)
        )
        # Scripted attacks (for demos): fire at exact times, ignoring the usual time windows.
        self.scripted = sorted(
            (datetime.fromisoformat(x["at"]).replace(tzinfo=sim_start.tzinfo), x["type"])
            for x in a.get("scripted") or []
        )
        self.active: list[Attack] = []
        self._n = 0

    @staticmethod
    def allowed(attack_type: str, t: datetime) -> bool:
        if attack_type == "insider_exfil":
            return 0 <= t.hour < 5
        if attack_type == "lateral_movement":
            return t.weekday() < 5 and 9 <= t.hour < 17
        return True

    def _launch(self, t: datetime, kind: str | None = None) -> Attack | None:
        if kind is None:
            options = [x for x in self.types if self.allowed(x, t)]
            if not options:
                return None
            kind = self.rng.choice(options)
        self._n += 1
        attack_id = f"ATK-{t:%Y%m%d}-{self._n:03d}"
        emp = self.rng.choice(self.c.employees)
        common = {"rng": self.rng, "f": self.f, "company": self.c}
        if kind == "brute_force":
            actor = deterministic_public_ip(f"attacker-{attack_id}")
            return BruteForce(attack_id, t, self.rng.randint(10, 25), actor, victim=emp, **common)
        if kind == "insider_exfil":
            insider = self.rng.choice([e for e in self.c.employees if e.dept in ("FIN", "ENG", "SAL")])
            return InsiderExfil(attack_id, t, self.rng.randint(30, 75), insider.username, insider=insider, **common)
        if kind == "lateral_movement":
            return LateralMovement(attack_id, t, self.rng.randint(20, 50), emp.hostname, patient_zero=emp, **common)
        return DnsBeaconing(attack_id, t, self.rng.randint(120, 360), emp.hostname, host=emp, **common)

    def step(self, minute: datetime) -> tuple[list[Event], list[dict]]:
        while self.scripted and self.scripted[0][0] <= minute:
            _, kind = self.scripted.pop(0)
            self.active.append(self._launch(minute, kind))
        if minute >= self.next_start:
            if len(self.active) < self.max_concurrent:
                attack = self._launch(minute)
                if attack:
                    self.active.append(attack)
            self.next_start = minute + timedelta(minutes=max(1, self.rng.expovariate(self.rate_per_min)))

        events, finished = [], []
        for attack in list(self.active):
            if attack.finished(minute):
                finished.append(attack.ground_truth())
                self.active.remove(attack)
            else:
                events.extend(attack.step(minute))
        return events, finished

    def flush(self, now: datetime) -> list[dict]:
        """Close out attacks still running when the simulation stops (end trimmed to now)."""
        for a in self.active:
            a.end = min(a.end, now)
        out = [a.ground_truth() for a in self.active]
        self.active.clear()
        return out
