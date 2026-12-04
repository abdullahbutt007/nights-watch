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
    """External IP hammers the VPN with password guesses against one user. Sometimes it gets in."""

    attack_type = "brute_force"

    def __init__(self, *a, victim: Employee, **kw):
        super().__init__(*a, **kw)
        self.victim = victim
        self.succeeds = self.rng.random() < 0.4
        self.targets.add(victim.username)
        self.description = f"Password-guessing against VPN account '{victim.username}' from {self.actor}" + (
            "; final attempt succeeded" if self.succeeds else "; no successful login"
        )

    def _step(self, minute):
        out = []
        last_minute = minute + timedelta(minutes=1) >= self.end
        for _ in range(self.rng.randint(15, 45)):
            user = (
                self.victim.username
                if self.rng.random() > 0.2
                else self.rng.choice(["admin", "administrator", "vpnuser", "test", "backup"])
            )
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
                    reason=self.rng.choice(["bad_password", "bad_password", "unknown_user"]),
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
    """An employee bulk-reads files (including shares they never touch) at night and uploads to an external site."""

    attack_type = "insider_exfil"

    def __init__(self, *a, insider: Employee, **kw):
        super().__init__(*a, **kw)
        self.e = insider
        self.src_ip = insider.vpn_ip or insider.ip
        self.exfil_ip = deterministic_public_ip(EXFIL_DOMAIN)
        self.extra_shares = [s for s in ("finance", "hr", "sales", "engineering") if s not in insider.shares]
        self.targets.update({EXFIL_DOMAIN, insider.hostname})
        self.description = (
            f"'{insider.username}' ({insider.hostname}) bulk-read file shares out of hours and "
            f"uploaded to {EXFIL_DOMAIN}"
        )
        self._started = False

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
        for _ in range(self.rng.randint(15, 50)):
            share = self.rng.choice(list(self.e.shares[:1]) + self.extra_shares)
            self.targets.add(f"share:{share}")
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
                    nbytes=self.rng.randint(1_000_000, 30_000_000),
                )
            )
        for _ in range(self.rng.randint(1, 3)):
            out.append(
                self.f.flow(
                    self.at(minute),
                    src_ip=self.src_ip,
                    dst_ip=self.exfil_ip,
                    dst_port=443,
                    bytes_out=self.rng.randint(50_000_000, 400_000_000),
                    bytes_in=self.rng.randint(50_000, 500_000),
                    duration_ms=self.rng.randint(15_000, 58_000),
                    src_hostname=self.e.hostname,
                    key=self.e.hostname,
                )
            )
        return out


class LateralMovement(Attack):
    """A compromised laptop scans the internal network and tries stolen credentials on other machines."""

    attack_type = "lateral_movement"

    def __init__(self, *a, patient_zero: Employee, **kw):
        super().__init__(*a, **kw)
        self.p0 = patient_zero
        self.pool = [e for e in self.c.employees if e is not patient_zero]
        self.creds = [patient_zero.username, "svc_backup", "svc_deploy"]
        self.description = (
            f"{patient_zero.hostname} scanned internal hosts on SMB/RDP/SSH and attempted NTLM "
            f"logins with harvested credentials"
        )

    def _step(self, minute):
        out = []
        servers = list(self.c.servers.values())
        for _ in range(self.rng.randint(10, 30)):
            if self.rng.random() < 0.3:
                s = self.rng.choice(servers)
                dst_ip, dst_name = s.ip, s.name
            else:
                victim = self.rng.choice(self.pool)
                dst_ip, dst_name = victim.ip, victim.hostname
            self.targets.add(dst_name)
            port = self.rng.choice([445, 445, 135, 3389, 22])
            refused = self.rng.random() < 0.75
            out.append(
                self.f.flow(
                    self.at(minute),
                    src_ip=self.p0.ip,
                    dst_ip=dst_ip,
                    dst_port=port,
                    bytes_out=self.rng.randint(60, 400),
                    bytes_in=0 if refused else self.rng.randint(200, 4000),
                    duration_ms=self.rng.randint(1, 30),
                    src_hostname=self.p0.hostname,
                    key=self.p0.hostname,
                )
            )
        for _ in range(self.rng.randint(3, 8)):
            dest = self.rng.choice(sorted(self.targets)) if self.targets else "fs01"
            out.append(
                self.f.auth(
                    self.at(minute),
                    log_source="dc01",
                    user=self.rng.choice(self.creds),
                    src_ip=self.p0.ip,
                    src_host=self.p0.hostname,
                    dest_host=dest,
                    method="ntlm",
                    success=self.rng.random() < 0.25,
                    reason="bad_password",
                )
            )
        return out


class DnsBeaconing(Attack):
    """Malware on a laptop phones home every ~60s via odd-looking DNS lookups — day and night."""

    attack_type = "dns_beaconing"

    def __init__(self, *a, host: Employee, **kw):
        super().__init__(*a, **kw)
        self.h = host
        self.c2_domain = f"{self.rng.choice(C2_WORDS)}-{self.rng.randint(10, 99)}.net"
        self.c2_ip = deterministic_public_ip(self.c2_domain)
        self.targets.update({self.c2_domain, host.hostname})
        self.description = f"{host.hostname} beaconing to command-and-control domain {self.c2_domain} every ~60s"

    def _step(self, minute):
        alphabet = string.ascii_lowercase + "234567"
        t = minute + timedelta(seconds=self.rng.uniform(25, 35))  # ~60s period with jitter
        sub = "".join(self.rng.choice(alphabet) for _ in range(self.rng.randint(16, 28)))
        return [
            self.f.dns(
                t, client_ip=self.h.ip, query=f"{sub}.{self.c2_domain}", answer=None, qtype="TXT", key=self.h.hostname
            ),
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
            ),
        ]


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
