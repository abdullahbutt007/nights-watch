"""Normal day-to-day activity at Meridian: the 'baseline' that attacks have to stand out from."""

from __future__ import annotations

import math
import random
from datetime import datetime, timedelta

from .company import Company, Employee, deterministic_public_ip
from .events import Event, EventFactory


def poisson(rng: random.Random, lam: float) -> int:
    """Knuth's algorithm — fine for the small rates we use, and avoids a numpy dependency."""
    if lam <= 0:
        return 0
    if lam > 30:  # normal approximation for big rates (load tests)
        return max(0, int(round(rng.gauss(lam, math.sqrt(lam)))))
    limit, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1


def lognormal_bytes(rng: random.Random, median: float, sigma: float = 1.0) -> int:
    return int(rng.lognormvariate(math.log(median), sigma))


class NormalActivity:
    def __init__(self, company: Company, factory: EventFactory, rng: random.Random, rates: dict, cfg: dict):
        self.c = company
        self.f = factory
        self.rng = rng
        self.rates = rates
        self.remote_day_prob = cfg["company"]["remote_day_prob"]
        self.scale = rates.get("scale", 1.0)
        self._current_day = None
        self._logged_in: set[str] = set()
        self._favourites = {e.username: rng.sample(company.external_sites, 8) for e in company.employees}
        self._home_ip = {e.username: deterministic_public_ip(f"home-{e.username}") for e in company.employees}
        self._srv = company.servers

    # ---------- activity curve ----------
    def activity_factor(self, e: Employee, t: datetime) -> float:
        h = t.hour + t.minute / 60
        if t.weekday() >= 5:
            return 0.05 if e.night_owl and 19 <= h < 23 else 0.01
        start, end = e.start_hour, e.start_hour + e.day_hours
        if start <= h < end:
            if h < start + 0.5:
                return 0.6
            if 12.5 <= h < 13.25:
                return 0.5
            if h > end - 0.5:
                return 0.6
            return 1.0
        if e.night_owl and 20 <= h < 23:
            return 0.35
        return 0.004  # laptop mostly asleep: the odd background sync

    def _new_day(self, t: datetime) -> None:
        self._current_day = t.date()
        self._logged_in.clear()
        for e in self.c.employees:
            e.remote_today = e.hybrid and t.weekday() < 5 and self.rng.random() < self.remote_day_prob

    def _src_ip(self, e: Employee) -> str:
        return e.vpn_ip if e.remote_today else e.ip

    def _when(self, minute: datetime) -> datetime:
        return minute + timedelta(seconds=self.rng.uniform(0, 59.999))

    # ---------- per-minute generation ----------
    def generate(self, minute: datetime) -> list[Event]:
        if self._current_day != minute.date():
            self._new_day(minute)

        out: list[Event] = []
        for e in self.c.employees:
            factor = self.activity_factor(e, minute)
            if factor >= 0.5 and e.username not in self._logged_in:
                out.extend(self._login(e, minute))
                self._logged_in.add(e.username)
            lam = factor * e.intensity * self.scale
            for _ in range(poisson(self.rng, self.rates["network"] * lam)):
                out.append(self._flow(e, minute))
            for _ in range(poisson(self.rng, self.rates["dns"] * lam)):
                out.append(self._dns(e, minute))
            for _ in range(poisson(self.rng, self.rates["file"] * lam)):
                out.append(self._file(e, minute))
            for _ in range(poisson(self.rng, self.rates["auth"] * lam)):
                out.append(self._service_auth(e, minute))
        out.extend(self._infrastructure(minute))
        return out

    def _login(self, e: Employee, minute: datetime) -> list[Event]:
        t = self._when(minute)
        events = []
        if e.remote_today:
            if self.rng.random() < 0.04:  # fat-fingered password first
                events.append(
                    self.f.auth(
                        t,
                        log_source="vpn-gw01",
                        user=e.username,
                        src_ip=self._home_ip[e.username],
                        src_host=None,
                        dest_host="vpn-gw01",
                        method="vpn",
                        success=False,
                        key=e.hostname,
                    )
                )
                t += timedelta(seconds=self.rng.uniform(4, 20))
            events.append(
                self.f.auth(
                    t,
                    log_source="vpn-gw01",
                    user=e.username,
                    src_ip=self._home_ip[e.username],
                    src_host=None,
                    dest_host="vpn-gw01",
                    method="vpn",
                    success=True,
                    key=e.hostname,
                )
            )
            t += timedelta(seconds=self.rng.uniform(2, 10))
        elif self.rng.random() < 0.03:
            events.append(
                self.f.auth(
                    t,
                    log_source="dc01",
                    user=e.username,
                    src_ip=e.ip,
                    src_host=e.hostname,
                    dest_host="dc01",
                    method="kerberos",
                    success=False,
                    reason="pre_auth_failed",
                )
            )
            t += timedelta(seconds=self.rng.uniform(4, 20))
        events.append(
            self.f.auth(
                t,
                log_source="dc01",
                user=e.username,
                src_ip=self._src_ip(e),
                src_host=e.hostname,
                dest_host="dc01",
                method="kerberos",
                success=True,
            )
        )
        return events

    def _flow(self, e: Employee, minute: datetime) -> Event:
        t = self._when(minute)
        if self.rng.random() < 0.55:
            site = self.rng.choice(self._favourites[e.username])
            dst_ip, port = site.ip, 443
            out_b, in_b = lognormal_bytes(self.rng, 6_000), lognormal_bytes(self.rng, 45_000, 1.3)
        else:
            weights = [3 if (s == "payroll01" and minute.weekday() == 4) else 1 for s in e.servers]
            srv = self._srv[self.rng.choices(e.servers, weights)[0]]
            dst_ip, port = srv.ip, srv.ports[0]
            out_b, in_b = lognormal_bytes(self.rng, 4_000), lognormal_bytes(self.rng, 30_000, 1.2)
            if srv.name == "git01" and self.rng.random() < 0.1:
                out_b *= 40  # a git push
        return self.f.flow(
            t,
            src_ip=self._src_ip(e),
            dst_ip=dst_ip,
            dst_port=port,
            bytes_out=out_b,
            bytes_in=in_b,
            duration_ms=lognormal_bytes(self.rng, 800),
            src_hostname=e.hostname,
            key=e.hostname,
        )

    def _dns(self, e: Employee, minute: datetime) -> Event:
        t = self._when(minute)
        r = self.rng.random()
        if r < 0.72:
            site = self.rng.choice(self._favourites[e.username])
            return self.f.dns(t, client_ip=self._src_ip(e), query=site.domain, answer=site.ip, key=e.hostname)
        if r < 0.98:
            srv = self._srv[self.rng.choice(e.servers)]
            return self.f.dns(
                t, client_ip=self._src_ip(e), query=f"{srv.name}.{self.c.domain}", answer=srv.ip, key=e.hostname
            )
        site = self.rng.choice(self._favourites[e.username])
        typo = site.domain.replace(".", "", 1) if "." in site.domain else site.domain + "x"
        return self.f.dns(t, client_ip=self._src_ip(e), query=typo, answer=None, rcode="NXDOMAIN", key=e.hostname)

    def _file(self, e: Employee, minute: datetime) -> Event:
        t = self._when(minute)
        share = e.shares[0] if self.rng.random() < 0.8 else e.shares[-1]
        folder = self.rng.choice(self.c.share_folders[share])
        ext = self.rng.choice(["xlsx", "docx", "pdf", "csv", "pptx", "txt"])
        path = (
            f"\\\\fs01\\{share}\\{folder}\\{self.rng.choice(['report', 'notes', 'export', 'draft', 'final'])}"
            f"_{self.rng.randint(1, 400):03d}.{ext}"
        )
        action = self.rng.choices(["READ", "WRITE", "DELETE", "RENAME"], [70, 25, 3, 2])[0]
        return self.f.file(
            t,
            user=e.username,
            client_host=e.hostname,
            share=share,
            path=path,
            action=action,
            nbytes=lognormal_bytes(self.rng, 180_000, 1.4) if action in ("READ", "WRITE") else 0,
        )

    def _service_auth(self, e: Employee, minute: datetime) -> Event:
        t = self._when(minute)
        dest = self.rng.choice(e.servers)
        if dest == "bastion01":
            return self.f.auth(
                t,
                log_source="bastion01",
                user=e.username,
                src_ip=self._src_ip(e),
                src_host=e.hostname,
                dest_host="bastion01",
                method="ssh",
                success=self.rng.random() > 0.02,
            )
        return self.f.auth(
            t,
            log_source="dc01",
            user=e.username,
            src_ip=self._src_ip(e),
            src_host=e.hostname,
            dest_host=dest,
            method="kerberos",
            success=self.rng.random() > 0.01,
            reason="ticket_expired",
        )

    def _infrastructure(self, minute: datetime) -> list[Event]:
        """Machine-to-machine traffic: monitoring polls and the nightly backup.

        The 01:00 backup moves hundreds of MB off the file server every night — a deliberate
        red herring that a naive 'big transfer = exfiltration' rule would flag.
        """
        out = []
        mon = self._srv["mon01"]
        if minute.minute % 5 == 0:
            targets = [s.ip for s in self._srv.values() if s.name != "mon01"]
            targets += [e.ip for e in self.c.employees if self.activity_factor(e, minute) >= 0.35]
            for ip in targets:
                out.append(
                    self.f.flow(
                        self._when(minute),
                        src_ip=mon.ip,
                        dst_ip=ip,
                        dst_port=161,
                        protocol="UDP",
                        bytes_out=self.rng.randint(80, 160),
                        bytes_in=self.rng.randint(200, 900),
                        duration_ms=self.rng.randint(2, 40),
                        src_hostname="mon01",
                        hide_hostname_prob=0.0,
                        key="mon01",
                    )
                )
        if minute.hour == 1:
            backup = self._srv["backup01"]
            for src in ("fs01", "erp01", "git01"):
                if self.rng.random() < 0.6:
                    s = self._srv[src]
                    out.append(
                        self.f.flow(
                            self._when(minute),
                            src_ip=s.ip,
                            dst_ip=backup.ip,
                            dst_port=873,
                            bytes_out=lognormal_bytes(self.rng, 250_000_000, 0.6),
                            bytes_in=lognormal_bytes(self.rng, 400_000, 0.5),
                            duration_ms=self.rng.randint(20_000, 59_000),
                            src_hostname=src,
                            hide_hostname_prob=0.0,
                            key=src,
                        )
                    )
        return out
