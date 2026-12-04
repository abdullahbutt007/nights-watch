"""The fictional company: Meridian Logistics — people, devices, servers and the internet they talk to.

Everything is generated deterministically from the seed, so the same seed always
produces the same company (handy for reproducible demos and tests).
"""

from __future__ import annotations

import hashlib
import random
from dataclasses import dataclass, field

from faker import Faker


@dataclass(frozen=True)
class Server:
    name: str
    ip: str
    role: str
    ports: tuple[int, ...]


@dataclass
class Employee:
    username: str
    full_name: str
    dept: str
    hostname: str  # canonical, e.g. FIN-L042
    ip: str  # office IP
    start_hour: float  # typical first activity (local time, fractional hours)
    day_hours: float  # typical working-day length
    intensity: float  # how busy they are relative to average
    hybrid: bool
    night_owl: bool
    servers: tuple[str, ...]  # servers this person normally uses
    shares: tuple[str, ...]  # file shares this person normally uses
    vpn_ip: str = ""
    remote_today: bool = False


@dataclass
class ExternalSite:
    domain: str
    ip: str


@dataclass
class Company:
    name: str
    domain: str
    timezone: str
    employees: list[Employee]
    servers: dict[str, Server]
    external_sites: list[ExternalSite]
    share_folders: dict[str, list[str]] = field(default_factory=dict)

    @property
    def by_hostname(self) -> dict[str, Employee]:
        return {e.hostname: e for e in self.employees}

    def all_internal_ips(self) -> list[str]:
        return [e.ip for e in self.employees] + [s.ip for s in self.servers.values()]


SERVERS = [
    Server("dc01", "10.10.0.10", "domain controller", (88, 389, 445)),
    Server("fs01", "10.10.0.20", "file server", (445,)),
    Server("mail01", "10.10.0.30", "mail", (443, 587)),
    Server("intranet01", "10.10.0.31", "intranet", (443,)),
    Server("payroll01", "10.10.0.40", "payroll", (443,)),
    Server("erp01", "10.10.0.41", "finance ERP", (443, 1433)),
    Server("git01", "10.10.0.50", "source control", (22, 443)),
    Server("ci01", "10.10.0.51", "build server", (443,)),
    Server("bastion01", "10.10.0.52", "SSH bastion", (22,)),
    Server("crm01", "10.10.0.60", "CRM", (443,)),
    Server("hris01", "10.10.0.70", "HR system", (443,)),
    Server("wms01", "10.10.0.80", "warehouse management", (443, 5432)),
    Server("backup01", "10.10.0.90", "backup", (445, 873)),
    Server("mon01", "10.10.0.91", "monitoring", (161, 443)),
    Server("vpn-gw01", "10.10.0.5", "VPN gateway", (443,)),
    Server("dns01", "10.10.0.53", "DNS resolver", (53,)),
]

DEPT_SERVERS = {
    "FIN": ("payroll01", "erp01"),
    "ENG": ("git01", "ci01", "bastion01"),
    "SAL": ("crm01",),
    "HR": ("hris01", "payroll01"),
    "OPS": ("wms01", "erp01"),
}
COMMON_SERVERS = ("mail01", "intranet01")

DEPT_SHARES = {
    "FIN": ("finance", "public"),
    "ENG": ("engineering", "public"),
    "SAL": ("sales", "public"),
    "HR": ("hr", "public"),
    "OPS": ("ops", "public"),
}

SAAS_DOMAINS = [
    "outlook.office365.com",
    "teams.microsoft.com",
    "login.microsoftonline.com",
    "www.google.com",
    "github.com",
    "api.github.com",
    "slack.com",
    "zoom.us",
    "salesforce.com",
    "www.linkedin.com",
    "www.bbc.co.uk",
    "pypi.org",
    "registry.npmjs.org",
    "s3.eu-west-2.amazonaws.com",
    "docs.python.org",
    "stackoverflow.com",
    "www.royalmail.com",
    "www.dhl.com",
    "maps.googleapis.com",
    "update.microsoft.com",
    "cdn.jsdelivr.net",
    "www.gov.uk",
]

SHARE_TOPICS = {
    "finance": ["invoices", "month-end", "budgets", "audit", "payroll-exports", "vat"],
    "engineering": ["designs", "releases", "runbooks", "architecture", "incident-reviews"],
    "sales": ["proposals", "contracts", "pipeline", "pricing", "client-decks"],
    "hr": ["contracts", "reviews", "recruitment", "policies", "onboarding"],
    "ops": ["routes", "fleet", "warehouse", "suppliers", "rotas"],
    "public": ["templates", "announcements", "handbook", "events"],
}


def deterministic_public_ip(name: str) -> str:
    """Stable fake public IP for a domain (never in private ranges)."""
    h = hashlib.sha256(name.encode()).digest()
    first = [23, 34, 52, 104, 140, 151, 172, 185, 199, 213][h[0] % 10]
    second = h[1] if first != 172 else 64 + h[1] % 32  # stay clear of 172.16/12
    return f"{first}.{second}.{h[2]}.{max(h[3], 1)}"


def build_company(cfg: dict, seed: int) -> Company:
    rng = random.Random(seed)
    fake = Faker("en_GB")
    fake.seed_instance(seed)

    c = cfg["company"]
    employees: list[Employee] = []
    used_usernames: set[str] = set()
    vpn_counter = 10

    for dept, (_display, headcount, octet) in c["departments"].items():
        for i in range(1, headcount + 1):
            first, last = fake.first_name(), fake.last_name()
            base = (first[0] + last).lower().replace("'", "").replace(" ", "").replace("-", "")
            username, n = base, 2
            while username in used_usernames:
                username, n = f"{base}{n}", n + 1
            used_usernames.add(username)

            hybrid = rng.random() < c["hybrid_share"]
            employees.append(
                Employee(
                    username=username,
                    full_name=f"{first} {last}",
                    dept=dept,
                    hostname=f"{dept}-L{i:03d}",
                    ip=f"10.20.{octet}.{10 + i}",
                    start_hour=min(max(rng.gauss(8.8, 0.6), 7.0), 10.5),
                    day_hours=min(max(rng.gauss(8.5, 0.7), 6.5), 10.5),
                    intensity=rng.lognormvariate(0, 0.35),
                    hybrid=hybrid,
                    night_owl=rng.random() < c["night_owl_share"],
                    servers=DEPT_SERVERS[dept] + COMMON_SERVERS,
                    shares=DEPT_SHARES[dept],
                    vpn_ip=f"10.99.{vpn_counter // 250}.{vpn_counter % 250 + 2}" if hybrid else "",
                )
            )
            if hybrid:
                vpn_counter += 1

    share_folders = {share: [f"{topic}\\{fake.year()}" for topic in topics] for share, topics in SHARE_TOPICS.items()}
    external = [ExternalSite(d, deterministic_public_ip(d)) for d in SAAS_DOMAINS]

    return Company(
        name=c["name"],
        domain=c["domain"],
        timezone=c["timezone"],
        employees=employees,
        servers={s.name: s for s in SERVERS},
        external_sites=external,
        share_folders=share_folders,
    )
