"""Contract governance: register every schema version in the Schema Registry, oldest first,
with a BACKWARD compatibility check, then prove a breaking change would be refused.

    python -m nightswatch.tools.schemas          (`make schemas`; `make up` runs it for you)

Producers no longer register schemas themselves. A new contract version has to be registered
here first, so it passes the compatibility gate before any message is written with it, and every
consumer can learn it before it appears on a topic.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request

from ..config import SCHEMA_VERSIONS, load_config, load_schema_str

CT = "application/vnd.schemaregistry.v1+json"


def call(base: str, method: str, path: str, body: dict | None = None) -> tuple[int, dict | list]:
    req = urllib.request.Request(
        f"{base.rstrip('/')}{path}",
        method=method,
        headers={"Content-Type": CT, "Accept": CT},
        data=json.dumps(body).encode() if body is not None else None,
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.load(e)
        except Exception:  # noqa: BLE001
            return e.code, {"message": str(e)}


def compatible(base: str, subject: str, schema_str: str) -> bool | None:
    """True/False against the latest registered version; None if the subject doesn't exist yet."""
    code, body = call(base, "POST", f"/compatibility/subjects/{subject}/versions/latest", {"schema": schema_str})
    if code == 404:
        return None
    if code != 200:
        raise SystemExit(f"compatibility check failed for {subject}: {code} {body}")
    return bool(body.get("is_compatible"))


def register_all(base: str, topics: dict[str, str]) -> dict[str, list[tuple[str, int, int]]]:
    """Register each stream's versions in order. Idempotent: re-registering returns the same id."""
    out: dict[str, list[tuple[str, int, int]]] = {}
    for stream, names in SCHEMA_VERSIONS.items():
        subject = f"{topics[stream]}-value"
        call(base, "PUT", f"/config/{subject}", {"compatibility": "BACKWARD"})
        out[subject] = []
        for name in names:
            schema_str = load_schema_str(name)
            ok = compatible(base, subject, schema_str)
            if ok is False:
                raise SystemExit(f"REFUSED: {name} is not BACKWARD compatible with the latest {subject}")
            code, body = call(base, "POST", f"/subjects/{subject}/versions", {"schema": schema_str})
            if code != 200:
                raise SystemExit(f"could not register {name} under {subject}: {code} {body}")
            _, versions = call(base, "GET", f"/subjects/{subject}/versions")
            _, latest = call(base, "POST", f"/subjects/{subject}", {"schema": schema_str})
            out[subject].append((name, latest.get("version", max(versions)), body["id"]))
    return out


def breaking_change_probe(base: str, topics: dict[str, str]) -> bool:
    """A new REQUIRED field (no default) can't be read from old messages -> must be rejected."""
    bad = json.loads(load_schema_str(SCHEMA_VERSIONS["network"][-1]))
    bad["fields"].append({"name": "sensor_zone", "type": "string"})
    return compatible(base, f"{topics['network']}-value", json.dumps(bad)) is False


def main() -> int:
    k = load_config()["kafka"]
    base, topics = k["schema_registry_url"], k["topics"]
    try:
        registered = register_all(base, topics)
    except urllib.error.URLError as e:
        print(f"Schema Registry not reachable at {base} ({e.reason}). Is Redpanda up? Try: make up")
        return 1
    print("Data contracts registered (compatibility: BACKWARD)")
    for subject, versions in registered.items():
        for name, version, schema_id in versions:
            print(f"  {subject:<34} v{version}  id {schema_id:<3} {name}.avsc")
    rejected = breaking_change_probe(base, topics)
    print(
        f"\nGuard check: adding a required field to the network contract -> "
        f"{'REJECTED by the registry (as it should be)' if rejected else 'ACCEPTED (unexpected!)'}"
    )
    return 0 if rejected else 1


if __name__ == "__main__":
    sys.exit(main())
