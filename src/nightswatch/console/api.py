"""The console's JSON API, plus the single-page app it serves.

make console      (http://localhost:8600, needs Trino: make batch or make airflow)

Read-only and bound to 127.0.0.1: every endpoint is a query against the lakehouse.
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from . import queries as q

STATIC = Path(__file__).with_name("static")

app = FastAPI(title="Night's Watch console", docs_url="/api/docs", redoc_url=None)
app.add_middleware(GZipMiddleware, minimum_size=1024)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


def _plain(value: Any) -> Any:
    """Make lake values JSON-friendly: instants as ISO-8601 UTC, decimals as floats."""
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(v) for v in value]
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, float) and value != value:  # NaN
        return None
    return value


def ok(payload: Any) -> JSONResponse:
    return JSONResponse(_plain(payload))


@app.get("/", include_in_schema=False)
def index() -> FileResponse:
    return FileResponse(STATIC / "index.html")


@app.get("/api/summary")
def summary() -> JSONResponse:
    return ok({"scorecard": q.scorecard(), "counts": q.counts(), "detectors": q.detectors()})


@app.get("/api/alerts")
def alerts() -> JSONResponse:
    return ok(q.alerts())


@app.get("/api/alerts/{alert_id}")
def alert_detail(alert_id: str) -> JSONResponse:
    try:
        a = q.alert(alert_id)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    if a is None:
        raise HTTPException(404, "no such alert")
    detail = {"alert": a, **q.evidence(a)}
    if a["detector"] == "lateral_movement":
        detail["graph"] = q.lateral_graph(a)
    return ok(detail)


@app.get("/api/attacks")
def attacks() -> JSONResponse:
    return ok({"attacks": q.attacks(), "matches": q.alert_matches()})


@app.get("/api/lateral")
def lateral() -> JSONResponse:
    """One graph per lateral-movement alert: the device, every machine it probed, and its usual ones."""
    return ok(
        [
            {"alert_id": a["alert_id"], "event_date": a["event_date"], "summary": a["summary"], **q.lateral_graph(a)}
            for a in q.alerts()
            if a["detector"] == "lateral_movement"
        ]
    )


@app.get("/api/replay/{day}")
def replay(day: str) -> JSONResponse:
    try:
        return ok(q.replay(day))
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@app.get("/api/heatmap")
def heatmap() -> JSONResponse:
    return ok({**q.heatmap(), "alerts": q.alerts()})


@app.get("/api/pipeline")
def pipeline() -> JSONResponse:
    return ok(q.pipeline())
