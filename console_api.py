"""Read-only local telemetry and isolated synthetic experiments."""
import json
import os
import resource
import sqlite3
from collections import Counter, deque
from contextlib import closing
from datetime import UTC, datetime
from time import perf_counter

from fastapi import HTTPException, Query, Request
from pydantic import ValidationError

from events import Transaction
from scenarios import generate


def install_console(app, connect, score):
    samples = deque(maxlen=1000)
    experiments = deque(maxlen=20)
    started = perf_counter()

    @app.middleware("http")
    async def measure(request: Request, call_next):
        start = perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            samples.append((start, status, (perf_counter()-start)*1000))

    @app.get("/console")
    def overview():
        start = perf_counter()
        with closing(connect()) as conn:
            rows = [dict(json.loads(payload), **{"decision": json.loads(decision)})
                    for payload, decision in conn.execute(
                        "SELECT payload,decision FROM decisions ORDER BY rowid DESC LIMIT 200")]
            total, reviews = conn.execute("""SELECT count(*), coalesce(sum(
                json_extract(decision,'$.action')='review'),0) FROM decisions""").fetchone()
            trend = list(conn.execute("""SELECT substr(json_extract(payload,'$.occurred_at'),1,10),
                count(*) FROM decisions GROUP BY 1 ORDER BY 1 DESC LIMIT 14"""))
        now = perf_counter()
        window = [s for s in list(samples) if now-s[0] <= 60]
        durations = sorted(s[2] for s in window)
        return dict(rows=rows,total=total,reviews=reviews,trend=trend[::-1],
                    observed=datetime.now(UTC).isoformat(),query_ms=(now-start)*1000,
                    requests=len(window),errors=sum(s[1]>=400 for s in window),
                    p95_ms=durations[int(.95*(len(durations)-1))] if durations else None,
                    cpu_seconds=resource.getrusage(resource.RUSAGE_SELF).ru_utime,
                    uptime_seconds=int(now-started),experiments=list(experiments),
                    development=os.getenv("AEGIS_DEV_SIMULATION")=="1")

    @app.post("/console/experiment")
    def experiment(request: Request, count: int = Query(100,ge=10,le=2000),
                   seed: int = Query(7,ge=0,le=100000), failure: bool=False,
                   bursts: bool=True, duplicates: bool=True, malformed: bool=True,
                   delayed_labels: bool=True, drift: bool=True):
        if (os.getenv("AEGIS_DEV_SIMULATION")!="1" or request.client.host not in
            ("127.0.0.1","::1") or request.headers.get("origin") not in
            (None, str(request.base_url).rstrip("/"))):
            raise HTTPException(403,"Enable simulation on the local development server")
        begin=perf_counter()
        seen, labels, times = {}, {}, []
        counts=Counter()
        settings = dict(bursts=bursts, duplicates=duplicates, malformed=malformed,
                        delayed_labels=delayed_labels, drift=drift)
        for row in generate(count, seed, **settings):
            if row["kind"]=="confirmation":
                labels[row["data"]["event_id"]]=row["data"]["fraud"]
                continue
            try:
                payment=Transaction.model_validate_json(row["data"])
            except ValidationError:
                counts["invalid"]+=1
                continue
            key=str(payment.event_id)
            if key in seen:
                counts["duplicate"]+=1
                continue
            tick=perf_counter()
            seen[key]=score(payment).action
            times.append((perf_counter()-tick)*1000)
        elapsed=perf_counter()-begin
        matrix=Counter(("true" if (action=="review")==labels[k] else "false")+
                       (" positive" if action=="review" else " negative") for k,action in seen.items())
        recovered=None
        if failure:
            with closing(sqlite3.connect(":memory:")) as db:
                db.execute("CREATE TABLE probe (id INTEGER UNIQUE)")
                try:
                    with db:
                        db.executemany("INSERT INTO probe VALUES (?)",[(1,),(1,)])
                except sqlite3.IntegrityError:
                    recovered=db.execute("SELECT count(*) FROM probe").fetchone()[0]==0
        result=dict(at=datetime.now(UTC).isoformat(),count=count,seed=seed,valid=len(seen),
                    positives=sum(labels[k] for k in seen),matrix=dict(matrix),counts=dict(counts),
                    per_second=len(seen)/elapsed,score_p95_ms=sorted(times)[int(.95*(len(times)-1))],
                    recovered=recovered,settings=settings)
        experiments.appendleft(result)
        return result
