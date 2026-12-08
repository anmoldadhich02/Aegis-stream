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

from model_evaluation import calibration
from operations import evidence
from events import Transaction
from scenarios import generate


def install_console(app, connect, score, store=None, feature_store=None, ml_service=None, serving_mode="rule", shadow_summary_fn=None):
    samples = deque(maxlen=1000)
    def experiment_store(conn):
        conn.execute("CREATE TABLE IF NOT EXISTS experiments (result TEXT NOT NULL)")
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

    @app.get("/console/archive")
    def archive(before: str, offset: int = Query(0,ge=0)):
        if store is not None:
            return store.archive(datetime.fromisoformat(before), offset)
        with closing(connect()) as conn:
            rows = conn.execute("""SELECT payload,decision FROM decisions
                WHERE julianday(json_extract(payload,'$.occurred_at'))<=julianday(?)
                ORDER BY julianday(json_extract(payload,'$.occurred_at')) DESC,event_id LIMIT 201 OFFSET ?""",
                (before,offset)).fetchall()
        return {"rows":[dict(json.loads(p),decision=json.loads(d)) for p,d in rows[:200]],"more":len(rows)>200}

    @app.get("/console")
    def overview():
        start = perf_counter()
        report = None
        report_path = os.getenv("AEGIS_ML_REPORT")
        if report_path:
            try:
                with open(report_path,encoding="utf-8") as source:
                    candidate = json.load(source)
                if isinstance(candidate,dict) and all(k in candidate for k in ("metrics","source","splits","limitations")):
                    report = candidate
            except (ValueError,OSError):
                pass
        if store is not None:
            stats = store.console_stats()
            operations = evidence(None)
            if stats["backfills"]:
                operations["Backfills"] = stats["backfills"] + operations.get("Backfills", [])
            operations["Model registry"] = stats["rule_changes"] + operations.get("Model registry", [])
            rows, total, reviews, trend, experiments = stats["rows"], stats["total"], stats["reviews"], stats["trend"], stats["experiments"]
            labelled, fraud, latency, scored, newest, bands = stats["labelled"], stats["fraud"], stats["mean_score_ms"], stats["scored"], stats["newest"], stats["bands"]
            storage_backend, storage_online = stats["storage_backend"], stats["storage_online"]
        else:
            with closing(connect()) as conn:
                rows = [dict(json.loads(payload), **{"decision": json.loads(decision)})
                        for payload, decision in conn.execute(
                            "SELECT payload,decision FROM decisions ORDER BY rowid DESC LIMIT 200")]
                total, reviews = conn.execute("""SELECT count(*), coalesce(sum(
                    json_extract(decision,'$.action')='review'),0) FROM decisions""").fetchone()
                trend = list(conn.execute("""SELECT substr(json_extract(payload,'$.occurred_at'),1,10),
                    count(*) FROM decisions GROUP BY 1 ORDER BY 1 DESC LIMIT 14"""))
                experiment_store(conn)
                experiments = [json.loads(row[0]) for row in conn.execute("SELECT result FROM experiments ORDER BY rowid DESC LIMIT 20")]
                operations = evidence(conn)
                labelled, fraud = conn.execute("SELECT count(*),sum(fraud) FROM confirmations").fetchone()
                latency, scored = conn.execute("SELECT avg(elapsed_ms),count(*) FROM scoring").fetchone()
                newest = conn.execute("SELECT max(json_extract(payload,'$.occurred_at')) FROM decisions").fetchone()[0]
                bands = dict(conn.execute("""SELECT CASE WHEN json_extract(payload,'$.amount_minor') < 50000 THEN 'Low'
                    WHEN json_extract(payload,'$.amount_minor') < 100000 THEN 'Elevated' ELSE 'Review' END, count(*)
                    FROM decisions GROUP BY 1"""))
                storage_backend, storage_online = "SQLite", True
        now = perf_counter()
        window = [s for s in list(samples) if now-s[0] <= 60]
        durations = sorted(s[2] for s in window)
        fs_backend = "Redis" if feature_store is not None else "Disabled"
        fs_online = feature_store.health_check() if feature_store is not None else False
        fs_metrics = feature_store.metrics() if feature_store is not None else None
        ml_serving = ml_service.status() if ml_service is not None else None
        shadow_summary = shadow_summary_fn() if shadow_summary_fn is not None else None
        return dict(ml_evaluation=report,operations=operations,labelled=labelled,fraud=fraud or 0,mean_score_ms=latency,scored=scored,newest=newest,bands=bands,
                    storage_backend=storage_backend,storage_online=storage_online,
                    feature_store_backend=fs_backend,feature_store_online=fs_online,feature_store_metrics=fs_metrics,
                    serving_mode=serving_mode,ml_serving=ml_serving,shadow_summary=shadow_summary,
                    http_ms={str(p):durations[round(p/100*(len(durations)-1))] for p in (50,95,99) if durations},rows=rows,total=total,reviews=reviews,trend=trend[::-1],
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
        amounts = {}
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
            amounts[key] = payment.amount_minor
            times.append((perf_counter()-tick)*1000)
        elapsed=perf_counter()-begin
        matrix=Counter(("true" if (action=="review")==labels[k] else "false")+
                       (" positive" if action=="review" else " negative") for k,action in seen.items())
        candidate = Counter()
        bins = {}
        phases = [[], []]
        for key, amount in amounts.items():
            actual = labels[key]
            predicted = amount >= 150000
            candidate[("true" if predicted == actual else "false") + (" positive" if predicted else " negative")] += 1
            band = "Below $500" if amount < 50000 else "$500–999" if amount < 100000 else "$1,000 and above"
            bucket = bins.setdefault(band, [0, 0])
            bucket[0] += 1
            bucket[1] += actual
            phases[int(int(key.replace("-", ""),16)-1 >= count//2)].append(amount)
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
                    calibration=calibration(amounts,labels,seed,settings),candidate=dict(candidate),bands=bins,phase_means=[sum(a)/len(a)/100 if a else None for a in phases],
                    recovered=recovered,settings=settings)
        if store is not None:
            store.save_experiment(result)
        else:
            with closing(connect()) as conn, conn:
                experiment_store(conn)
                conn.execute("INSERT INTO experiments VALUES (?)", (json.dumps(result),))
        return result
