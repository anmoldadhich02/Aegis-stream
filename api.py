"""Local ingestion adapter and explainable baseline for synthetic USD payments."""

import os
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from time import perf_counter
from payment_history import initialize, install_history
from pathlib import Path
from uuid import UUID

from fastapi import Body, FastAPI, HTTPException, Query, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from uuid import NAMESPACE_OID, UUID, uuid5

import rule_registry
from events import Transaction


class Decision(BaseModel):
    decision_id: str = ""
    event_id: UUID
    action: str
    reason: str
    reason_codes: list[str] = Field(default_factory=list)
    risk_score: float | None = None
    serving_mode: str = "rule"
    rule_version: str = "usd-amount-v1"
    model_version: str | None = None
    feature_version: str = "payment-amount-v1"
    feature_freshness_ms: float | None = None
    decided_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    processing_latency_ms: float = 0.0
    fallback_used: bool = False
    feature_snapshot: dict | None = None


def score_usd_amount_v1(event: Transaction) -> Decision:
    return score_version(event, "usd-amount-v1")


def score_version(
    event,
    version,
    *,
    acct_features=None,
    ml_service=None,
    serving_mode: str = "rule",
):
    start = perf_counter()
    limit = rule_registry.LIMITS[version]
    review = event.amount_minor >= limit
    rule_reason_code = "AMOUNT_AT_OR_ABOVE_LIMIT" if review else "AMOUNT_BELOW_LIMIT"
    f_ver = acct_features.feature_version if acct_features is not None else "payment-amount-v1"
    f_fresh = acct_features.feature_freshness_ms if acct_features is not None else None
    fs_fallback = bool(getattr(acct_features, "fallback_used", False))

    if serving_mode == "ml_experimental":
        fallback_code = None
        if ml_service is None or not ml_service.status().get("model_loaded"):
            fallback_code = "MODEL_UNAVAILABLE_FALLBACK"
        elif acct_features is None or acct_features.status in ("missing", "stale", "unavailable"):
            fallback_code = f"FEATURE_{acct_features.status.upper()}_FALLBACK" if acct_features else "FEATURE_MISSING_FALLBACK"

        if fallback_code is None:
            try:
                ml_out = ml_service.predict(
                    event,
                    prior_count_24h=acct_features.tx_count_24h,
                    prior_amount_minor_24h=acct_features.tx_amount_minor_24h,
                )
                elapsed_ms = round((perf_counter() - start) * 1000.0, 4)
                return Decision(
                    decision_id=str(uuid5(NAMESPACE_OID, f"{event.event_id}:{ml_out['model_version']}")),
                    event_id=event.event_id,
                    action=ml_out["action"],
                    reason=ml_out["reason"],
                    reason_codes=ml_out["reason_codes"],
                    risk_score=ml_out["risk_score"],
                    serving_mode="ml_experimental",
                    rule_version=version,
                    model_version=ml_out["model_version"],
                    feature_version=f_ver,
                    feature_freshness_ms=f_fresh,
                    decided_at=datetime.now(UTC),
                    processing_latency_ms=elapsed_ms,
                    fallback_used=False,
                    feature_snapshot=ml_out["feature_snapshot"],
                )
            except TimeoutError:
                fallback_code = "MODEL_TIMEOUT_FALLBACK"
            except Exception:
                fallback_code = "MODEL_ERROR_FALLBACK"

        elapsed_ms = round((perf_counter() - start) * 1000.0, 4)
        return Decision(
            decision_id=str(uuid5(NAMESPACE_OID, f"{event.event_id}:fallback:{version}")),
            event_id=event.event_id,
            action="review" if review else "allow",
            reason=f"Fallback to {version} ({fallback_code}): USD amount {'at least' if review else 'below'} {limit//100}",
            reason_codes=[fallback_code, rule_reason_code],
            risk_score=min(1.0, round(event.amount_minor / float(limit), 6)),
            serving_mode="ml_experimental",
            rule_version=version,
            model_version="rule-fallback",
            feature_version=f_ver,
            feature_freshness_ms=f_fresh,
            decided_at=datetime.now(UTC),
            processing_latency_ms=elapsed_ms,
            fallback_used=True,
        )

    elapsed_ms = round((perf_counter() - start) * 1000.0, 4)
    reason_codes = [rule_reason_code]
    if fs_fallback and acct_features is not None:
        reason_codes.append(f"FEATURE_{acct_features.status.upper()}_IGNORED")
    return Decision(
        decision_id=str(uuid5(NAMESPACE_OID, f"{event.event_id}:rule:{version}")),
        event_id=event.event_id,
        action="review" if review else "allow",
        reason=f"USD amount {'at least' if review else 'below'} {limit//100}",
        reason_codes=reason_codes,
        risk_score=min(1.0, round(event.amount_minor / float(limit), 6)),
        serving_mode="rule",
        rule_version=version,
        model_version=None,
        feature_version=f_ver,
        feature_freshness_ms=f_fresh,
        decided_at=datetime.now(UTC),
        processing_latency_ms=elapsed_ms,
        fallback_used=fs_fallback,
    )


def create_app(
    database: str,
    redis_url: str | None = None,
    serving_mode: str | None = None,
    mlflow_tracking_dir: str | Path | None = None,
    predict_timeout_s: float = 0.15,
    shadow_mode: bool | None = None,
) -> FastAPI:
    app = FastAPI(title="AegisStream local ingestion")
    mode = (serving_mode or os.getenv("AEGIS_SERVING_MODE", "rule")).strip()
    if mode not in ("rule", "ml_experimental"):
        raise ValueError(f"Unsupported serving mode: {mode}")
    shadow_enabled = (shadow_mode if shadow_mode is not None else os.getenv("AEGIS_SHADOW_MODE") == "1")

    store = None
    if database.startswith(("postgresql", "sqlite+")):
        from db.store import SQLAlchemyStore
        store = SQLAlchemyStore(database)
    feature_store = None
    resolved_redis = redis_url if redis_url is not None else os.getenv("AEGIS_REDIS_URL")
    if resolved_redis:
        from feature_store import RedisFeatureStore
        feature_store = RedisFeatureStore(resolved_redis)

    ml_service = None
    resolved_mlflow = mlflow_tracking_dir if mlflow_tracking_dir is not None else os.getenv("AEGIS_MLFLOW_DIR")
    if (mode == "ml_experimental" or shadow_enabled) and resolved_mlflow:
        from mlops.serving import OnlineInferenceService
        ml_service = OnlineInferenceService(resolved_mlflow, predict_timeout_s=predict_timeout_s)

    def _run_shadow_eval(event: Transaction, live_dec: Decision, acct_features) -> None:
        if not shadow_enabled or ml_service is None:
            return
        sh_start = perf_counter()
        f_status = acct_features.status if acct_features is not None else "missing"
        f_ver = acct_features.feature_version if acct_features is not None else "payment-amount-v1"
        st = ml_service.status()
        model_ver = f"{st['model_name']}:v{st['active_version']}" if st.get("active_version") else "unloaded"
        sh_action = "error"
        sh_score = None
        fallback_or_err = False
        err_msg = None
        try:
            if not st.get("model_loaded"):
                fallback_or_err = True
                err_msg = st.get("last_error") or "Shadow model unavailable"
            else:
                prior_cnt = acct_features.tx_count_24h if (acct_features and acct_features.status == "hit") else 0
                prior_amt = acct_features.tx_amount_minor_24h if (acct_features and acct_features.status == "hit") else 0
                if f_status in ("stale", "unavailable"):
                    fallback_or_err = True
                pred = ml_service.predict(event, prior_count_24h=prior_cnt, prior_amount_minor_24h=prior_amt)
                sh_action = pred["action"]
                sh_score = pred["risk_score"]
                model_ver = pred["model_version"]
                f_ver = pred["feature_version"]
        except Exception as exc:
            fallback_or_err = True
            err_msg = f"{type(exc).__name__}: {exc}"
        sh_lat = (perf_counter() - sh_start) * 1000.0
        agreed = (sh_action == live_dec.action)
        if store is not None:
            store.record_shadow(
                event_id=str(event.event_id),
                model_version=model_ver,
                feature_version=f_ver,
                feature_status=f_status,
                shadow_action=sh_action,
                shadow_score=sh_score,
                live_action=live_dec.action,
                agreed=agreed,
                fallback_or_error=fallback_or_err,
                error_detail=err_msg,
                shadow_latency_ms=sh_lat,
            )
        else:
            with closing(connect()) as conn, conn:
                conn.execute(
                    """INSERT OR IGNORE INTO shadow_predictions
                       (event_id, model_version, feature_version, feature_status, shadow_action, shadow_score,
                        live_action, agreed, fallback_or_error, error_detail, shadow_latency_ms, recorded_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (str(event.event_id), model_ver, f_ver, f_status, sh_action, sh_score,
                     live_dec.action, int(agreed), int(fallback_or_err), err_msg, sh_lat, datetime.now(UTC).isoformat()),
                )

    def connect():
        conn = sqlite3.connect(database, timeout=10)
        conn.execute("""CREATE TABLE IF NOT EXISTS decisions (
            event_id TEXT PRIMARY KEY, payload TEXT NOT NULL, decision TEXT NOT NULL
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS shadow_predictions (
            id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL, model_version TEXT NOT NULL,
            feature_version TEXT NOT NULL, feature_status TEXT NOT NULL, shadow_action TEXT NOT NULL,
            shadow_score REAL, live_action TEXT NOT NULL, agreed INTEGER NOT NULL,
            fallback_or_error INTEGER NOT NULL, error_detail TEXT, shadow_latency_ms REAL NOT NULL,
            recorded_at TEXT NOT NULL, UNIQUE(event_id, model_version)
        )""")
        initialize(conn)
        rule_registry.initialize(conn)
        return conn

    @app.post("/transactions", response_model=Decision)
    def ingest(event: Transaction, response: Response):
        acct_features = None
        if feature_store is not None:
            acct_features = feature_store.read_features(
                event.account_id,
                event.occurred_at,
                exclude_event_id=str(event.event_id),
            )
        def _score_tx(ev, version):
            return score_version(
                ev,
                version,
                acct_features=acct_features,
                ml_service=ml_service,
                serving_mode=mode,
            )
        if store is not None:
            decision_dict, status_code = store.ingest_transaction(event, _score_tx)
            response.status_code = status_code
            dec_obj = Decision.model_validate(decision_dict)
            if status_code == 201 and shadow_enabled:
                _run_shadow_eval(event, dec_obj, acct_features)
            return dec_obj
        utc_event = event.model_copy(update={"occurred_at": event.occurred_at.astimezone(UTC)})
        payload = utc_event.model_dump_json()
        key = str(event.event_id)
        with closing(connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            stored = conn.execute(
                "SELECT payload, decision FROM decisions WHERE event_id=?", (key,)
            ).fetchone()
            if stored:
                if stored[0] != payload:
                    raise HTTPException(409, "Event ID already belongs to another payload")
                return Decision.model_validate_json(stored[1])
            version = rule_registry.active(conn)
            start = perf_counter()
            decision = _score_tx(event, version)
            elapsed = (perf_counter() - start) * 1000
            conn.execute("INSERT INTO scoring VALUES (?,?,?)", (key, datetime.now(UTC).isoformat(), elapsed))
            conn.execute("INSERT INTO decisions VALUES (?, ?, ?)",
                         (key, payload, decision.model_dump_json()))
            response.status_code = 201
        if shadow_enabled:
            _run_shadow_eval(event, decision, acct_features)
        return decision

    @app.get("/decisions", response_model=list[Decision])
    def recent(limit: int = Query(50, ge=1, le=200)):
        if store is not None:
            return [Decision.model_validate(d) for d in store.recent_decisions(limit)]
        with closing(connect()) as conn:
            rows = conn.execute("SELECT decision FROM decisions ORDER BY rowid DESC LIMIT ?", (limit,))
            return [Decision.model_validate_json(row[0]) for row in rows]

    @app.get("/decisions/{event_id}/replay")
    def replay(event_id: UUID):
        if store is not None:
            row = store.get_decision_pair(str(event_id))
        else:
            with closing(connect()) as conn:
                row = conn.execute(
                    "SELECT payload, decision FROM decisions WHERE event_id=?", (str(event_id),)
                ).fetchone()
        if row is None:
            raise HTTPException(404, "Decision not found")
        original = Decision.model_validate_json(row[1])
        if original.rule_version not in rule_registry.LIMITS:
            raise HTTPException(409, "Historical rule version is unavailable")
        payment = Transaction.model_validate_json(row[0])
        if original.serving_mode == "ml_experimental" and not original.fallback_used and original.model_version:
            if ml_service is None:
                raise HTTPException(409, "ML serving runtime unavailable to reproduce ML decision")
            try:
                ml_out = ml_service.predict(
                    payment,
                    model_version=original.model_version,
                    feature_snapshot=original.feature_snapshot,
                )
            except Exception as exc:
                raise HTTPException(409, f"Producing model {original.model_version} unavailable: {exc}") from exc
            recomputed = Decision(
                decision_id=original.decision_id,
                event_id=payment.event_id,
                action=ml_out["action"],
                reason=ml_out["reason"],
                reason_codes=ml_out["reason_codes"],
                risk_score=ml_out["risk_score"],
                serving_mode="ml_experimental",
                rule_version=original.rule_version,
                model_version=ml_out["model_version"],
                feature_version=original.feature_version,
                feature_freshness_ms=original.feature_freshness_ms,
                decided_at=original.decided_at,
                processing_latency_ms=original.processing_latency_ms,
                fallback_used=False,
                feature_snapshot=original.feature_snapshot,
            )
        else:
            recomputed = score_version(payment, original.rule_version)
        matches = (
            original.event_id == recomputed.event_id
            and original.action == recomputed.action
            and original.reason == recomputed.reason
            and original.rule_version == recomputed.rule_version
            and original.serving_mode == recomputed.serving_mode
            and original.model_version == recomputed.model_version
            and original.risk_score == recomputed.risk_score
        )
        return {"original": original, "reproduced": original if matches else recomputed, "matches": matches}

    @app.get("/decisions/{event_id}/counterfactual")
    def counterfactual(event_id: UUID, threshold_minor: int = Query(ge=1, le=10**12)):
        if store is not None:
            row = store.get_decision_pair(str(event_id))
        else:
            with closing(connect()) as conn:
                row = conn.execute(
                    "SELECT payload, decision FROM decisions WHERE event_id=?", (str(event_id),)
                ).fetchone()
        if row is None:
            raise HTTPException(404, "Decision not found")
        payment = Transaction.model_validate_json(row[0])
        original = Decision.model_validate_json(row[1])
        action = "review" if payment.amount_minor >= threshold_minor else "allow"
        return {"original": original, "hypothetical_action": action,
                "threshold_minor": threshold_minor, "changed": action != original.action}

    @app.get("/features/{account_id}")
    def account_features(account_id: str, as_of: datetime | None = None):
        if feature_store is None:
            return {"status": "disabled", "account_id": account_id, "fallback_used": True}
        stamp = as_of.astimezone(UTC) if as_of is not None else datetime.now(UTC)
        return feature_store.read_features(account_id, stamp).to_dict()

    def _shadow_summary():
        if store is not None:
            return store.shadow_summary()
        with closing(connect()) as conn:
            rows = conn.execute(
                """SELECT event_id, model_version, feature_status, shadow_action, shadow_score,
                          live_action, agreed, fallback_or_error, shadow_latency_ms
                   FROM shadow_predictions ORDER BY id DESC LIMIT 200"""
            ).fetchall()
        total = len(rows)
        if not total:
            return {"total": 0, "agreed": 0, "disagreed": 0, "agreement_rate": None, "errors": 0, "mean_latency_ms": None, "recent": []}
        agreed = sum(1 for r in rows if r[6])
        errors = sum(1 for r in rows if r[7])
        return {
            "total": total,
            "agreed": agreed,
            "disagreed": total - agreed,
            "agreement_rate": round(agreed / total, 4),
            "errors": errors,
            "mean_latency_ms": round(sum(r[8] for r in rows) / total, 4),
            "recent": [
                {"event_id": r[0], "model_version": r[1], "feature_status": r[2], "shadow_action": r[3],
                 "shadow_score": r[4], "live_action": r[5], "agreed": bool(r[6]),
                 "fallback_or_error": bool(r[7]), "shadow_latency_ms": round(r[8], 4)}
                for r in rows[:20]
            ],
        }

    @app.get("/models/shadow")
    def shadow_status():
        return {"shadow_enabled": shadow_enabled, **_shadow_summary()}

    @app.get("/models/status")
    def model_status():
        base = {"serving_mode": mode, "shadow_enabled": shadow_enabled, "experimental_ml_only": True}
        if ml_service is None:
            return base | {"model_loaded": False, "active_version": None}
        return base | ml_service.status()

    @app.post("/models/switch")
    def switch_model(payload: dict = Body(...)):
        if ml_service is None:
            raise HTTPException(400, "ML serving is not enabled in this runtime")
        try:
            loaded = ml_service.load_model(version=payload.get("version"), alias=payload.get("alias"))
        except Exception as exc:
            raise HTTPException(422, str(exc)) from exc
        return {"status": "switched", "version": loaded.version, "artifact_sha256": loaded.artifact_sha256}

    @app.post("/models/rollback")
    def rollback_model(payload: dict | None = Body(default=None)):
        if ml_service is None:
            raise HTTPException(400, "ML serving is not enabled in this runtime")
        target = payload.get("version") if payload else None
        try:
            res = ml_service.rollback(target_version=target)
        except Exception as exc:
            raise HTTPException(400, str(exc)) from exc
        return {"status": "rolled_back", **res}

    install_history(app, connect, store=store)
    from console_api import install_console
    install_console(
        app, connect, score_usd_amount_v1,
        store=store, feature_store=feature_store, ml_service=ml_service,
        serving_mode=mode, shadow_summary_fn=_shadow_summary if shadow_enabled else None,
    )

    dashboard = Path(__file__).parent / "dashboard" / "dist"
    if dashboard.is_dir():
        app.mount("/", StaticFiles(directory=dashboard, html=True), name="dashboard")
    return app


app = create_app(os.getenv("AEGIS_DB_URL") or os.getenv("AEGIS_DB", "aegis.sqlite3"))
