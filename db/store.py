"""SQLAlchemy persistence backend supporting PostgreSQL (with pooling) and SQLite URLs."""
from contextlib import contextmanager
from datetime import UTC, date, datetime, time, timedelta
import json
from time import perf_counter
from uuid import uuid4

from fastapi import HTTPException
from sqlalchemy import create_engine, delete, event, func, select, text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from db.models import (
    BackfillRecord,
    Base,
    ConfirmationRecord,
    DailyMetricRecord,
    DecisionRecord,
    ExperimentRecord,
    RuleChangeRecord,
    ScoringMetricRecord,
    ShadowPredictionRecord,
    TransactionRecord,
)
from events import Transaction
import rule_registry


def is_sqlalchemy_url(target: str) -> bool:
    """Return True when the database target is a SQLAlchemy connection URL."""
    return isinstance(target, str) and target.startswith(("postgresql", "sqlite+"))


def _utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


class SQLAlchemyStore:
    """Transactional persistence store for transactions, decisions, confirmations, and audits."""

    def __init__(self, url: str, auto_create: bool = False):
        self.url = url
        self.backend_name = "PostgreSQL" if url.startswith("postgresql") else "SQLite-SQLAlchemy"
        kwargs: dict = {"future": True}
        if url.startswith("postgresql"):
            kwargs.update(
                pool_size=5,
                max_overflow=10,
                pool_pre_ping=True,
                pool_recycle=1800,
            )
        else:
            kwargs["connect_args"] = {"check_same_thread": False}
        self.engine = create_engine(url, **kwargs)
        if not url.startswith("postgresql"):
            @event.listens_for(self.engine, "connect")
            def _enable_sqlite_fks(dbapi_conn, _conn_record):
                cur = dbapi_conn.cursor()
                cur.execute("PRAGMA foreign_keys=ON")
                cur.close()
        self.Session = sessionmaker(bind=self.engine, expire_on_commit=False, future=True)
        if auto_create:
            Base.metadata.create_all(self.engine)

    @contextmanager
    def transaction(self):
        session = self.Session()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def ensure_schema(self):
        Base.metadata.create_all(self.engine)

    def health_check(self) -> bool:
        try:
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return True
        except SQLAlchemyError:
            return False

    def active_rule(self, session=None) -> str:
        if session is not None:
            row = session.execute(
                select(RuleChangeRecord.version).order_by(RuleChangeRecord.id.desc()).limit(1)
            ).first()
            return row[0] if row else "usd-amount-v1"
        with self.Session() as s:
            return self.active_rule(s)

    def change_rule(self, version: str, actor: str = "cli", reason: str = "") -> dict:
        with self.transaction() as s:
            current = self.active_rule(s)
            operation = "Promotion"
            if version == "rollback":
                prev = s.execute(
                    select(RuleChangeRecord.previous).order_by(RuleChangeRecord.id.desc()).limit(1)
                ).first()
                if not prev:
                    raise ValueError("No previous version")
                version, operation = prev[0], "Rollback"
            if version not in rule_registry.LIMITS or version == current:
                raise ValueError("Choose a different registered version")
            now = datetime.now(UTC)
            s.add(
                RuleChangeRecord(
                    version=version,
                    previous=current,
                    operation=operation,
                    actor=actor,
                    reason=reason,
                    recorded_at=now,
                )
            )
            return {"version": version, "previous": current, "operation": operation, "recorded_at": now.isoformat()}

    def ingest_transaction(self, event: Transaction, score_fn) -> tuple[dict, int]:
        utc_event = event.model_copy(update={"occurred_at": event.occurred_at.astimezone(UTC)})
        payload = utc_event.model_dump_json()
        key = str(event.event_id)

        try:
            with self.transaction() as s:
                existing_tx = s.get(TransactionRecord, key)
                if existing_tx is not None:
                    if existing_tx.payload_json != payload:
                        raise HTTPException(409, "Event ID already belongs to another payload")
                    existing_dec = s.execute(
                        select(DecisionRecord).where(DecisionRecord.event_id == key)
                    ).scalar_one()
                    return json.loads(existing_dec.decision_json), 200

                version = self.active_rule(s)
                start = perf_counter()
                decision = score_fn(event, version)
                elapsed_ms = (perf_counter() - start) * 1000.0
                now = datetime.now(UTC)
                decision_dict = decision.model_dump(mode="json")
                decision_json = decision.model_dump_json()

                s.add(
                    TransactionRecord(
                        event_id=key,
                        account_id=utc_event.account_id,
                        occurred_at=utc_event.occurred_at,
                        amount_minor=utc_event.amount_minor,
                        currency=utc_event.currency,
                        payload_json=payload,
                        created_at=now,
                    )
                )
                # Flush parent transaction before child decision/metric rows so PostgreSQL FKs always resolve.
                s.flush()
                s.add(
                    DecisionRecord(
                        decision_id=str(getattr(decision, "decision_id", None) or uuid4()),
                        event_id=key,
                        action=decision.action,
                        reason=decision.reason,
                        reason_codes_json=json.dumps(getattr(decision, "reason_codes", [decision.reason])),
                        risk_score=getattr(decision, "risk_score", None),
                        serving_mode=getattr(decision, "serving_mode", "rule"),
                        rule_version=decision.rule_version,
                        model_version=getattr(decision, "model_version", None),
                        feature_version=getattr(decision, "feature_version", "payment-amount-v1"),
                        feature_freshness_ms=getattr(decision, "feature_freshness_ms", None),
                        fallback_used=bool(getattr(decision, "fallback_used", False)),
                        processing_latency_ms=getattr(decision, "processing_latency_ms", elapsed_ms),
                        decided_at=now,
                        decision_json=decision_json,
                    )
                )
                s.add(ScoringMetricRecord(event_id=key, recorded_at=now, elapsed_ms=elapsed_ms))
                return decision_dict, 201
        except IntegrityError:
            with self.Session() as s:
                existing_tx = s.get(TransactionRecord, key)
                if existing_tx is None:
                    raise
                if existing_tx.payload_json != payload:
                    raise HTTPException(409, "Event ID already belongs to another payload")
                existing_dec = s.execute(
                    select(DecisionRecord).where(DecisionRecord.event_id == key)
                ).scalar_one()
                return json.loads(existing_dec.decision_json), 200

    def recent_decisions(self, limit: int) -> list[dict]:
        with self.Session() as s:
            rows = s.execute(
                select(DecisionRecord.decision_json)
                .order_by(DecisionRecord.decided_at.desc(), DecisionRecord.event_id.desc())
                .limit(limit)
            ).scalars()
            return [json.loads(r) for r in rows]

    def get_decision_pair(self, event_id: str) -> tuple[str, str] | None:
        with self.Session() as s:
            row = s.execute(
                select(TransactionRecord.payload_json, DecisionRecord.decision_json)
                .join(DecisionRecord, DecisionRecord.event_id == TransactionRecord.event_id)
                .where(TransactionRecord.event_id == event_id)
            ).first()
            return (row[0], row[1]) if row else None

    def record_confirmation(self, event_id: str, fraud: bool, confirmed_at: datetime) -> None:
        stamp = confirmed_at.astimezone(UTC)
        with self.transaction() as s:
            tx = s.get(TransactionRecord, event_id)
            if tx is None:
                raise HTTPException(404, "Unknown payment")
            if stamp < _utc(tx.occurred_at) or stamp > datetime.now(UTC):
                raise HTTPException(422, "Confirmation must fall between payment time and now")
            prev = s.get(ConfirmationRecord, event_id)
            if prev is not None:
                if _utc(prev.confirmed_at) != stamp or bool(prev.fraud) != bool(fraud):
                    raise HTTPException(409, "A different confirmation already exists")
                return
            s.add(
                ConfirmationRecord(
                    event_id=event_id,
                    confirmed_at=stamp,
                    fraud=bool(fraud),
                    recorded_at=datetime.now(UTC),
                )
            )

    def get_history(self, event_id: str, cutoff: datetime) -> dict | None:
        cutoff_utc = cutoff.astimezone(UTC)
        with self.Session() as s:
            row = s.execute(
                select(
                    TransactionRecord.account_id,
                    TransactionRecord.occurred_at,
                    TransactionRecord.amount_minor,
                    ScoringMetricRecord.recorded_at,
                    DecisionRecord.rule_version,
                )
                .join(DecisionRecord, DecisionRecord.event_id == TransactionRecord.event_id)
                .outerjoin(ScoringMetricRecord, ScoringMetricRecord.event_id == TransactionRecord.event_id)
                .where(TransactionRecord.event_id == event_id)
            ).first()
            if row is None:
                return None
            account, occurred_raw, amount, recorded_raw, version = row
            occurred = _utc(occurred_raw)
            if occurred > cutoff_utc:
                return None
            prior_count, prior_avg = s.execute(
                select(func.count(TransactionRecord.event_id), func.avg(TransactionRecord.amount_minor)).where(
                    TransactionRecord.account_id == account,
                    TransactionRecord.occurred_at < occurred,
                )
            ).one()
            conf = s.execute(
                select(ConfirmationRecord.confirmed_at, ConfirmationRecord.fraud).where(
                    ConfirmationRecord.event_id == event_id,
                    ConfirmationRecord.confirmed_at <= cutoff_utc,
                )
            ).first()
        timeline = [[occurred.isoformat(), "Payment occurred"]]
        if recorded_raw is not None:
            recorded = _utc(recorded_raw)
            if recorded <= cutoff_utc:
                timeline.append([recorded.isoformat(), "Decision recorded"])
        if conf is not None:
            timeline.append([_utc(conf[0]).isoformat(), "Confirmed fraud" if conf[1] else "Confirmed legitimate"])
        return {
            "timeline": sorted(timeline),
            "prior_count": int(prior_count or 0),
            "prior_average_minor": float(prior_avg) if prior_avg is not None else None,
            "feature_version": "payment-amount-v1",
            "reason_code": "AMOUNT_AT_OR_ABOVE_LIMIT" if amount >= rule_registry.LIMITS.get(version, 100000) else "BELOW_LIMIT",
            "comparison": {v: "review" if amount >= limit else "allow" for v, limit in rule_registry.LIMITS.items()},
        }

    def archive(self, before: datetime, offset: int) -> dict:
        cutoff_utc = before.astimezone(UTC)
        with self.Session() as s:
            rows = s.execute(
                select(TransactionRecord.payload_json, DecisionRecord.decision_json)
                .join(DecisionRecord, DecisionRecord.event_id == TransactionRecord.event_id)
                .where(TransactionRecord.occurred_at <= cutoff_utc)
                .order_by(TransactionRecord.occurred_at.desc(), TransactionRecord.event_id.asc())
                .limit(201)
                .offset(offset)
            ).all()
        return {
            "rows": [dict(json.loads(p), decision=json.loads(d)) for p, d in rows[:200]],
            "more": len(rows) > 200,
        }

    def save_experiment(self, result: dict) -> None:
        with self.transaction() as s:
            s.add(ExperimentRecord(result_json=json.dumps(result), created_at=datetime.now(UTC)))

    def console_stats(self) -> dict:
        with self.Session() as s:
            recent_pairs = s.execute(
                select(TransactionRecord.payload_json, DecisionRecord.decision_json)
                .join(DecisionRecord, DecisionRecord.event_id == TransactionRecord.event_id)
                .order_by(DecisionRecord.decided_at.desc(), TransactionRecord.event_id.desc())
                .limit(200)
            ).all()
            rows = [dict(json.loads(p), decision=json.loads(d)) for p, d in recent_pairs]
            total = s.execute(select(func.count(DecisionRecord.event_id))).scalar_one()
            reviews = s.execute(
                select(func.count(DecisionRecord.event_id)).where(DecisionRecord.action == "review")
            ).scalar_one()

            tx_dates = s.execute(select(TransactionRecord.occurred_at, TransactionRecord.amount_minor)).all()
            day_counts: dict[str, int] = {}
            bands: dict[str, int] = {}
            newest_dt = None
            for occ_raw, amt in tx_dates:
                occ = _utc(occ_raw)
                day_key = occ.date().isoformat()
                day_counts[day_key] = day_counts.get(day_key, 0) + 1
                band = "Low" if amt < 50000 else "Elevated" if amt < 100000 else "Review"
                bands[band] = bands.get(band, 0) + 1
                if newest_dt is None or occ > newest_dt:
                    newest_dt = occ
            trend = sorted(day_counts.items())[-14:]

            experiments = [
                json.loads(r)
                for r in s.execute(
                    select(ExperimentRecord.result_json).order_by(ExperimentRecord.id.desc()).limit(20)
                ).scalars()
            ]
            labelled = s.execute(select(func.count(ConfirmationRecord.event_id))).scalar_one()
            fraud = s.execute(
                select(func.count(ConfirmationRecord.event_id)).where(ConfirmationRecord.fraud.is_(True))
            ).scalar_one()
            latency, scored = s.execute(
                select(func.avg(ScoringMetricRecord.elapsed_ms), func.count(ScoringMetricRecord.event_id))
            ).one()
            backfills = [
                {"Start": b.start_day, "End": b.end_day, "Finished UTC": _utc(b.finished_at).isoformat()}
                for b in s.execute(select(BackfillRecord).order_by(BackfillRecord.id.desc()).limit(20)).scalars()
            ]
            rule_changes = [
                {
                    "Version": rc.version,
                    "Previous": rc.previous,
                    "Action": rc.operation,
                    "Recorded UTC": _utc(rc.recorded_at).isoformat(),
                }
                for rc in s.execute(select(RuleChangeRecord).order_by(RuleChangeRecord.id.desc()).limit(30)).scalars()
            ]
        return {
            "rows": rows,
            "total": int(total or 0),
            "reviews": int(reviews or 0),
            "trend": trend,
            "experiments": experiments,
            "labelled": int(labelled or 0),
            "fraud": int(fraud or 0),
            "mean_score_ms": float(latency) if latency is not None else None,
            "scored": int(scored or 0),
            "newest": newest_dt.isoformat() if newest_dt else None,
            "bands": bands,
            "backfills": backfills,
            "rule_changes": rule_changes,
            "storage_backend": self.backend_name,
            "storage_online": self.health_check(),
        }

    def rebuild_daily_metrics(self, start: date, end: date) -> list[tuple[str, int, int, int]]:
        if start > end:
            raise ValueError("start must be on or before end")
        start_dt = datetime.combine(start, time.min, tzinfo=UTC)
        end_dt = datetime.combine(end + timedelta(days=1), time.min, tzinfo=UTC)
        with self.transaction() as s:
            s.execute(
                delete(DailyMetricRecord).where(
                    DailyMetricRecord.day >= start.isoformat(),
                    DailyMetricRecord.day <= end.isoformat(),
                )
            )
            joined = s.execute(
                select(TransactionRecord.occurred_at, TransactionRecord.amount_minor, DecisionRecord.action)
                .join(DecisionRecord, DecisionRecord.event_id == TransactionRecord.event_id)
                .where(TransactionRecord.occurred_at >= start_dt, TransactionRecord.occurred_at < end_dt)
            ).all()
            grouped: dict[str, list[int]] = {}
            for occ_raw, amt, action in joined:
                day_key = _utc(occ_raw).date().isoformat()
                bucket = grouped.setdefault(day_key, [0, 0, 0])
                bucket[0] += 1
                bucket[1] += int(amt)
                bucket[2] += 1 if action == "review" else 0
            for day_key, (cnt, total_amt, rev_cnt) in sorted(grouped.items()):
                s.add(DailyMetricRecord(day=day_key, payments=cnt, amount_minor=total_amt, reviews=rev_cnt))
            s.add(BackfillRecord(start_day=start.isoformat(), end_day=end.isoformat(), finished_at=datetime.now(UTC)))
            rows = s.execute(
                select(
                    DailyMetricRecord.day,
                    DailyMetricRecord.payments,
                    DailyMetricRecord.amount_minor,
                    DailyMetricRecord.reviews,
                )
                .where(DailyMetricRecord.day >= start.isoformat(), DailyMetricRecord.day <= end.isoformat())
                .order_by(DailyMetricRecord.day)
            ).all()
            return [(r[0], int(r[1]), int(r[2]), int(r[3])) for r in rows]

    def record_shadow(
        self,
        *,
        event_id: str,
        model_version: str,
        feature_version: str,
        feature_status: str,
        shadow_action: str,
        shadow_score: float | None,
        live_action: str,
        agreed: bool,
        fallback_or_error: bool,
        error_detail: str | None,
        shadow_latency_ms: float,
    ) -> None:
        try:
            with self.transaction() as s:
                s.add(
                    ShadowPredictionRecord(
                        event_id=str(event_id),
                        model_version=model_version,
                        feature_version=feature_version,
                        feature_status=feature_status,
                        shadow_action=shadow_action,
                        shadow_score=shadow_score,
                        live_action=live_action,
                        agreed=agreed,
                        fallback_or_error=fallback_or_error,
                        error_detail=error_detail,
                        shadow_latency_ms=shadow_latency_ms,
                        recorded_at=datetime.now(UTC),
                    )
                )
        except IntegrityError:
            pass  # Duplicate shadow delivery is safely ignored without affecting live path

    def shadow_summary(self) -> dict:
        with self.Session() as s:
            rows = s.execute(
                select(ShadowPredictionRecord).order_by(ShadowPredictionRecord.id.desc()).limit(200)
            ).scalars().all()
        total = len(rows)
        if not total:
            return {"total": 0, "agreed": 0, "disagreed": 0, "agreement_rate": None, "errors": 0, "mean_latency_ms": None, "recent": []}
        agreed = sum(1 for r in rows if r.agreed)
        errors = sum(1 for r in rows if r.fallback_or_error)
        mean_lat = sum(r.shadow_latency_ms for r in rows) / total
        recent = [
            {
                "event_id": r.event_id,
                "model_version": r.model_version,
                "feature_status": r.feature_status,
                "shadow_action": r.shadow_action,
                "shadow_score": r.shadow_score,
                "live_action": r.live_action,
                "agreed": r.agreed,
                "fallback_or_error": r.fallback_or_error,
                "shadow_latency_ms": round(r.shadow_latency_ms, 4),
            }
            for r in rows[:20]
        ]
        return {
            "total": total,
            "agreed": agreed,
            "disagreed": total - agreed,
            "agreement_rate": round(agreed / total, 4),
            "errors": errors,
            "mean_latency_ms": round(mean_lat, 4),
            "recent": recent,
        }
