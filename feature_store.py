"""Versioned Redis online feature store with atomic out-of-order protection and fallback metrics."""
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
import os
from threading import Lock
from time import perf_counter, sleep

import redis
from redis.exceptions import RedisError

FEATURE_VERSION = "account-behavioral-v1"
HOUR_MS = 3_600_000
DAY_MS = 86_400_000
WEEK_MS = 7 * DAY_MS

FEATURE_DEFINITIONS: dict[str, dict] = {
    FEATURE_VERSION: {
        "windows_ms": {"1h": HOUR_MS, "24h": DAY_MS, "7d": WEEK_MS},
        "ttl_seconds_default": 8 * 86_400,
        "stale_threshold_ms_default": DAY_MS,
        "semantics": "Strictly causal (< occurred_at), deduplicated by event_id, monotonic watermark on latest state.",
    }
}

_INGEST_LUA = """
local events_key = KEYS[1]
local seen_key = KEYS[2]
local state_key = KEYS[3]

local event_id = ARGV[1]
local occurred_ms = tonumber(ARGV[2])
local amount_minor = tonumber(ARGV[3])
local kafka_offset = tonumber(ARGV[4])
local updated_ms = tonumber(ARGV[5])
local ttl_ms = tonumber(ARGV[6])
local week_ms = tonumber(ARGV[7])
local version = ARGV[8]
local sig = ARGV[9]

local prev_sig = redis.call('HGET', seen_key, event_id)
if prev_sig then
    if prev_sig == sig then
        redis.call('PEXPIRE', events_key, ttl_ms)
        redis.call('PEXPIRE', seen_key, ttl_ms)
        redis.call('PEXPIRE', state_key, ttl_ms)
        return {'duplicate', 0}
    end
    return {'conflict', 0}
end

local latest_ms = tonumber(redis.call('HGET', state_key, 'latest_occurred_ms') or '-1')
local latest_off = tonumber(redis.call('HGET', state_key, 'latest_offset') or '-999999999')
local prev_upd = tonumber(redis.call('HGET', state_key, 'feature_updated_ms') or '0')

if latest_ms >= 0 and occurred_ms < (latest_ms - week_ms) then
    return {'expired_out_of_order', 1}
end

redis.call('HSET', seen_key, event_id, sig)
local member = tostring(occurred_ms) .. ':' .. tostring(kafka_offset) .. ':' .. tostring(amount_minor) .. ':' .. event_id
redis.call('ZADD', events_key, occurred_ms, member)

local max_ms = math.max(latest_ms, occurred_ms)
local prune_before = max_ms - week_ms
if prune_before > 0 then
    redis.call('ZREMRANGEBYSCORE', events_key, '-inf', prune_before - 1)
end

local is_newer = (latest_ms < 0) or (occurred_ms > latest_ms) or (occurred_ms == latest_ms and kafka_offset >= latest_off)
local status = 'written'
local out_of_order = 0
if is_newer then
    redis.call('HSET', state_key,
        'latest_occurred_ms', tostring(occurred_ms),
        'latest_offset', tostring(kafka_offset),
        'latest_event_id', event_id,
        'last_tx_amount_minor', tostring(amount_minor),
        'feature_updated_ms', tostring(math.max(prev_upd, updated_ms)),
        'feature_version', version
    )
else
    out_of_order = 1
    status = 'out_of_order_preserved'
    redis.call('HSET', state_key,
        'feature_updated_ms', tostring(math.max(prev_upd, updated_ms)),
        'feature_version', version
    )
end

redis.call('PEXPIRE', events_key, ttl_ms)
redis.call('PEXPIRE', seen_key, ttl_ms)
redis.call('PEXPIRE', state_key, ttl_ms)
return {status, out_of_order}
"""

_SNAPSHOT_LUA = """
local state_key = KEYS[1]
local as_of_ms = tonumber(ARGV[1])
local kafka_offset = tonumber(ARGV[2])
local prior_count_24h = tonumber(ARGV[3])
local prior_amount_24h = tonumber(ARGV[4])
local updated_ms = tonumber(ARGV[5])
local ttl_ms = tonumber(ARGV[6])
local version = ARGV[7]

local latest_ms = tonumber(redis.call('HGET', state_key, 'latest_occurred_ms') or '-1')
local latest_off = tonumber(redis.call('HGET', state_key, 'latest_offset') or '-999999999')

if latest_ms >= 0 and (as_of_ms < latest_ms or (as_of_ms == latest_ms and kafka_offset < latest_off)) then
    return 'stale_rejected'
end

local prev_upd = tonumber(redis.call('HGET', state_key, 'feature_updated_ms') or '0')
redis.call('HSET', state_key,
    'latest_occurred_ms', tostring(as_of_ms),
    'latest_offset', tostring(kafka_offset),
    'snapshot_count_24h', tostring(prior_count_24h),
    'snapshot_amount_minor_24h', tostring(prior_amount_24h),
    'feature_updated_ms', tostring(math.max(prev_upd, updated_ms)),
    'feature_version', version
)
redis.call('PEXPIRE', state_key, ttl_ms)
return 'snapshot_written'
"""


def _to_ms(dt: datetime | None) -> int:
    stamp = datetime.now(UTC) if dt is None else dt.astimezone(UTC)
    return int(round(stamp.timestamp() * 1000))


@dataclass
class AccountFeatures:
    """Point-in-time account behavioral feature vector with explicit freshness and latency separation."""

    account_id: str
    feature_version: str
    status: str  # hit | missing | stale | unavailable
    tx_count_1h: int = 0
    tx_amount_minor_1h: int = 0
    tx_count_24h: int = 0
    tx_amount_minor_24h: int = 0
    tx_count_7d: int = 0
    tx_amount_minor_7d: int = 0
    avg_amount_minor_24h: float = 0.0
    last_tx_amount_minor: int = 0
    last_event_ts_ms: int | None = None
    last_kafka_offset: int | None = None
    feature_updated_at_ms: int | None = None
    feature_processing_delay_ms: float | None = None
    feature_freshness_ms: float | None = None
    redis_read_ms: float = 0.0
    fallback_used: bool = False

    def to_dict(self) -> dict:
        return asdict(self)


def compute_reference_features(events: list[dict], account_id: str, as_of: datetime, exclude_event_id: str | None = None, max_offset: int | None = None) -> dict:
    """Independent pure-Python reference calculation for strict causal rolling-window parity."""
    as_of_ms = _to_ms(as_of)
    c1, a1, c24, a24, c7, a7 = 0, 0, 0, 0, 0, 0
    seen_ids: set[str] = set()
    for ev in events:
        if ev["account_id"] != account_id:
            continue
        eid = str(ev["event_id"])
        if eid in seen_ids or (exclude_event_id and eid == str(exclude_event_id)):
            continue
        seen_ids.add(eid)
        ev_ms = _to_ms(ev["occurred_at"]) if isinstance(ev["occurred_at"], datetime) else int(ev["occurred_at"])
        ev_off = ev.get("kafka_offset")
        if ev_ms >= as_of_ms:
            continue
        if max_offset is not None and ev_off is not None and int(ev_off) >= int(max_offset):
            continue
        amt = int(ev["amount_minor"])
        if ev_ms >= as_of_ms - WEEK_MS:
            c7 += 1
            a7 += amt
        if ev_ms >= as_of_ms - DAY_MS:
            c24 += 1
            a24 += amt
        if ev_ms >= as_of_ms - HOUR_MS:
            c1 += 1
            a1 += amt
    return {
        "tx_count_1h": c1,
        "tx_amount_minor_1h": a1,
        "tx_count_24h": c24,
        "tx_amount_minor_24h": a24,
        "tx_count_7d": c7,
        "tx_amount_minor_7d": a7,
        "avg_amount_minor_24h": (a24 / c24) if c24 else 0.0,
    }


class RedisFeatureStore:
    """Redis-backed online feature store with pooling, timeouts, bounded retries, and stale protection."""

    def __init__(
        self,
        url: str | None = None,
        *,
        feature_version: str = FEATURE_VERSION,
        ttl_seconds: int = 8 * 86_400,
        stale_threshold_ms: int = DAY_MS,
        socket_timeout: float = 0.4,
        max_retries: int = 2,
        retry_backoff_ms: float = 10.0,
    ):
        self.url = url or os.getenv("AEGIS_REDIS_URL", "redis://127.0.0.1:6379/0")
        self.feature_version = feature_version
        self.ttl_ms = int(ttl_seconds * 1000)
        self.stale_threshold_ms = int(stale_threshold_ms)
        self.max_retries = max_retries
        self.retry_backoff_s = retry_backoff_ms / 1000.0
        self.pool = redis.ConnectionPool.from_url(
            self.url,
            max_connections=24,
            socket_timeout=socket_timeout,
            socket_connect_timeout=socket_timeout,
            decode_responses=True,
        )
        self.client = redis.Redis(connection_pool=self.pool)
        self._ingest_script = self.client.register_script(_INGEST_LUA)
        self._snapshot_script = self.client.register_script(_SNAPSHOT_LUA)
        self._lock = Lock()
        self._metrics = {
            "hits": 0,
            "misses": 0,
            "stale_hits": 0,
            "errors": 0,
            "fallbacks": 0,
            "writes": 0,
            "duplicates_skipped": 0,
            "conflicts": 0,
            "stale_writes_rejected": 0,
            "out_of_order_preserved": 0,
        }

    def _keys(self, account_id: str) -> tuple[str, str, str]:
        prefix = f"aegis:fs:{self.feature_version}:acct:{account_id}"
        return f"{prefix}:events", f"{prefix}:seen", f"{prefix}:state"

    def _inc(self, name: str, delta: int = 1) -> None:
        with self._lock:
            self._metrics[name] = self._metrics.get(name, 0) + delta

    def _with_retry(self, fn):
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                return fn()
            except RedisError as exc:
                last_exc = exc
                if attempt < self.max_retries:
                    sleep(self.retry_backoff_s * (attempt + 1))
        raise last_exc  # type: ignore[misc]

    def health_check(self) -> bool:
        try:
            return bool(self.client.ping())
        except RedisError:
            return False

    def metrics(self) -> dict:
        with self._lock:
            data = dict(self._metrics)
        total_reads = data["hits"] + data["misses"] + data["stale_hits"] + data["errors"]
        data["total_reads"] = total_reads
        data["hit_rate"] = round(data["hits"] / total_reads, 4) if total_reads else None
        data["feature_version"] = self.feature_version
        data["ttl_seconds"] = self.ttl_ms // 1000
        return data

    def record_event(
        self,
        *,
        event_id: str,
        account_id: str,
        occurred_at: datetime,
        amount_minor: int,
        kafka_offset: int = -1,
        updated_at: datetime | None = None,
    ) -> dict:
        """Atomically record a canonical event with idempotency, TTL pruning, and monotonic watermark protection."""
        ev_ms = _to_ms(occurred_at)
        upd_ms = _to_ms(updated_at)
        sig = f"{ev_ms}:{int(amount_minor)}"
        events_k, seen_k, state_k = self._keys(account_id)

        def _exec():
            return self._ingest_script(
                keys=[events_k, seen_k, state_k],
                args=[
                    str(event_id),
                    str(ev_ms),
                    str(int(amount_minor)),
                    str(int(kafka_offset)),
                    str(upd_ms),
                    str(self.ttl_ms),
                    str(WEEK_MS),
                    self.feature_version,
                    sig,
                ],
            )

        res = self._with_retry(_exec)
        status = str(res[0])
        if status == "duplicate":
            self._inc("duplicates_skipped")
        elif status == "conflict":
            self._inc("conflicts")
        elif status == "out_of_order_preserved":
            self._inc("writes")
            self._inc("out_of_order_preserved")
        elif status == "expired_out_of_order":
            self._inc("stale_writes_rejected")
        else:
            self._inc("writes")
        return {"status": status, "out_of_order": bool(int(res[1]))}

    def write_snapshot(
        self,
        *,
        account_id: str,
        as_of: datetime,
        prior_count_24h: int,
        prior_amount_minor_24h: int,
        kafka_offset: int = -1,
        updated_at: datetime | None = None,
    ) -> str:
        """Write a materialized account feature snapshot only if it is not older than existing Redis state."""
        as_of_ms = _to_ms(as_of)
        upd_ms = _to_ms(updated_at)
        _, _, state_k = self._keys(account_id)

        def _exec():
            return self._snapshot_script(
                keys=[state_k],
                args=[
                    str(as_of_ms),
                    str(int(kafka_offset)),
                    str(int(prior_count_24h)),
                    str(int(prior_amount_minor_24h)),
                    str(upd_ms),
                    str(self.ttl_ms),
                    self.feature_version,
                ],
            )

        status = str(self._with_retry(_exec))
        if status == "stale_rejected":
            self._inc("stale_writes_rejected")
        else:
            self._inc("writes")
        return status

    def read_features(
        self,
        account_id: str,
        as_of: datetime,
        *,
        exclude_event_id: str | None = None,
        max_offset: int | None = None,
        now: datetime | None = None,
    ) -> AccountFeatures:
        """Read strictly causal account behavioral features with bounded retry and graceful fallback."""
        as_of_ms = _to_ms(as_of)
        now_ms = _to_ms(now)
        events_k, _, state_k = self._keys(account_id)
        start_read = perf_counter()

        try:
            def _fetch():
                pipe = self.client.pipeline(transaction=False)
                pipe.hgetall(state_k)
                pipe.zrangebyscore(events_k, as_of_ms - WEEK_MS, as_of_ms)
                return pipe.execute()

            state, raw_members = self._with_retry(_fetch)
            elapsed_ms = (perf_counter() - start_read) * 1000.0
        except RedisError:
            elapsed_ms = (perf_counter() - start_read) * 1000.0
            self._inc("errors")
            self._inc("fallbacks")
            return AccountFeatures(
                account_id=account_id,
                feature_version=self.feature_version,
                status="unavailable",
                redis_read_ms=elapsed_ms,
                fallback_used=True,
            )

        if not state and not raw_members:
            self._inc("misses")
            return AccountFeatures(
                account_id=account_id,
                feature_version=self.feature_version,
                status="missing",
                redis_read_ms=elapsed_ms,
                fallback_used=False,
            )

        c1 = a1 = c24 = a24 = c7 = a7 = 0
        excl = str(exclude_event_id) if exclude_event_id else None
        for item in raw_members:
            parts = item.split(":", 3)
            if len(parts) != 4:
                continue
            ev_ms = int(parts[0])
            ev_off = int(parts[1])
            amt = int(parts[2])
            ev_id = parts[3]
            if ev_ms >= as_of_ms or (excl is not None and ev_id == excl):
                continue
            if max_offset is not None and ev_off >= 0 and ev_off >= int(max_offset):
                continue
            if ev_ms >= as_of_ms - WEEK_MS:
                c7 += 1
                a7 += amt
            if ev_ms >= as_of_ms - DAY_MS:
                c24 += 1
                a24 += amt
            if ev_ms >= as_of_ms - HOUR_MS:
                c1 += 1
                a1 += amt

        latest_ms = int(state["latest_occurred_ms"]) if "latest_occurred_ms" in state else None
        latest_off = int(state["latest_offset"]) if "latest_offset" in state else None
        upd_ms = int(state["feature_updated_ms"]) if "feature_updated_ms" in state else None
        last_amt = int(state.get("last_tx_amount_minor", 0))
        proc_delay = float(max(0, upd_ms - latest_ms)) if (upd_ms is not None and latest_ms is not None) else None
        freshness = float(max(0, now_ms - upd_ms)) if upd_ms is not None else None

        if freshness is not None and freshness > self.stale_threshold_ms:
            self._inc("stale_hits")
            self._inc("fallbacks")
            return AccountFeatures(
                account_id=account_id,
                feature_version=state.get("feature_version", self.feature_version),
                status="stale",
                tx_count_1h=0,
                tx_amount_minor_1h=0,
                tx_count_24h=0,
                tx_amount_minor_24h=0,
                tx_count_7d=0,
                tx_amount_minor_7d=0,
                avg_amount_minor_24h=0.0,
                last_tx_amount_minor=last_amt,
                last_event_ts_ms=latest_ms,
                last_kafka_offset=latest_off,
                feature_updated_at_ms=upd_ms,
                feature_processing_delay_ms=proc_delay,
                feature_freshness_ms=freshness,
                redis_read_ms=elapsed_ms,
                fallback_used=True,
            )

        self._inc("hits")
        return AccountFeatures(
            account_id=account_id,
            feature_version=state.get("feature_version", self.feature_version),
            status="hit",
            tx_count_1h=c1,
            tx_amount_minor_1h=a1,
            tx_count_24h=c24,
            tx_amount_minor_24h=a24,
            tx_count_7d=c7,
            tx_amount_minor_7d=a7,
            avg_amount_minor_24h=(a24 / c24) if c24 else 0.0,
            last_tx_amount_minor=last_amt,
            last_event_ts_ms=latest_ms,
            last_kafka_offset=latest_off,
            feature_updated_at_ms=upd_ms,
            feature_processing_delay_ms=proc_delay,
            feature_freshness_ms=freshness,
            redis_read_ms=elapsed_ms,
            fallback_used=False,
        )
