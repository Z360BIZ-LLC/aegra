import json
import logging
import re
from functools import lru_cache
from typing import Annotated
from urllib.parse import parse_qsl, quote_plus, urlencode

from pydantic import BeforeValidator, Field, computed_field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from aegra_api import __version__
from aegra_api.constants import MULTIHOST_URL_RE

_logger = logging.getLogger(__name__)

# libpq sslmode → asyncpg ssl query param. asyncpg's ssl param validates
# via SSLMode.parse(), which accepts libpq spellings only — "true"/"false"
# raise ClientConfigurationError. asyncpg has no "allow"; map it to "prefer"
# (the closest try-TLS-then-fallback mode).
_SSLMODE_TO_ASYNCPG: dict[str, str] = {
    "disable": "disable",
    "allow": "prefer",
    "prefer": "prefer",
    "require": "require",
    "verify-ca": "verify-ca",
    "verify-full": "verify-full",
}

# libpq params that asyncpg rejects as unknown kwargs. We strip these from
# the async URL — users who need them must use PG* env vars or a custom
# SSLContext, neither of which fits the URL-only fast path.
_LIBPQ_ONLY_PARAMS: frozenset[str] = frozenset(
    {
        "sslmode",
        "sslcert",
        "sslkey",
        "sslrootcert",
        "sslcrl",
        "channel_binding",
        "gssencmode",
        "target_session_attrs",
    }
)


def parse_lower(v: str) -> str:
    """Converts to lowercase and strips whitespace."""
    return v.strip().lower() if isinstance(v, str) else v


def parse_upper(v: str) -> str:
    """Converts to uppercase and strips whitespace."""
    return v.strip().upper() if isinstance(v, str) else v


# Custom types for automatic formatting
LowerStr = Annotated[str, BeforeValidator(parse_lower)]
UpperStr = Annotated[str, BeforeValidator(parse_upper)]


class EnvBase(BaseSettings):
    """Base settings model that ignores unknown environment variables."""

    model_config = SettingsConfigDict(
        extra="ignore",
    )


class AppSettings(EnvBase):
    """General application settings."""

    PROJECT_NAME: str = "Aegra"
    VERSION: str = __version__

    # Server config
    HOST: str = "0.0.0.0"  # nosec B104
    PORT: int = 2026
    SERVER_URL: str | None = None

    @model_validator(mode="after")
    def _validate_keepalive_interval(self) -> "AppSettings":
        """Reject non-positive keepalive intervals during settings validation."""
        if self.KEEPALIVE_INTERVAL_SECS <= 0:
            raise ValueError(f"KEEPALIVE_INTERVAL_SECS must be greater than 0, got {self.KEEPALIVE_INTERVAL_SECS}")
        return self

    @model_validator(mode="after")
    def _derive_server_url(self) -> "AppSettings":
        """Derive SERVER_URL from HOST/PORT when not explicitly set."""
        if self.SERVER_URL is None:
            host = "localhost" if self.HOST in ("0.0.0.0", "127.0.0.1") else self.HOST  # nosec B104
            object.__setattr__(self, "SERVER_URL", f"http://{host}:{self.PORT}")
        return self

    # App logic
    AEGRA_CONFIG: str = "aegra.json"  # Default config file path
    KEEPALIVE_INTERVAL_SECS: float = 5  # Heartbeat interval for join/wait endpoints
    AUTH_TYPE: LowerStr = "noop"
    ENV_MODE: UpperStr = "LOCAL"
    DEBUG: bool = False
    # Default 1000 matches LangGraph Platform threads.search (Agent Server OpenAPI max).
    MAX_SEARCH_LIMIT: int = Field(default=1000, ge=1)

    # Run alembic upgrade head on startup. Default True (dev / single-pod).
    # Set False for multi-pod K8s to avoid advisory-lock probe timeouts;
    # run migrations out-of-band via `aegra db upgrade`.
    RUN_MIGRATIONS_ON_STARTUP: bool = True

    # One-time backfill of materialized thread state on startup (for threads
    # created before the feature). Runs at most once per environment: guarded by
    # a Postgres advisory lock (single runner) and a completion marker (never
    # re-runs), rate-limited by batch size + inter-batch sleep. New threads
    # materialize on run completion, so after the first pass this is a no-op.
    BACKFILL_THREAD_STATE_ON_STARTUP: bool = True
    BACKFILL_BATCH_SIZE: int = 50
    BACKFILL_BATCH_SLEEP_S: float = 1.0

    # Logging
    LOG_LEVEL: UpperStr = "INFO"
    LOG_VERBOSITY: LowerStr = "verbose"
    LOG_EXCLUDE_PATHS: str = ""  # Comma-separated path prefixes to skip in access logs

    @computed_field
    @property
    def log_exclude_paths(self) -> tuple[str, ...]:
        """Parse LOG_EXCLUDE_PATHS into a tuple of path prefixes."""
        if not self.LOG_EXCLUDE_PATHS:
            return ()
        return tuple(part.strip() for part in self.LOG_EXCLUDE_PATHS.split(",") if part.strip())

    @computed_field
    @property
    def sse_ping_interval_secs(self) -> int:
        """Integer ping interval for ``EventSourceResponse``.

        sse-starlette accepts only ``int`` seconds; the underlying setting is
        ``float`` to support sub-second heartbeats in the legacy JSON-wait
        endpoints and in tests. Clamp to ``>= 1`` so 0/negative floats can't
        produce a zero ping interval.
        """
        return max(1, int(self.KEEPALIVE_INTERVAL_SECS))


class DatabaseSettings(EnvBase):
    """Database connection settings.

    Supports two configuration modes:
    1. DATABASE_URL (standard for containerized deployments) — parsed into individual fields
    2. Individual POSTGRES_* vars — used when DATABASE_URL is not set
    """

    DATABASE_URL: str | None = None

    POSTGRES_USER: str = "postgres"
    POSTGRES_PASSWORD: str = "postgres"
    POSTGRES_HOST: str = "localhost"
    POSTGRES_PORT: str = "5432"
    POSTGRES_DB: str = "aegra"
    DB_ECHO_LOG: bool = False

    @staticmethod
    def _normalize_scheme(url: str, target_scheme: str) -> str:
        """Replace the URL scheme/driver prefix with the target scheme."""
        return re.sub(r"^postgres(?:ql)?(\+\w+)?://", f"{target_scheme}://", url)

    @staticmethod
    def _translate_libpq_params_for_asyncpg(url: str) -> str:
        """Strip libpq-only query params from an asyncpg URL.

        SQLAlchemy's asyncpg dialect forwards every URL query param as a
        kwarg to ``asyncpg.connect()``. asyncpg rejects libpq spellings
        (``sslmode``, ``channel_binding``, ``sslcert``, …) as unknown
        kwargs, so a URL copied from any libpq-aware tool crashes at
        startup. We translate ``sslmode`` to asyncpg's ``ssl`` query param
        and drop the rest with a warning.

        psycopg (sync) accepts libpq syntax natively — ``database_url_sync``
        is not affected.
        """
        # String-splice on "?" rather than urlsplit/urlunsplit: stdlib drops
        # the "//" authority marker when netloc is empty (e.g. multi-host
        # URLs with no userinfo), corrupting ``postgresql+asyncpg:///db``
        # into ``postgresql+asyncpg:/db``.
        head, sep, query = url.partition("?")
        if not sep:
            return url

        rewritten: list[tuple[str, str]] = []
        dropped: list[str] = []

        for key, value in parse_qsl(query, keep_blank_values=True):
            if key == "sslmode":
                mapped = _SSLMODE_TO_ASYNCPG.get(value.lower())
                if mapped is None:
                    _logger.warning("Unknown sslmode=%r in DATABASE_URL; ignoring", value)
                    continue
                if value.lower() in ("verify-ca", "verify-full"):
                    _logger.warning(
                        "DATABASE_URL sslmode=%s requires an SSLContext for cert verification; "
                        "asyncpg will negotiate TLS but skip the verify-* check. "
                        "Use PGSSLMODE + PGSSLROOTCERT env vars for full verification.",
                        value,
                    )
                rewritten.append(("ssl", mapped))
            elif key in _LIBPQ_ONLY_PARAMS:
                dropped.append(key)
            else:
                rewritten.append((key, value))

        if dropped:
            _logger.warning(
                "DATABASE_URL contains libpq-only params %s that asyncpg cannot accept; "
                "set them via PG* env vars instead.",
                sorted(dropped),
            )

        if not rewritten:
            return head
        # safe=",[]:" preserves the comma-separated host/port lists and
        # IPv6 literals (``[::1]``) produced by _to_sqlalchemy_multihost —
        # asyncpg's URL parser expects these raw, not percent-encoded.
        return f"{head}?{urlencode(rewritten, safe=',[]:')}"

    @staticmethod
    def _to_sqlalchemy_multihost(url: str) -> str:
        """Convert a libpq multi-host URL to SQLAlchemy query-param format.

        PostgreSQL libpq and psycopg accept comma-separated hosts in the
        URL authority (``host1:5432,host2:5433``).  SQLAlchemy's asyncpg
        dialect requires hosts and ports as query parameters instead.

        Single-host URLs are returned unchanged.
        """
        m = MULTIHOST_URL_RE.match(url)
        if not m:
            return url

        hostlist = m.group("hostlist")
        if "," not in hostlist:
            return url

        scheme = m.group("scheme")
        userinfo = m.group("userinfo") or ""
        path = m.group("path") or ""
        query = m.group("query") or ""

        hosts: list[str] = []
        ports: list[str] = []
        for spec in hostlist.split(","):
            if spec.startswith("["):
                # IPv6 literal: [::1]:5432 or [::1]
                if "]" not in spec:
                    msg = f"Malformed IPv6 in DATABASE_URL: `{spec}` — missing closing bracket"
                    raise ValueError(msg)
                bracket_end = spec.index("]")
                host = spec[: bracket_end + 1]
                rest = spec[bracket_end + 1 :]
                port = rest[1:] if rest.startswith(":") else ""
            else:
                host, _, port = spec.rpartition(":")
            if host and port:
                if not port.isdigit():
                    msg = f"Non-integer port in DATABASE_URL: `{spec}` — port must be a number, got `{port}`"
                    raise ValueError(msg)
                hosts.append(host)
                ports.append(port)
            else:
                hosts.append(host if host else spec)
                ports.append("5432")

        auth = f"{userinfo}@" if userinfo else ""
        ha_params = f"host={','.join(hosts)}&port={','.join(ports)}"
        all_params = f"{ha_params}&{query}" if query else ha_params

        return f"{scheme}{auth}/{path}?{all_params}"

    @computed_field
    @property
    def database_url(self) -> str:
        """Async URL for SQLAlchemy (asyncpg).

        When ``DATABASE_URL`` contains multiple comma-separated hosts
        (e.g. ``postgresql://h1:5432,h2:5432/db``), the URL is rewritten
        into SQLAlchemy's query-param multi-host format so that asyncpg
        receives hosts as a list and can fail over natively.
        """
        if self.DATABASE_URL:
            url = self._normalize_scheme(self.DATABASE_URL, "postgresql+asyncpg")
            url = self._to_sqlalchemy_multihost(url)
            return self._translate_libpq_params_for_asyncpg(url)
        return (
            f"postgresql+asyncpg://{quote_plus(self.POSTGRES_USER)}:{quote_plus(self.POSTGRES_PASSWORD)}@"
            f"{self.POSTGRES_HOST}:{self.POSTGRES_PORT}/{self.POSTGRES_DB}"
        )

    @computed_field
    @property
    def database_url_sync(self) -> str:
        """Sync URL for LangGraph/Psycopg (postgresql://)."""
        if self.DATABASE_URL:
            return self._normalize_scheme(self.DATABASE_URL, "postgresql")
        return (
            f"postgresql://{quote_plus(self.POSTGRES_USER)}:{quote_plus(self.POSTGRES_PASSWORD)}@"
            f"{self.POSTGRES_HOST}:{self.POSTGRES_PORT}/{self.POSTGRES_DB}"
        )


class PoolSettings(EnvBase):
    """Connection pool settings for SQLAlchemy and LangGraph."""

    SQLALCHEMY_POOL_SIZE: int = 10
    SQLALCHEMY_MAX_OVERFLOW: int = 20

    LANGGRAPH_MIN_POOL_SIZE: int = 5
    LANGGRAPH_MAX_POOL_SIZE: int = 20

    # Caps any single SQLAlchemy/asyncpg query. Set on the SQLAlchemy engine
    # only — the LangGraph psycopg pool is intentionally left uncapped because
    # checkpoint writes for large state have a legitimate long tail. Zero
    # disables both the asyncpg command_timeout and Postgres statement_timeout.
    STATEMENT_TIMEOUT_S: int = 30


class ObservabilitySettings(EnvBase):
    """
    Unified settings for OpenTelemetry and Vendor targets.
    Supports Fan-out configuration via OTEL_TARGETS.
    """

    # General OTEL Config
    OTEL_SERVICE_NAME: str = "aegra-backend"
    OTEL_TARGETS: str = ""  # Comma-separated: "LANGFUSE,PHOENIX"
    OTEL_CONSOLE_EXPORT: bool = False  # For local debugging
    OTEL_TRACE_ID_FROM_RUN_ID: bool = True

    # --- Generic OTLP Target (Default/Custom) ---
    OTEL_EXPORTER_OTLP_ENDPOINT: str | None = None
    OTEL_EXPORTER_OTLP_HEADERS: str | None = None

    # --- Prometheus Metrics ---
    ENABLE_PROMETHEUS_METRICS: bool = False

    # --- BatchSpanProcessor tuning (temporary 413 mitigation knobs) ---
    # Keep defaults moderate (not too small) to reduce payload size per request.
    OTEL_BSP_MAX_EXPORT_BATCH_SIZE: int = 128
    OTEL_BSP_MAX_QUEUE_SIZE: int = 2048
    OTEL_BSP_SCHEDULE_DELAY_MS: int = 5000
    OTEL_BSP_EXPORT_TIMEOUT_MS: int = 30000

    # --- Langfuse Specifics ---
    LANGFUSE_BASE_URL: str = "http://localhost:3000"
    LANGFUSE_PUBLIC_KEY: str | None = None
    LANGFUSE_SECRET_KEY: str | None = None

    # --- Phoenix Specifics ---
    PHOENIX_COLLECTOR_ENDPOINT: str = "http://127.0.0.1:6006/v1/traces"
    PHOENIX_API_KEY: str | None = None


class RedisSettings(EnvBase):
    """Redis settings for the event broker.

    When REDIS_BROKER_ENABLED is True, SSE streaming uses Redis pub/sub
    instead of in-memory queues, enabling multi-instance deployments.
    """

    REDIS_BROKER_ENABLED: bool = False
    REDIS_URL: str = "redis://localhost:6379/0"
    REDIS_CHANNEL_PREFIX: str = "aegra:run:"
    REDIS_MAX_CONNECTIONS: int = 250
    # PING pooled connections idle longer than this (seconds) before reuse, so
    # server-side idle disconnects don't surface as ConnectionError. 0 disables.
    REDIS_HEALTH_CHECK_INTERVAL: int = Field(default=30, ge=0)
    # Non-negative retries after the initial attempt (up to 4 calls total) on
    # connection and timeout errors, with exponential backoff 50ms..1s.
    REDIS_RETRY_ATTEMPTS: int = Field(default=3, ge=0)


class WorkerSettings(EnvBase):
    """Worker configuration for background graph execution.

    When REDIS_BROKER_ENABLED is True, runs are dispatched to worker
    coroutines via a Redis List job queue instead of local asyncio tasks.
    Each worker loop dequeues run_ids from Redis and spawns up to
    N_JOBS_PER_WORKER concurrent asyncio tasks for graph execution.
    """

    WORKER_COUNT: int = 3
    N_JOBS_PER_WORKER: int = 10
    WORKER_QUEUE_KEY: str = "aegra:jobs"
    # The read timeout must outlast the block: a client that gives up first drops the reply
    # of a job Redis already popped, stranding the run until the reaper.
    BLPOP_TIMEOUT_SECONDS: int = Field(default=5, gt=0)  # 0 makes Redis block forever
    BLOCKING_SOCKET_TIMEOUT_SECONDS: float = 15.0
    WORKER_DRAIN_TIMEOUT: float = 30.0
    BG_JOB_TIMEOUT_SECS: int = 3600
    BG_JOB_MAX_RETRIES: int = 3

    # Lease-based crash recovery.
    # The lease must be long enough that a healthy worker NEVER loses it.
    # Safety margin = LEASE / HEARTBEAT = 30/10 = 3 missed heartbeats
    # before expiry (industry standard — matches Kubernetes liveness probes).
    # Worst-case recovery: ~30s lease expiry + ~20s reaper interval = ~50s.
    LEASE_DURATION_SECONDS: int = 30
    HEARTBEAT_INTERVAL_SECONDS: int = 10
    REAPER_INTERVAL_SECONDS: int = 15
    STUCK_PENDING_THRESHOLD_SECONDS: int = 120
    POSTGRES_POLL_INTERVAL_SECONDS: int = 5

    @model_validator(mode="after")
    def _validate_lease_timing(self) -> "WorkerSettings":
        """Ensure the worker lease safely outlives missed heartbeat intervals."""
        if self.BLOCKING_SOCKET_TIMEOUT_SECONDS < self.BLPOP_TIMEOUT_SECONDS + 5:
            raise ValueError(
                f"BLOCKING_SOCKET_TIMEOUT_SECONDS ({self.BLOCKING_SOCKET_TIMEOUT_SECONDS}) must exceed "
                f"BLPOP_TIMEOUT_SECONDS ({self.BLPOP_TIMEOUT_SECONDS}) by at least 5s, or a job popped "
                f"at the end of the block can be lost with the timed-out connection."
            )
        if self.LEASE_DURATION_SECONDS <= 2 * self.HEARTBEAT_INTERVAL_SECONDS:
            raise ValueError(
                f"LEASE_DURATION_SECONDS ({self.LEASE_DURATION_SECONDS}) must be "
                f"greater than 2 * HEARTBEAT_INTERVAL_SECONDS ({self.HEARTBEAT_INTERVAL_SECONDS}). "
                f"A worker must survive at least 2 missed heartbeats before its lease expires."
            )
        return self


class CronSettings(EnvBase):
    """Cron scheduler configuration.

    Controls the background scheduler that fires cron jobs.
    """

    CRON_ENABLED: bool = True
    CRON_POLL_INTERVAL_SECONDS: int = 60
    # Maximum lease duration for an in-flight cron firing. Once a cron is
    # claimed by ``get_due_crons`` its ``claimed_until`` is set to
    # ``now + CRON_CLAIM_DURATION_SECONDS`` so concurrent pollers and
    # subsequent ticks don't double-fire it. Should comfortably exceed the
    # worst-case ``_fire_cron`` duration. Defaults to 5 minutes.
    CRON_CLAIM_DURATION_SECONDS: int = 300
    # Cap on how many crons a single user may own. Set to 0 to disable.
    CRON_MAX_PER_USER: int = 100
    # Allow 6-field (seconds-first) cron schedules. Sub-minute schedules
    # multiply scheduler load and DB writes; off by default.
    CRON_ALLOW_SECONDS_SCHEDULE: bool = False
    # Cap on how many crons a single tick will fire (prevents one slow
    # poll from queuing up unbounded work).
    CRON_TICK_BATCH_SIZE: int = 100
    # Soft cap on JSONB payload size (input + config + context + checkpoint
    # + metadata combined) accepted on create/update.
    CRON_MAX_PAYLOAD_BYTES: int = 64 * 1024

    @model_validator(mode="after")
    def _validate_poll_interval(self) -> "CronSettings":
        """Reject non-positive cron poll intervals during settings validation."""
        if self.CRON_POLL_INTERVAL_SECONDS <= 0:
            raise ValueError(
                f"CRON_POLL_INTERVAL_SECONDS must be greater than 0, got {self.CRON_POLL_INTERVAL_SECONDS}"
            )
        if self.CRON_CLAIM_DURATION_SECONDS <= 0:
            raise ValueError(
                f"CRON_CLAIM_DURATION_SECONDS must be greater than 0, got {self.CRON_CLAIM_DURATION_SECONDS}"
            )
        if self.CRON_MAX_PER_USER < 0:
            raise ValueError(f"CRON_MAX_PER_USER must be >= 0, got {self.CRON_MAX_PER_USER}")
        if self.CRON_TICK_BATCH_SIZE <= 0:
            raise ValueError(f"CRON_TICK_BATCH_SIZE must be greater than 0, got {self.CRON_TICK_BATCH_SIZE}")
        if self.CRON_MAX_PAYLOAD_BYTES <= 0:
            raise ValueError(f"CRON_MAX_PAYLOAD_BYTES must be greater than 0, got {self.CRON_MAX_PAYLOAD_BYTES}")
        return self


@lru_cache(maxsize=8)
def _parse_limit_overrides(raw: str) -> dict[str, int]:
    """Parse the per-org override JSON. Keyed on the raw string, so a changed
    value (including in tests) parses afresh."""
    if not raw.strip():
        return {}
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise TypeError("ORG_RUN_LIMIT_OVERRIDES must be a JSON object")
    return {str(org): int(limit) for org, limit in parsed.items()}


@lru_cache(maxsize=8)
def _parse_exempt_triggers(raw: str) -> frozenset[str]:
    """Split the comma-separated exempt trigger list, dropping blanks."""
    return frozenset(value.strip() for value in raw.split(",") if value.strip())


class RunLimitSettings(EnvBase):
    """Per-organization concurrent run limits.

    Caps how many runs one tenant may execute at once, across every graph.
    Over-limit runs are not rejected — they stay ``pending`` and a promoter
    dispatches them as the tenant's slots free up.

    Defaults to ``off`` so the feature is inert until an operator opts in.
    """

    # off = no limiting; shadow = measure only (emits metrics, never gates);
    # enforce = gate dispatch on available capacity.
    ORG_RUN_LIMIT_MODE: LowerStr = "off"
    ORG_MAX_CONCURRENT_RUNS: int = 20
    # JSON object of per-org overrides, e.g. '{"7-z360": 40}'. Orgs absent
    # from the map use ORG_MAX_CONCURRENT_RUNS.
    ORG_RUN_LIMIT_OVERRIDES: str = ""
    # A run held by the limit longer than this is logged and counted
    # (OrgRunQueueOverdue) for an alarm. It is never failed: it still starts
    # when a slot frees.
    ORG_RUN_QUEUE_WAIT_ALERT_SECONDS: int = 9000
    # Where to find the tenant key inside the run's config.configurable.
    # Kept configurable so the module isn't tied to one deployment's schema.
    ORG_ID_CONFIG_KEY: str = "org_id"
    # Comma-separated run-metadata trigger values that skip the limit and take no org slot,
    # for runs a person is waiting on, e.g. "user_message,user_resume".
    ORG_RUN_LIMIT_EXEMPT_TRIGGERS: str = ""
    # Run-metadata key holding the trigger that ORG_RUN_LIMIT_EXEMPT_TRIGGERS matches.
    ORG_RUN_TRIGGER_METADATA_KEY: str = "trigger"
    ORG_RUN_PROMOTER_INTERVAL_SECONDS: float = 2.0
    ORG_RUN_PROMOTER_BATCH_SIZE: int = 100

    @computed_field
    @property
    def enabled(self) -> bool:
        """True when the policy should evaluate (shadow or enforce)."""
        return self.ORG_RUN_LIMIT_MODE in ("shadow", "enforce")

    @computed_field
    @property
    def enforcing(self) -> bool:
        """True only when the policy may actually withhold a run."""
        return self.ORG_RUN_LIMIT_MODE == "enforce"

    @computed_field
    @property
    def limit_overrides(self) -> dict[str, int]:
        """Parse ORG_RUN_LIMIT_OVERRIDES into a mapping.

        Cached on the raw string: the promoter reads this once per candidate
        run, so an uncached parse would run hundreds of times per tick.
        """
        return _parse_limit_overrides(self.ORG_RUN_LIMIT_OVERRIDES)

    @computed_field
    @property
    def exempt_triggers(self) -> frozenset[str]:
        """Parse ORG_RUN_LIMIT_EXEMPT_TRIGGERS into a set."""
        return _parse_exempt_triggers(self.ORG_RUN_LIMIT_EXEMPT_TRIGGERS)

    @model_validator(mode="after")
    def _validate(self) -> "RunLimitSettings":
        """Reject invalid modes and non-positive tuning values at startup."""
        valid_modes = ("off", "shadow", "enforce")
        if self.ORG_RUN_LIMIT_MODE not in valid_modes:
            raise ValueError(f"ORG_RUN_LIMIT_MODE must be one of {valid_modes}, got {self.ORG_RUN_LIMIT_MODE!r}")
        if self.ORG_MAX_CONCURRENT_RUNS <= 0:
            raise ValueError(f"ORG_MAX_CONCURRENT_RUNS must be greater than 0, got {self.ORG_MAX_CONCURRENT_RUNS}")
        if self.ORG_RUN_QUEUE_WAIT_ALERT_SECONDS <= 0:
            raise ValueError(
                f"ORG_RUN_QUEUE_WAIT_ALERT_SECONDS must be greater than 0, got {self.ORG_RUN_QUEUE_WAIT_ALERT_SECONDS}"
            )
        if self.ORG_RUN_PROMOTER_INTERVAL_SECONDS <= 0:
            raise ValueError(
                f"ORG_RUN_PROMOTER_INTERVAL_SECONDS must be greater than 0, "
                f"got {self.ORG_RUN_PROMOTER_INTERVAL_SECONDS}"
            )
        if self.ORG_RUN_PROMOTER_BATCH_SIZE <= 0:
            raise ValueError(
                f"ORG_RUN_PROMOTER_BATCH_SIZE must be greater than 0, got {self.ORG_RUN_PROMOTER_BATCH_SIZE}"
            )
        # Surface a malformed overrides JSON at boot rather than on the first
        # limited run: the computed field would otherwise raise mid-request.
        _ = self.limit_overrides
        return self


class RunCoalesceSettings(EnvBase):
    """Folding queued background runs on one thread into a single run.

    A background run created while the same thread already has a run waiting
    (pending, not yet started) appends its input messages to that waiting run
    instead of queueing another one. Only runs whose metadata trigger is listed
    here take part, on either side of the merge, so runs a person is waiting on
    are left alone. Empty (the default) turns coalescing off.
    """

    # Comma-separated run-metadata trigger values that may be coalesced,
    # e.g. "inbox_call,agent_dispatch". Read from the key named by
    # ORG_RUN_TRIGGER_METADATA_KEY, the same key the org run limit uses.
    RUN_COALESCE_TRIGGERS: str = ""
    # Most runs folded into one waiting run; the next one queues as a new run.
    RUN_COALESCE_MAX_RUNS: int = 50

    @computed_field
    @property
    def triggers(self) -> frozenset[str]:
        """Parse RUN_COALESCE_TRIGGERS into a set."""
        return _parse_exempt_triggers(self.RUN_COALESCE_TRIGGERS)

    @model_validator(mode="after")
    def _validate(self) -> "RunCoalesceSettings":
        """Reject a cap that would never let a run absorb another."""
        if self.RUN_COALESCE_MAX_RUNS < 2:
            raise ValueError(f"RUN_COALESCE_MAX_RUNS must be at least 2, got {self.RUN_COALESCE_MAX_RUNS}")
        return self


class ThreadTTLSettings(EnvBase):
    """Thread TTL sweeper configuration.

    AEGRA_THREAD_TTL is either a bare number (default_ttl in minutes) or a
    JSON object with any of: strategy, default_ttl, sweep_interval_minutes,
    sweep_limit. When set it replaces the aegra.json checkpointer.ttl block
    entirely. LANGGRAPH_THREAD_TTL is accepted as a fallback alias so env
    files migrated from LangGraph Platform work unchanged; AEGRA_THREAD_TTL
    wins when both are set. Parsed and validated in services.thread_ttl.
    """

    AEGRA_THREAD_TTL: str | None = None
    LANGGRAPH_THREAD_TTL: str | None = None

    # Deployments that keep conversations indefinitely set this false: the
    # server then refuses `strategy: delete` from any source — server config or
    # a per-thread override — instead of trusting every future config edit.
    # The bare-number shorthand (AEGRA_THREAD_TTL=43200) resolves to `delete`,
    # so the trap is one typo wide. Defaults true, matching stock behaviour.
    AEGRA_THREAD_TTL_ALLOW_DELETE: bool = True

    # keep_latest compacts every thread of a registered graph to its latest
    # checkpoint, storing full values for its DeltaChannels first, instead of
    # skipping DeltaChannel threads. Off: the checkpointer's aprune, as before.
    AEGRA_COMPACT_DELTA_THREADS: bool = False


class WebhookSettings(EnvBase):
    """Run completion webhook payload.

    Graphs listed in AEGRA_WEBHOOK_COMPACT_GRAPHS (comma-separated graph ids)
    send a compact ``values``: the few state keys and per-message usage fields
    the Z360 app reads, without message content, tool calls or files. Other
    graphs send the full final state. Set it empty to send the full state for
    every graph again without a code change.
    """

    AEGRA_WEBHOOK_COMPACT_GRAPHS: str = "deep_agent"
    # At shutdown, after the workers drain: how long undelivered run webhooks get for
    # one last try before they are cancelled. Keep it inside the task's stop timeout.
    AEGRA_WEBHOOK_DRAIN_SECONDS: float = 15.0
    # Keep each run webhook in the run_webhook_outbox table until it is delivered, and
    # retry it from there for up to AEGRA_WEBHOOK_OUTBOX_MAX_AGE_HOURS, across restarts.
    # False retries in memory for about 14 minutes instead.
    AEGRA_WEBHOOK_OUTBOX_ENABLED: bool = True
    AEGRA_WEBHOOK_OUTBOX_POLL_SECONDS: float = 5.0
    AEGRA_WEBHOOK_OUTBOX_MAX_AGE_HOURS: float = 24.0
    # Retries posted at once by each process; the app's webhook queue also takes inbound SMS.
    AEGRA_WEBHOOK_OUTBOX_CONCURRENCY: int = 5

    @computed_field
    @property
    def compact_graphs(self) -> frozenset[str]:
        """Graph ids whose completion webhook carries the compact payload."""
        return frozenset(graph.strip() for graph in self.AEGRA_WEBHOOK_COMPACT_GRAPHS.split(",") if graph.strip())


class CheckpointerSettings(EnvBase):
    """Server-wide checkpoint durability default.

    AEGRA_CHECKPOINT_DURABILITY is one of sync, async or exit. When set it wins
    over the aegra.json checkpointer.durability key; a per-run durability field
    wins over both. Validated in services.run_preparation at startup.
    """

    AEGRA_CHECKPOINT_DURABILITY: str | None = None


class EventStreamingSettings(EnvBase):
    """Agent Protocol v2 event streaming (/threads/{id}/stream/events + /commands).

    On by default — it's a new endpoint set the LangGraph SDK targets and
    has no v1 to break. The flag is a kill switch: set false to disable v2
    serving (requests return 503 with an enable hint) and roll back without
    a redeploy. Also requires a langgraph/langchain-core new enough to emit
    native v3 events (enforced by event_streaming.capabilities; otherwise 503).
    """

    FF_V2_EVENT_STREAMING: bool = True


class Settings:
    """Container object that instantiates all application settings groups."""

    def __init__(self) -> None:
        """Build the settings tree from environment-backed settings models."""
        self.app = AppSettings()
        self.db = DatabaseSettings()
        self.pool = PoolSettings()
        self.observability = ObservabilitySettings()
        self.redis = RedisSettings()
        self.worker = WorkerSettings()
        self.cron = CronSettings()
        self.run_limits = RunLimitSettings()
        self.run_coalesce = RunCoalesceSettings()
        self.thread_ttl = ThreadTTLSettings()
        self.checkpointer = CheckpointerSettings()
        self.event_streaming = EventStreamingSettings()
        self.webhook = WebhookSettings()


settings = Settings()
