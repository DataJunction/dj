import asyncio
import hashlib
import json
import logging
import time
from collections import OrderedDict
from copy import deepcopy
from dataclasses import asdict, dataclass, replace
from typing import Any, Union, cast

from fastapi import BackgroundTasks, Request
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.concurrency import run_in_threadpool

from datajunction_server.construction.build_v3.filter_requirements import (
    REQUIREMENT_WARNING_CODES,
    apply_node_filter_requirements,
)
from datajunction_server.database.queryrequest import (
    QueryBuildType,
    QueryRequestKey,
    VersionedQueryKey,
)
from datajunction_server.errors import (
    DJAuthenticationException,
    DJAuthorizationException,
    DJException,
    DJWarning,
)
from datajunction_server.instrumentation.provider import get_metrics_provider, timed
from datajunction_server.internal.access.authorization import (
    AccessChecker,
    AuthContext,
    get_access_checker,
)
from datajunction_server.internal.caching.cache_manager import (
    CacheManager,
    RefreshAheadCacheManager,
)
from datajunction_server.internal.caching.interface import Cache
from datajunction_server.internal.engines import get_engine
from datajunction_server.internal.sql import (
    build_node_sql,
    build_sql_for_multiple_metrics,
    get_measures_query,
)
from datajunction_server.models.metric import TranslatedSQL
from datajunction_server.models.sql import GeneratedSQL
from datajunction_server.utils import get_current_user, get_settings, session_context

logger = logging.getLogger(__name__)

_VERSION_BY_TYPE: dict[QueryBuildType, str] = {
    QueryBuildType.METRICS: "v2",
    QueryBuildType.MEASURES: "v2",
    QueryBuildType.NODE: "v2",
}
settings = get_settings()

# Per-process state for rate-limited refresh-ahead.
# _pending_refresh_keys: deduplicates — if a refresh is already queued for a key,
#   don't schedule another one (prevents N redundant rebuilds for the same query).
# _refresh_semaphore: caps total concurrent refreshes across all keys to prevent
#   DB connection spikes when many different cache entries need refreshing.
_pending_refresh_keys: set[str] = set()
# Builds under way in this process, by cache key. Requests that miss on a key
# already being built wait for that build instead of starting their own.
_inflight_builds: dict[str, "asyncio.Task[Any]"] = {}
_LOCK_POLL_SECONDS = 0.5
_LOCK_RETRY_SECONDS = 2.0
_refresh_semaphore: asyncio.Semaphore | None = None


def _get_refresh_semaphore() -> asyncio.Semaphore:
    global _refresh_semaphore
    if _refresh_semaphore is None:
        _refresh_semaphore = asyncio.Semaphore(
            settings.query_cache_max_concurrent_refreshes,
        )
    return _refresh_semaphore


@dataclass
class QueryRequestParams:
    """
    Parameters for a query request. These are the inputs when requesting SQL building.
    """

    nodes: list[str]
    dimensions: list[str]
    filters: list[str]
    engine_name: str | None = None
    engine_version: str | None = None
    limit: int | None = None
    orderby: list[str] | None = None
    other_args: dict[str, Any] | None = None
    include_all_columns: bool = False
    use_materialized: bool = False
    preaggregate: bool = False
    query_params: str | None = None
    ignore_errors: bool = True

    def __repr__(self):
        return (
            f"QueryRequestParams(nodes={self.nodes}, dimensions={self.dimensions},"
            f" filters={self.filters}, engine_name={self.engine_name}, engine_version={self.engine_version},"
            f" limit={self.limit}, orderby={self.orderby}, other_args={self.other_args},"
            f" include_all_columns={self.include_all_columns}, use_materialized={self.use_materialized},"
            f" preaggregate={self.preaggregate}, query_params={self.query_params})"
        )


async def build_access_checker_from_request(
    request: Request,
    session: AsyncSession,
) -> AccessChecker:
    """Helper to build checker from request + session."""
    current_user = await get_current_user(request)
    auth_context = await AuthContext.from_user(session, current_user)
    return get_access_checker(auth_context)


class QueryCacheManager(
    RefreshAheadCacheManager[
        QueryRequestParams,
        Union[list[GeneratedSQL], TranslatedSQL],
    ],
):
    """
    A generic manager for handling caching operations.
    """

    # Older cached responses lack cluster metadata and cannot safely route Druid SQL.
    _cache_key_prefix = "sql:v2"
    default_timeout = settings.query_cache_timeout

    def __init__(self, cache: Cache, query_type: QueryBuildType):
        super().__init__(cache)
        self.query_type = query_type

    @property
    def _metric_tags(self) -> dict[str, str]:
        return {
            "query_type": str(self.query_type),
            "query_version": _VERSION_BY_TYPE[self.query_type],
        }

    @property
    def cache_key_prefix(self) -> str:
        return f"{self._cache_key_prefix}:{self.query_type}"

    async def get_or_load(
        self,
        background_tasks: BackgroundTasks,
        request: Request,
        params: QueryRequestParams,
        session: AsyncSession | None = None,
    ) -> list[GeneratedSQL] | TranslatedSQL:
        """
        Override parent to pass session through to build_cache_key and fallback.
        """
        cache_control = request.headers.get("Cache-Control", "").lower()
        no_store = "no-store" in cache_control
        no_cache = "no-cache" in cache_control

        requirement_warnings: list[DJWarning] = []
        if self.query_type == QueryBuildType.NODE:
            params, requirement_warnings = await self._apply_filter_requirements(
                request,
                params,
                session,
            )

        key: str = await self.build_cache_key(request, params, session)
        if not no_cache:
            try:
                if cached := self.cache.get(key):
                    if not no_store and key not in _pending_refresh_keys:
                        # Reserved before any await, so one process queues one.
                        _pending_refresh_keys.add(key)
                        queued = False
                        try:
                            if await self._refresh_due(key, params):
                                if session is not None:
                                    # Tasks run before the request's session
                                    # closes; end its transaction first.
                                    await session.commit()
                                get_metrics_provider().gauge(
                                    "dj.cache.refresh.pending",
                                    len(_pending_refresh_keys),
                                )
                                background_tasks.add_task(
                                    self._refresh_cache_rate_limited,
                                    key,
                                    request,
                                    params,
                                )
                                queued = True
                        finally:
                            if not queued:
                                _pending_refresh_keys.discard(key)
                    get_metrics_provider().counter(
                        "dj.cache.hit",
                        tags=self._metric_tags,
                    )
                    return self._add_warnings(cached, requirement_warnings)
                get_metrics_provider().counter(
                    "dj.cache.miss",
                    tags=self._metric_tags,
                )
                self.logger.info(
                    "Cache miss (key=%s) for request with parameters=%s, computing fresh value.",
                    key,
                    params,
                )
            except Exception as e:
                self.logger.error(
                    "Cache backend error when getting key=%s: %s. Falling back to computing fresh value.",
                    key,
                    str(e),
                    exc_info=True,
                )
        else:
            self.logger.info(
                "no-cache header present for request with parameters=%s, computing fresh value.",
                params,
            )

        if not no_cache and not no_store:
            if session is not None:
                # Building the key left a connection checked out, and waiting on a
                # build that needs another must not hold it. Committing returns it
                # without expiring the objects the build still reads.
                await session.commit()
            built = await self._coalesced_build(key, request, params)
            return self._add_warnings(built, requirement_warnings)

        result = await self.fallback(request, params, session)

        if not no_store:
            background_tasks.add_task(
                self._set_cache_with_error_handling,
                key,
                result,
                self.default_timeout,
            )

        return self._add_warnings(result, requirement_warnings)

    async def _apply_filter_requirements(
        self,
        request: Request,
        params: QueryRequestParams,
        session: AsyncSession | None,
    ) -> tuple[QueryRequestParams, list[DJWarning]]:
        """
        Add the node's default filters to the params.

        Runs before the cache lookup, so the key holds the defaults and a
        missing required filter fails even on a cache hit.
        """

        async def _apply(session: AsyncSession):
            return await apply_node_filter_requirements(
                session,
                params.nodes[0],
                params.filters,
            )

        if session:
            filters, warnings = await _apply(session)
        else:
            async with session_context(
                request,
                session_label="filter requirements",
            ) as new_session:
                filters, warnings = await _apply(new_session)
        return replace(params, filters=filters), warnings

    def _add_warnings(
        self,
        result: list[GeneratedSQL] | TranslatedSQL,
        warnings: list[DJWarning],
    ) -> list[GeneratedSQL] | TranslatedSQL:
        """
        Put fresh requirement warnings first, dropping stored ones.
        """
        if self.query_type != QueryBuildType.NODE:
            return result
        node_sql = cast(TranslatedSQL, result)
        others = [
            warning
            for warning in node_sql.warnings
            if warning.code not in REQUIREMENT_WARNING_CODES
        ]
        return node_sql.model_copy(update={"warnings": [*warnings, *others]})

    async def _coalesced_build(
        self,
        key: str,
        request: Request,
        params: QueryRequestParams,
    ) -> list[GeneratedSQL] | TranslatedSQL:
        """
        Build the value for ``key``, sharing the build with every request on this
        process that misses on the same key meanwhile. The build is its own task so
        that the request that started it going away does not fail the others, and it
        uses a session of its own because the request's closes with it.
        """
        task = _inflight_builds.get(key)
        started_here = task is None
        if task is None:
            task = asyncio.create_task(self._build_under_lock(key, request, params))
            _inflight_builds[key] = task
            task.add_done_callback(lambda done: self._build_finished(key, done))
        else:
            get_metrics_provider().counter(
                "dj.cache.coalesced",
                tags=self._metric_tags,
            )
        try:
            return await asyncio.shield(task)
        except DJAuthorizationException:
            # Whether a build is allowed depends on who asked, so being refused on
            # behalf of another caller says nothing about this one.
            if started_here:
                raise
            return await self._coalesced_build(key, request, params)

    @staticmethod
    def _build_finished(key: str, task: "asyncio.Task[Any]") -> None:
        # A key only gets a new build once the old one is gone from here.
        _inflight_builds.pop(key, None)
        # Marks a failure as retrieved, for when every waiter has gone away.
        task.cancelled() or task.exception()

    async def _build_under_lock(
        self,
        key: str,
        request: Request,
        params: QueryRequestParams,
    ) -> list[GeneratedSQL] | TranslatedSQL:
        """
        Build the value, unless another process is already building it. Then wait
        for what it leaves in the cache, which is the value or the error it failed
        with, and take over the lock if it is released with neither. Build without
        the lock only if the holder is still going when the wait runs out.
        """
        metrics = get_metrics_provider()

        def count(result: str) -> None:
            metrics.counter(
                "dj.cache.lock",
                tags={**self._metric_tags, "result": result},
            )

        deadline = time.monotonic() + settings.query_cache_lock_wait
        acquired = await self._try_lock(key)
        last_attempt = time.monotonic()
        while acquired is False:
            if time.monotonic() >= deadline:
                count("wait_timeout")
                break
            await asyncio.sleep(_LOCK_POLL_SECONDS)
            if (cached := await self._get_cached(key)) is not None:
                count("waited_hit")
                return cached
            if (error := await self._recorded_error(key, params)) is not None:
                count("waited_error")
                raise error
            if time.monotonic() - last_attempt >= _LOCK_RETRY_SECONDS:
                acquired = await self._try_lock(key)
                last_attempt = time.monotonic()
        if acquired is not False:
            count("acquired" if acquired else "error")
        try:
            if acquired:
                # The last holder may have finished between our miss and the lock.
                if (cached := await self._get_cached(key)) is not None:
                    return cached
                if (error := await self._recorded_error(key, params)) is not None:
                    raise error
            try:
                result = await self.fallback(request, params)
            except DJException as e:
                # Whether a build is allowed depends on who asked, so only the
                # errors that every caller would get are left for the others.
                if acquired and not isinstance(
                    e,
                    (DJAuthorizationException, DJAuthenticationException),
                ):
                    await self._record_error(key, params, e)
                raise
            await run_in_threadpool(
                self._set_cache_with_error_handling,
                key,
                result,
                self.default_timeout,
            )
            return result
        finally:
            if acquired:
                try:
                    await run_in_threadpool(self.cache.unlock, key)
                except Exception as e:
                    self.logger.error("Could not unlock key=%s: %s", key, str(e))

    async def _try_lock(self, key: str) -> bool | None:
        """Whether the lock was taken, or None if the cache could not say."""
        try:
            return await run_in_threadpool(
                self.cache.try_lock,
                key,
                settings.query_cache_lock_lease,
            )
        except Exception as e:
            self.logger.error("Could not lock key=%s: %s", key, str(e))
            return None

    @staticmethod
    def _error_key(key: str, params: QueryRequestParams) -> str:
        # The key does not capture everything in the request (a dimension that names
        # no node leaves it unchanged), so an error is only for the same request.
        digest = hashlib.sha256(
            json.dumps(asdict(params), sort_keys=True, default=str).encode(),
        ).hexdigest()
        return f"{key}:error:{digest}"

    async def _record_error(
        self,
        key: str,
        params: QueryRequestParams,
        error: DJException,
    ) -> None:
        record = {
            "message": error.message,
            "errors": error.errors,
            "warnings": error.warnings,
            "http_status_code": error.http_status_code,
            "dbapi_exception": error.dbapi_exception,
        }
        await run_in_threadpool(
            self._set_cache_with_error_handling,
            self._error_key(key, params),
            record,
            settings.query_cache_error_ttl,
        )

    async def _recorded_error(
        self,
        key: str,
        params: QueryRequestParams,
    ) -> DJException | None:
        record = await self._get_cached(self._error_key(key, params))
        return None if record is None else DJException(**record)

    async def _get_cached(self, key: str) -> Any | None:
        try:
            return await run_in_threadpool(self.cache.get, key)
        except Exception as e:
            self.logger.error(
                "Cache backend error when getting key=%s: %s",
                key,
                str(e),
            )
            return None

    @timed(
        "dj.sql.build_latency_ms",
        lambda self, *a, **kw: self._metric_tags,
    )
    async def fallback(
        self,
        request: Request,
        params: QueryRequestParams,
        session: AsyncSession | None = None,
    ) -> list[GeneratedSQL] | TranslatedSQL:
        """
        The fallback function to call if the cache is not hit. This should be overridden
        in subclasses.
        """
        params = deepcopy(params)
        _t0 = time.monotonic()

        async def _build_with_session(session: AsyncSession):
            access_checker = await build_access_checker_from_request(request, session)
            params.nodes = list(OrderedDict.fromkeys(params.nodes))
            query_parameters = (
                json.loads(params.query_params) if params.query_params else {}
            )
            match self.query_type:
                case QueryBuildType.MEASURES:
                    return await self._build_measures_query(
                        session,
                        params,
                        query_parameters,
                        access_checker,
                    )
                case QueryBuildType.NODE:
                    return await self._build_node_query(
                        session,
                        params,
                        query_parameters,
                        access_checker,
                    )
                case QueryBuildType.METRICS:  # pragma: no cover
                    return await self._build_metrics_query(
                        session,
                        params,
                        query_parameters,
                        access_checker,
                    )

        try:
            # Use provided session or create a new one
            if session:
                return await _build_with_session(session)
            async with session_context(
                request,
                session_label="SQL building",
            ) as new_session:
                return await _build_with_session(new_session)
        finally:
            elapsed_ms = (time.monotonic() - _t0) * 1000
            url = getattr(request, "url", None)
            endpoint = getattr(url, "path", "") if url is not None else ""
            query_version = _VERSION_BY_TYPE[self.query_type]
            self.logger.info(
                "[SQL] endpoint=%s metrics=%s dimensions=%s filters=%s elapsed_ms=%.1f",
                endpoint,
                params.nodes,
                params.dimensions,
                params.filters,
                elapsed_ms,
                extra={
                    "endpoint": endpoint,
                    "query_type": str(self.query_type),
                    "query_version": query_version,
                    "metrics": params.nodes,
                    "dimensions": params.dimensions,
                    "filters": params.filters,
                    "elapsed_ms": elapsed_ms,
                },
            )

    @timed(
        "dj.cache.key_build_ms",
        lambda self, *a, **kw: self._metric_tags,
    )
    async def build_cache_key(
        self,
        request: Request,
        params: QueryRequestParams,
        session: AsyncSession | None = None,
    ) -> str:
        """
        Returns a cache key for the query request.
        """

        async def _build_key_with_session(session: AsyncSession):
            versioned_request = await VersionedQueryKey.version_query_request(
                session=session,
                nodes=sorted(params.nodes),
                dimensions=sorted(params.dimensions),
                filters=sorted(params.filters),
                orderby=params.orderby or [],
                all_ancestors=self._is_single_metric(params),
            )
            query_request = QueryRequestKey(
                key=versioned_request,
                query_type=self.query_type,
                engine_name=params.engine_name or "",
                engine_version=params.engine_version or "",
                limit=params.limit or None,
                include_all_columns=params.include_all_columns or False,
                preaggregate=params.preaggregate or False,
                use_materialized=params.use_materialized or False,
                query_parameters=json.loads(params.query_params or "{}"),
                other_args=params.other_args or {},
            )
            # Call parent method directly (can't use super() in nested function)
            return await CacheManager.build_cache_key(
                cast(CacheManager[dict, Any], self),
                request,
                asdict(query_request),
            )

        # Use provided session or create a new one
        if session:
            return await _build_key_with_session(session)
        async with session_context(
            request,
            session_label="cache key generation",
        ) as new_session:
            return await _build_key_with_session(new_session)

    def _is_single_metric(self, params: QueryRequestParams) -> bool:
        """Whether the request is one bare metric."""
        return (
            self.query_type == QueryBuildType.METRICS
            and len(params.nodes) == 1
            and not any(params.dimensions)
            and not params.filters
            and not params.orderby
            and not params.limit
        )

    async def _refresh_due(self, key: str, params: QueryRequestParams) -> bool:
        """Whether no refresh started for this key recently."""
        interval = (
            settings.query_cache_single_metric_refresh_interval
            if self._is_single_metric(params)
            else settings.query_cache_refresh_interval
        )
        if interval <= 0:
            return True
        marker = f"refresh:{key}"
        try:
            if await run_in_threadpool(self.cache.get, marker):
                return False
            # Only the lock holder may set the marker.
            if not await run_in_threadpool(
                self.cache.try_lock,
                marker,
                settings.query_cache_lock_lease,
            ):
                return False
            try:
                if await run_in_threadpool(self.cache.get, marker):
                    return False
                await run_in_threadpool(self.cache.set, marker, 1, interval)
            finally:
                await run_in_threadpool(self.cache.unlock, marker)
        except Exception as e:
            self.logger.error("Could not mark refresh of key=%s: %s", key, str(e))
        return True

    async def _refresh_cache_rate_limited(
        self,
        key: str,
        request: Request,
        params: "QueryRequestParams",
    ) -> None:
        """
        Refresh-ahead with concurrency control.

        Waits to acquire a process-wide semaphore before rebuilding, capping the
        number of simultaneous SQL rebuilds (and thus DB sessions) to
        settings.query_cache_max_concurrent_refreshes.  The deduplication key is
        removed from _pending_refresh_keys in the finally block so the next cache
        hit can schedule a new refresh once this one finishes.
        """
        semaphore = _get_refresh_semaphore()
        async with semaphore:
            try:
                await self._timed_refresh(key, request, params)
            finally:
                _pending_refresh_keys.discard(key)
                get_metrics_provider().gauge(
                    "dj.cache.refresh.pending",
                    len(_pending_refresh_keys),
                )

    @timed(
        "dj.cache.refresh_latency_ms",
        lambda self, *a, **kw: self._metric_tags,
    )
    async def _timed_refresh(
        self,
        key: str,
        request: Request,
        params: "QueryRequestParams",
    ) -> None:
        await self._refresh_cache(key, request, params)

    async def _build_measures_query(
        self,
        session: AsyncSession,
        params: QueryRequestParams,
        query_parameters: dict[str, Any],
        access_checker: AccessChecker,
    ) -> list[GeneratedSQL]:
        return await get_measures_query(
            session=session,
            metrics=params.nodes,
            dimensions=params.dimensions or [],
            filters=params.filters or [],
            orderby=params.orderby or [],
            engine_name=params.engine_name,
            engine_version=params.engine_version,
            access_checker=access_checker,
            include_all_columns=params.include_all_columns,
            use_materialized=params.use_materialized,
            preagg_requested=params.preaggregate,
            query_parameters=query_parameters,
        )

    async def _build_node_query(
        self,
        session: AsyncSession,
        params: QueryRequestParams,
        query_parameters: dict[str, Any],
        access_checker: AccessChecker,
    ) -> TranslatedSQL:
        engine = (
            await get_engine(session, params.engine_name, params.engine_version)  # type: ignore
            if params.engine_name
            else None
        )
        built_sql = await build_node_sql(
            node_name=params.nodes[0],
            dimensions=[dim for dim in (params.dimensions or []) if dim and dim != ""],
            filters=params.filters or [],
            orderby=params.orderby or [],
            limit=params.limit,
            session=session,
            engine=engine,  # type: ignore
            ignore_errors=params.ignore_errors,
            use_materialized=params.use_materialized,
            query_parameters=query_parameters,
            access_checker=access_checker,
        )
        return TranslatedSQL.create(
            sql=built_sql.sql,
            columns=built_sql.columns,
            dialect=built_sql.dialect,
            druid_cluster=built_sql.druid_cluster,
            # Re-wrapping drops anything not named here. The stored warnings
            # replay on a hit; get_or_load swaps in fresh requirement warnings.
            warnings=built_sql.warnings,
        )

    async def _build_metrics_query(
        self,
        session: AsyncSession,
        params: QueryRequestParams,
        query_parameters: dict[str, Any],
        access_checker: AccessChecker,
    ) -> TranslatedSQL:
        built_sql, _, _ = await build_sql_for_multiple_metrics(
            session=session,
            metrics=params.nodes,
            dimensions=[dim for dim in (params.dimensions or []) if dim and dim != ""],
            filters=params.filters or [],
            orderby=params.orderby,
            limit=params.limit,
            engine_name=params.engine_name,
            engine_version=params.engine_version,
            access_checker=access_checker,
            ignore_errors=params.ignore_errors,  # type: ignore
            query_parameters=query_parameters,
            use_materialized=params.use_materialized,  # type: ignore
        )
        return TranslatedSQL.create(
            sql=built_sql.sql,
            columns=built_sql.columns,
            dialect=built_sql.dialect,
            druid_cluster=built_sql.druid_cluster,
        )
