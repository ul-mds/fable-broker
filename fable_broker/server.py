from contextlib import asynccontextmanager, ExitStack
import logging
import time
from typing import AsyncIterator

from fable_client import PPRLClient
from fable_model import HealthResponse, ServiceBaseInformation
from fastapi import FastAPI
from fastapi_utils.tasks import repeat_every
from neo4j import Driver
import redis

from fable_broker.config import Settings
from fable_broker.models import AppState
from fable_broker.routers import session
from fable_broker.internal.graph import connect_neo4j, delete_all, delete_for_session
from fable_broker.internal.state import MatchSession
from fable_broker.version import __version__
from fable_broker.utils import batch, cancel_and_delete_task


logger = logging.getLogger(__name__)
expose_docs = Settings().expose_docs


def clear_expired_sessions(
    redis_client: redis.Redis,
    driver: Driver,
    s: Settings,
    lock_key: str = "lock:cleanup",
) -> None:
    lock = redis_client.lock(f"{lock_key}:{s.redis.key_prefix}", timeout=s.redis.lock_timeout, blocking=False)

    if not lock.acquire():
        return

    logger.debug("Running cleanup routine...")

    now = time.time()
    n_sessions_deleted = 0

    for keys_batch in batch(redis_client.scan_iter(match=f"{s.redis.key_prefix}:*", count=500)):
        match_sessions = [
            (i, MatchSession.model_validate_json(value))
            for i, value in enumerate(redis_client.mget(keys_batch))
            if value is not None
        ]

        for i, match_session in match_sessions:
            if now >= match_session.expires_at:
                session_hash = keys_batch[i].split(":")[-1]
                session_key = s.redis.session_key(session_hash)

                for task in match_session.tasks:  # Clear all Celery tasks.
                    cancel_and_delete_task(task)

                redis_client.unlink(session_key)  # Delete expired session from Redis.
                delete_for_session(driver, session_hash)  # Delete everything related to the expired session from Neo4j.

                n_sessions_deleted += 1

    logger.debug("Successfully deleted %s session(s)", n_sessions_deleted)


@asynccontextmanager
async def lifespan(app_: FastAPI) -> AsyncIterator[None]:
    s = Settings()
    stack = ExitStack()

    pprl_client = PPRLClient(base_url=s.pprl_service_base_url)
    stack.callback(pprl_client.close)
    assert pprl_client.is_healthy, "The PPRL service is not healthy"

    driver = connect_neo4j(s.neo4j_url)
    stack.callback(driver.close)
    driver.verify_connectivity()

    redis_pool = redis.ConnectionPool.from_url(
        s.redis.url,
        decode_responses=True,
        max_connections=s.redis.max_connections_per_worker,
        socket_connect_timeout=2,
        socket_timeout=5,
        health_check_interval=30,
    )
    stack.callback(redis_pool.close)
    redis_client = redis.Redis(connection_pool=redis_pool)
    stack.callback(redis_client.close)
    assert redis_client.ping(), "Redis is not available"

    app_.state.app_state = AppState(
        settings=s,
        pprl_client=pprl_client,
        neo4j_driver=driver,
        redis_client=redis_client,
    )

    logger.info("Clearing neo4j cache...")
    delete_all(driver)

    @repeat_every(seconds=s.redis.cleanup_interval, wait_first=s.redis.cleanup_interval)
    def _clear_expired_sessions():
        clear_expired_sessions(redis_client, driver, s)

    await _clear_expired_sessions()

    logger.info("The Broker service (v%s) successfully started", __version__)

    yield

    stack.close()
    logger.info("The Broker service successfully stopped")


app = FastAPI(
    title="FABLE Broker",
    version=__version__,
    lifespan=lifespan,
    openapi_tags=[
        {
            "name": "session",
            "description": "Create, refresh and delete match sessions.",
        },
        {
            "name": "client",
            "description": "Submit bit vectors to match sessions and fetch final or intermediate results from "
            "sessions.",
        },
    ],
    openapi_url="/openapi.json" if expose_docs else None,
    docs_url="/docs" if expose_docs else None,
    redoc_url="/redoc" if expose_docs else None,
)


@app.get(
    "/",
    summary="Get basic information about this service",
    operation_id="getInfo",
    response_model=ServiceBaseInformation,
)
async def get_info() -> ServiceBaseInformation:
    """Get basic information about this service. Responds with a 200 on success."""
    return ServiceBaseInformation(version=__version__)


@app.get("/health", summary="Check service readiness", operation_id="getHealth", response_model=HealthResponse)
async def do_healthcheck():
    """Check whether the service is ready to process requests. Responds with a 200 on success."""
    return HealthResponse()


app.include_router(
    session.router,
    prefix="/session",
    tags=["session"],
)
