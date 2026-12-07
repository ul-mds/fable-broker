import os
from random import Random
from typing import Iterator, Callable

from fable_client import PPRLClient
from fable_model.broker import (
    SessionCreationResponse,
    SessionCreationRequest,
    SessionDeletionRequest,
)
from fable_model.match import MatchConfig, SimilarityMeasure, SimilarityAggregator
from fastapi.testclient import TestClient
from pydantic import SecretStr
import pytest
from neo4j import Driver, GraphDatabase
from starlette import status
from redis import Redis

from fable_broker.config import Settings
from fable_broker.dependencies import get_app_state
from fable_broker.models import AppState
from fable_broker.server import app
from fable_broker.utils import hash_string
from fable_broker.worker.celery import celery_app
from fable_broker.worker.tasks import init_worker, shutdown_worker, get_neo4j_driver, get_pprl_client
from tests.helpers import random_b64, detail_of


@pytest.fixture(scope="session")
def pprl_service_base_url() -> str:
    return os.getenv("PPRL_SERVICE_BASE_URL", "http://localhost:8080")


@pytest.fixture(scope="session")
def amqp_url() -> str:
    return os.getenv("AMQP_URL", "amqp://guest:guest@localhost:5672//")


@pytest.fixture(scope="session")
def neo4j_url() -> str:
    return os.getenv("NEO4J_URL", "bolt://localhost:7687")


@pytest.fixture(scope="session")
def redis_url() -> str:
    return os.getenv("REDIS__URL", "redis://localhost:6379/0")


@pytest.fixture(scope="session")
def settings() -> Settings:
    return Settings()


def _remove_test_keys_from_redis(redis_client: Redis, settings: Settings):
    keys = list(redis_client.scan_iter(match=f"{settings.redis.key_prefix}*"))
    if len(keys) != 0:
        redis_client.unlink(*keys)


@pytest.fixture(scope="session")
def redis_client(redis_url, settings) -> Iterator[Redis]:
    client = Redis.from_url(redis_url, decode_responses=True)

    yield client

    _remove_test_keys_from_redis(client, settings)
    client.close()


@pytest.fixture(scope="session")
def neo4j_driver(neo4j_url: str) -> Iterator[Driver]:
    driver = GraphDatabase.driver(neo4j_url)

    with driver.session() as s:
        s.run("MATCH (n) DETACH DELETE n")

    yield driver

    with driver.session() as s:
        s.run("MATCH (n) DETACH DELETE n")

    driver.close()


@pytest.fixture(scope="session")
def pprl_client(pprl_service_base_url) -> Iterator[PPRLClient]:
    client = PPRLClient(base_url=pprl_service_base_url)

    yield client

    client.close()


@pytest.fixture(scope="session")
def rng() -> Random:
    return Random(42)


@pytest.fixture(scope="session")
def test_client(settings: Settings, redis_client: Redis, neo4j_driver: Driver, pprl_client: PPRLClient) -> TestClient:
    def override_app_state():
        return AppState(
            settings=settings,
            redis_client=redis_client,
            neo4j_driver=neo4j_driver,
            pprl_client=pprl_client,
        )

    app.dependency_overrides[get_app_state] = override_app_state

    return TestClient(app)


@pytest.fixture(scope="session", autouse=True)
def eager_celery_worker():
    # So that the task function is executed directly in the calling process. No worker needs to be started.
    celery_app.conf.update(
        task_always_eager=True,
        task_store_eager_result=True,
        task_eager_propagates=True,  # Exceptions in tasks raise immediately.
    )

    with pytest.raises(RuntimeError) as e:
        get_neo4j_driver()

    assert str(e.value) == "Neo4j driver has not been initialized."

    with pytest.raises(RuntimeError) as e:
        get_pprl_client()

    assert str(e.value) == "PPRL client has not been initialized."

    init_worker()

    yield

    shutdown_worker()

    # Reset since it is a global config.
    celery_app.conf.update(
        task_always_eager=False,
        task_store_eager_result=False,
        task_eager_propagates=False,
    )


@pytest.fixture
def secret_factory(rng: Random) -> Callable[[], SecretStr]:
    return lambda: SecretStr(random_b64(rng))


@pytest.fixture
def match_session(
    test_client: TestClient,
    rng: Random,
    secret_factory: Callable[[], SecretStr],
) -> Iterator[SessionCreationResponse]:
    session = secret_factory()

    r = test_client.post(
        "/session",
        json=SessionCreationRequest(
            session=session,
            match_config=MatchConfig(
                measures=[SimilarityMeasure.jaccard, SimilarityMeasure.dice],
                thresholds=[0.8],
                aggregator=SimilarityAggregator.avg,
            ),
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_201_CREATED, r.text

    response = SessionCreationResponse(**r.json())

    yield response

    r = test_client.request(
        "DELETE",
        "/session",
        json=SessionDeletionRequest(session=session, token=response.token).model_dump(),
    )

    match r.status_code:
        case status.HTTP_202_ACCEPTED:
            return
        case status.HTTP_404_NOT_FOUND:
            assert detail_of(r) == "Session doesn't exist"
        case _:
            raise AssertionError(f"Unexpected status code {r.status_code}: {r.text}")


@pytest.fixture
def session_hash(match_session: SessionCreationResponse) -> str:
    return hash_string(match_session.session.get_secret_value())


@pytest.fixture
def session_key(session_hash: str, settings: Settings) -> str:
    return settings.redis.session_key(session_hash)
