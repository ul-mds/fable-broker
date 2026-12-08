from fable_model import (
    SessionCreationRequest,
    MatchConfig,
    SimilarityMeasure,
    SimilarityAggregator,
    ClientSubmissionRequest,
)
from fastapi import status
from fastapi.testclient import TestClient
from neo4j.exceptions import DriverError
import pytest

from fable_broker.models import AppState
from fable_broker.server import app
from fable_broker.utils import hash_string
from tests.helpers import random_b64, assert_eventually, random_meta_vec
from tests.routers.test_submit import get_client_vector_count


def test_lifespan():
    with TestClient(app):
        assert isinstance(app.state.app_state, AppState)

    assert app.state.app_state.pprl_client._client.is_closed

    with pytest.raises(DriverError):
        app.state.app_state.neo4j_driver.verify_connectivity()


def test_lifespan_expired_session_is_cleaned_up(monkeypatch, rng, redis_client, settings, neo4j_driver):
    monkeypatch.setenv("REDIS__CLEANUP_INTERVAL", "2")
    session, dummy_client = random_b64(rng), random_b64(rng)
    session_hash = hash_string(session)

    with TestClient(app) as client:
        r = client.post(
            "/session",
            json=SessionCreationRequest(
                session=session,
                match_config=MatchConfig(
                    measures=[SimilarityMeasure.jaccard, SimilarityMeasure.dice],
                    thresholds=[0.8],
                    aggregator=SimilarityAggregator.avg,
                ),
                expires_in=1,  # So that this session expires right away.
            ).model_dump(),
        )

        assert r.status_code == status.HTTP_201_CREATED
        assert redis_client.exists(settings.redis.session_key(session_hash))

        r = client.post(
            "/session/submit",
            json=ClientSubmissionRequest(
                session=session,
                client=dummy_client,
                vectors=[random_meta_vec(rng)],
            ).model_dump(),
        )

        assert r.status_code == status.HTTP_202_ACCEPTED

        def _wait_for_neo4j_to_update(count: int):
            assert get_client_vector_count(neo4j_driver, session_hash, hash_string(dummy_client)) == count

        assert_eventually(lambda: _wait_for_neo4j_to_update(1))

        def _wait_for_session_to_expire():
            r = client.get(f"/session/{session}")
            assert r.status_code == status.HTTP_404_NOT_FOUND

        assert_eventually(_wait_for_session_to_expire)
        assert not redis_client.exists(settings.redis.session_key(session_hash))
        assert_eventually(lambda: _wait_for_neo4j_to_update(0))
