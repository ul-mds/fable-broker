from datetime import datetime
from random import Random
from typing import Callable

from fable_model.broker import (
    SessionCreationRequest,
    SessionCreationResponse,
    SessionDeletionRequest,
    SessionUpdateResponse,
    SessionUpdateRequest,
    SessionGetResponse,
)
from fable_model.match import MatchConfig, SimilarityMeasure, SimilarityAggregator
from fastapi import status
from fastapi.testclient import TestClient
from pydantic import SecretStr
from redis import Redis

from fable_broker.config import Settings
from fable_broker.utils import hash_string
from tests.helpers import detail_of, assert_eventually, random_b64


def test_create(
    test_client: TestClient,
    rng: Random,
    secret_factory: Callable[[], SecretStr],
):
    session = secret_factory()

    r = test_client.post(
        "/session",
        json=SessionCreationRequest(
            session=session,
            match_config=MatchConfig(
                measures=[SimilarityMeasure.jaccard, SimilarityMeasure.cosine, SimilarityMeasure.roger_tanimoto],
                thresholds=[0.9],
                aggregator=SimilarityAggregator.min,
            ),
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_201_CREATED

    j = SessionCreationResponse(**r.json())

    assert j.session == session
    assert j.expires_at > int(datetime.now().timestamp())
    assert len(j.token) > 0


def test_create_400_on_non_positive_expiration(
    test_client: TestClient,
    rng: Random,
    secret_factory: Callable[[], SecretStr],
):
    r = test_client.post(
        "/session",
        json=SessionCreationRequest(
            session=secret_factory(),
            match_config=MatchConfig(
                measures=[SimilarityMeasure.jaccard, SimilarityMeasure.dice],
                thresholds=[0.9, 0.8],
            ),
            expires_in=0,
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_400_BAD_REQUEST
    assert detail_of(r) == "Field 'expires_in' must be in range of 1 to 3600"


def test_create_400_on_expiration_too_high(
    test_client: TestClient,
    rng: Random,
    secret_factory: Callable[[], SecretStr],
):
    r = test_client.post(
        "/session",
        json=SessionCreationRequest(
            session=secret_factory(),
            match_config=MatchConfig(
                measures=[SimilarityMeasure.jaccard, SimilarityMeasure.dice],
                thresholds=[0.9, 0.8],
            ),
            expires_in=3601,
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_400_BAD_REQUEST
    assert detail_of(r) == "Field 'expires_in' must be in range of 1 to 3600"


def test_create_400_on_session_exists(
    test_client: TestClient,
    rng: Random,
    secret_factory: Callable[[], SecretStr],
):
    req = SessionCreationRequest(
        session=secret_factory(),
        match_config=MatchConfig(
            measures=[SimilarityMeasure.jaccard],
            thresholds=[0.8],
        ),
    )

    r = test_client.post("/session", json=req.model_dump())

    assert r.status_code == status.HTTP_201_CREATED

    r = test_client.post("/session", json=req.model_dump())

    assert r.status_code == status.HTTP_400_BAD_REQUEST
    assert detail_of(r) == "Session already exists"


def test_delete(
    test_client: TestClient,
    rng: Random,
    secret_factory: Callable[[], SecretStr],
    redis_client: Redis,
    settings: Settings,
):
    session = secret_factory()
    session_hash = hash_string(session.get_secret_value())

    r = test_client.post(
        "/session",
        json=SessionCreationRequest(
            session=session,
            match_config=MatchConfig(
                measures=[SimilarityMeasure.jaccard],
                thresholds=[0.9],
            ),
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_201_CREATED

    token = SessionCreationResponse(**r.json()).token

    r = test_client.request(
        "DELETE",
        "/session",
        json=SessionDeletionRequest(
            session=session,
            token=token,
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_202_ACCEPTED
    assert not redis_client.exists(settings.redis.session_key(session_hash))


def test_delete_404_on_delete_invalid_session(
    test_client: TestClient,
    rng: Random,
    secret_factory: Callable[[], SecretStr],
):
    r = test_client.post(
        "/session",
        json=SessionCreationRequest(
            session=secret_factory(),
            match_config=MatchConfig(
                measures=[SimilarityMeasure.jaccard],
                thresholds=[0.9],
            ),
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_201_CREATED

    token = SessionCreationResponse(**r.json()).token

    r = test_client.request(
        "DELETE",
        "/session",
        json=SessionDeletionRequest(
            session=secret_factory(),
            token=token,
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_404_NOT_FOUND
    assert detail_of(r) == "Session doesn't exist"


def test_delete_401_on_unauthorized_delete(
    test_client: TestClient,
    rng: Random,
    secret_factory: Callable[[], SecretStr],
):
    session = secret_factory()

    r = test_client.post(
        "/session",
        json=SessionCreationRequest(
            session=session,
            match_config=MatchConfig(
                measures=[SimilarityMeasure.jaccard],
                thresholds=[0.9],
            ),
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_201_CREATED

    r = test_client.request(
        "DELETE",
        "/session",
        json=SessionDeletionRequest(
            session=session,
            token=secret_factory(),
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_401_UNAUTHORIZED
    assert detail_of(r) == "Incorrect session token"


def test_update(
    test_client: TestClient,
    rng: Random,
    secret_factory: Callable[[], SecretStr],
):
    session = secret_factory()

    r = test_client.post(
        "/session",
        json=SessionCreationRequest(
            session=session,
            match_config=MatchConfig(
                measures=[SimilarityMeasure.jaccard],
                thresholds=[0.9],
            ),
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_201_CREATED

    resp = SessionCreationResponse(**r.json())
    token = resp.token
    expires_ts = resp.expires_at

    def _test_for_update():
        r = test_client.patch(
            "/session",
            json=SessionUpdateRequest(
                session=session,
                token=token,
            ).model_dump(),
        )

        assert r.status_code == status.HTTP_200_OK

        resp = SessionUpdateResponse(**r.json())

        assert resp.session == session
        assert resp.expires_at > expires_ts

    assert_eventually(_test_for_update)


def test_update_404_on_invalid_session(
    test_client: TestClient,
    rng: Random,
    secret_factory: Callable[[], SecretStr],
):
    r = test_client.post(
        "/session",
        json=SessionCreationRequest(
            session=secret_factory(),
            match_config=MatchConfig(
                measures=[SimilarityMeasure.jaccard],
                thresholds=[0.9],
            ),
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_201_CREATED

    resp = SessionCreationResponse(**r.json())
    token = resp.token

    r = test_client.patch(
        "/session",
        json=SessionUpdateRequest(
            session=secret_factory(),
            token=token,
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_404_NOT_FOUND
    assert detail_of(r) == "Session doesn't exist"


def test_update_401_on_unauthorized_patch(
    test_client: TestClient,
    rng: Random,
    secret_factory: Callable[[], SecretStr],
):
    session = secret_factory()

    r = test_client.post(
        "/session",
        json=SessionCreationRequest(
            session=session,
            match_config=MatchConfig(
                measures=[SimilarityMeasure.jaccard],
                thresholds=[0.9],
            ),
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_201_CREATED

    SessionCreationResponse(**r.json())

    r = test_client.patch(
        "/session",
        json=SessionUpdateRequest(
            session=session,
            token=secret_factory(),
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_401_UNAUTHORIZED
    assert detail_of(r) == "Incorrect session token"


def test_get(
    test_client: TestClient,
    match_session: SessionCreationResponse,
):
    r = test_client.get(f"/session/{match_session.session.get_secret_value()}")

    assert r.status_code == status.HTTP_200_OK

    res = SessionGetResponse(**r.json())
    # This config is the one that gets defined inside the fixture.
    match_config = MatchConfig(
        measures=[SimilarityMeasure.jaccard, SimilarityMeasure.dice],
        thresholds=[0.8],
        aggregator=SimilarityAggregator.avg,
    )

    assert res.session == match_session.session
    assert res.expires_at == match_session.expires_at
    assert res.match_config == match_config


def test_get_404_session_not_found(
    test_client: TestClient,
    rng: Random,
):
    r = test_client.get(f"/session/{random_b64(rng)}")

    assert r.status_code == status.HTTP_404_NOT_FOUND
    assert detail_of(r) == "Session doesn't exist"
