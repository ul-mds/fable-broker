from random import Random
from typing import Callable

from fable_model.broker import (
    SessionCreationResponse,
    ClientSubmissionRequest,
    ClientResultRequest,
    ClientResultResponse,
    MatchedClientVector,
)
from fastapi.testclient import TestClient
from fastapi import status
from pydantic import SecretStr
from redis import Redis

from fable_broker.dependencies import get_match_session
from fable_broker.internal.state import MatchSession
from fable_broker.server import app
from tests.helpers import random_meta_vec, assert_eventually, detail_of


def test_result(
    test_client: TestClient,
    rng: Random,
    match_session: SessionCreationResponse,
    secret_factory: Callable[[], SecretStr],
):
    client = secret_factory()
    vector = random_meta_vec(rng)

    r = test_client.post(
        "/session/submit",
        json=ClientSubmissionRequest(
            session=match_session.session,
            client=client,
            vectors=[vector],
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_202_ACCEPTED

    r = test_client.post(
        "/session/submit",
        json=ClientSubmissionRequest(
            session=match_session.session,
            client=secret_factory(),
            vectors=[vector],
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_202_ACCEPTED

    def _fetch_result():
        """Attempts to fetch results from the API. Raises an AssertionError if it has not finished yet."""
        r = test_client.post(
            "/session/result",
            json=ClientResultRequest(
                session=match_session.session,
                client=client,
            ).model_dump(),
        )

        assert r.status_code == status.HTTP_200_OK

        resp = ClientResultResponse(**r.json())

        assert resp.finished
        assert resp.matches == [
            MatchedClientVector(
                vector=vector,
                similarities=[1, 1],
                aggregated_similarity=1,
                reference_metadata=vector.metadata,
            )
        ]

    assert_eventually(_fetch_result)


def test_unfinished_matching(
    test_client: TestClient,
    rng: Random,
    match_session: SessionCreationResponse,
    secret_factory: Callable[[], SecretStr],
    session_key: str,
    redis_client: Redis,
):
    client = secret_factory()

    r = test_client.post(
        "/session/submit",
        json=ClientSubmissionRequest(
            session=match_session.session,
            client=client,
            vectors=[random_meta_vec(rng)],
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_202_ACCEPTED

    class UnfinishedTask:
        @staticmethod
        def ready():
            return False

        def revoke(self): ...

    raw = redis_client.get(session_key)
    assert raw is not None, "The session state should be initialized."
    match_session_state = MatchSession.model_validate_json(raw)

    match_session_state.tasks = [UnfinishedTask()]

    old_override = app.dependency_overrides.get(get_match_session, None)

    def override_match_session_state():
        return match_session_state

    try:
        app.dependency_overrides[get_match_session] = override_match_session_state

        r = test_client.post(
            "/session/result",
            json=ClientResultRequest(
                session=match_session.session,
                client=client,
            ).model_dump(),
        )

        assert r.status_code == status.HTTP_200_OK, r.text

        resp = ClientResultResponse(**r.json())

        assert not resp.finished
        assert resp.matches == []
    finally:
        if old_override is not None:
            app.dependency_overrides[get_match_session] = old_override
        else:
            del app.dependency_overrides[get_match_session]


def test_404_on_invalid_session(
    test_client: TestClient,
    rng: Random,
    secret_factory: Callable[[], SecretStr],
):
    r = test_client.post(
        "/session/result",
        json=ClientResultRequest(
            session=secret_factory(),
            client=secret_factory(),
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_404_NOT_FOUND, r.text
    assert detail_of(r) == "Session doesn't exist"


def test_400_on_no_submitted_vectors(
    test_client: TestClient,
    rng: Random,
    match_session: SessionCreationResponse,
    secret_factory: Callable[[], SecretStr],
):
    r = test_client.post(
        "/session/result",
        json=ClientResultRequest(
            session=match_session.session,
            client=secret_factory(),
        ).model_dump(),
    )

    assert r.status_code == status.HTTP_400_BAD_REQUEST
    assert detail_of(r) == "Client hasn't submitted any vectors"
