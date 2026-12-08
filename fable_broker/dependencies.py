import secrets
from typing import Annotated

from fable_client import PPRLClient
from fable_model import BaseSessionModel, BaseClientModel
from fastapi import Depends, Request, HTTPException, status
from neo4j import Driver
from pydantic import SecretStr, ValidationError
from redis import Redis

from fable_broker.config import Settings
from fable_broker.models import AppState
from fable_broker.internal.state import MatchSession, find_match_session
from fable_broker.utils import hash_string


def get_app_state(request: Request) -> AppState:
    return request.app.state.app_state


def get_settings(state: Annotated[AppState, Depends(get_app_state)]) -> Settings:
    return state.settings


def get_neo4j_driver(state: Annotated[AppState, Depends(get_app_state)]) -> Driver:
    return state.neo4j_driver


def get_redis_client(state: Annotated[AppState, Depends(get_app_state)]) -> Redis:
    return state.redis_client


def next_secret() -> SecretStr:
    return SecretStr(secrets.token_hex(16))


def get_pprl_client(state: Annotated[AppState, Depends(get_app_state)]) -> PPRLClient:
    return state.pprl_client


async def get_session_hash(request: Request) -> str:
    session = request.path_params.get("session")  # For endpoint GET /session/{session}

    if session is None:
        try:
            session = BaseSessionModel.model_validate(await request.json()).session.get_secret_value()
        except (ValidationError, ValueError):
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT,
                "Request body must contain a valid 'session' key.",
            )

    return hash_string(session)


def get_session_key(
    session_hash: Annotated[str, Depends(get_session_hash)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> str:
    """This is the Redis key for a session."""
    return settings.redis.session_key(session_hash=session_hash)


def get_match_session(
    session_key: Annotated[str, Depends(get_session_key)],
    redis_client: Annotated[Redis, Depends(get_redis_client)],
) -> MatchSession:
    return find_match_session(session_key, redis_client)


async def get_client_hash(request: Request) -> str:
    try:
        client = BaseClientModel.model_validate(await request.json()).client.get_secret_value()
    except (ValidationError, ValueError):
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            "Request body must contain a valid 'client' key.",
        )

    return hash_string(client)
