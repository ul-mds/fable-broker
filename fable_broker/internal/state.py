from typing import Callable

import redis.client
from celery.result import AsyncResult
from fable_model.match import MatchConfig
from fastapi import HTTPException, status
from pydantic import SecretStr, BaseModel, Field, field_serializer, field_validator, ConfigDict, ValidationError
from redis import Redis

from fable_broker.worker.celery import celery_app


class MatchSession(BaseModel):
    model_config = ConfigDict(
        arbitrary_types_allowed=True,
    )

    config: MatchConfig
    token: str  # The model only holds the hashed token.
    expires_at: int
    clients: set[SecretStr] = Field(default_factory=set)
    tasks: list[AsyncResult] = Field(default_factory=list)

    @field_serializer("tasks")
    def serialize_tasks(self, value: list[AsyncResult]) -> list[str]:
        # Just store the ID of each task.
        return [task.id for task in value]

    @field_validator("tasks", mode="before")
    @classmethod
    def validate_tasks(cls, value):
        if isinstance(value, list):
            return [AsyncResult(v, app=celery_app) for v in value]
        return value

    @field_serializer("clients")
    def serialize_clients(self, value: set[SecretStr]) -> set[str]:
        return {client.get_secret_value() for client in value}


def find_match_session(session_key: str, redis_client: Redis) -> MatchSession:
    raw = redis_client.get(session_key)

    if raw is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Session doesn't exist")

    try:
        return MatchSession.model_validate_json(raw)
    except ValidationError as e:
        raise HTTPException(
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            "Error while validating the match session.",
        ) from e


def update_match_session(
    session_key: str,
    redis_client: Redis,
    mutate: Callable[[MatchSession], None],
    max_retries: int = 10,
) -> MatchSession:
    """Update a match session with respect to other worker processes that could try to update the same match session
    concurrently."""
    with redis_client.pipeline() as pipe:
        for _ in range(max_retries):
            try:
                pipe.watch(session_key)  # Triggers the immediate mode.
                match_session = find_match_session(session_key, redis_client)

                mutate(match_session)

                pipe.multi()  # Switch to transaction mode.
                pipe.set(session_key, match_session.model_dump_json(), xx=True)
                pipe.execute()  # Raises WatchError if session_key changed.
                return match_session
            except redis.WatchError:
                continue
    raise HTTPException(status.HTTP_409_CONFLICT, "Session was modified concurrently, try again.")
