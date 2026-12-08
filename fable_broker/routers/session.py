from datetime import datetime, timezone
import time
import hmac
import logging

from celery.result import AsyncResult
from fable_model.broker import (
    SessionCreationResponse,
    SessionCreationRequest,
    SessionDeletionRequest,
    SessionUpdateResponse,
    SessionUpdateRequest,
    ClientSubmissionRequest,
    ClientVectorBatch,
    VectorMatchBatch,
    ClientResultResponse,
    ClientResultRequest,
    SessionGetResponse,
)
from fable_model.match import BaseMatchRequest
from fable_client import PPRLClient, FableError
from fastapi import APIRouter, status, Depends, HTTPException, Response
from neo4j import Driver
from starlette.background import BackgroundTasks
from pydantic import SecretStr
from redis import Redis

from fable_broker.config import Settings
from fable_broker.dependencies import (
    get_settings,
    next_secret,
    get_redis_client,
    get_pprl_client,
    get_neo4j_driver,
    get_match_session,
    get_session_key,
    get_session_hash,
    get_client_hash,
)
from fable_broker.internal.graph import delete_for_session, get_vector_ids_for_client, get_matches_for_client
from fable_broker.internal.state import MatchSession, update_match_session
from fable_broker.worker.tasks import persist_client_vectors, match_and_persist
from fable_broker.utils import hash_string, random_vector, cancel_and_delete_task


logger = logging.getLogger(__name__)
router = APIRouter()


@router.post("", response_model=SessionCreationResponse, status_code=status.HTTP_201_CREATED)
async def create_session(
    req: SessionCreationRequest,
    settings: Settings = Depends(get_settings),
    session_token: SecretStr = Depends(next_secret),
    pprl_client: PPRLClient = Depends(get_pprl_client),
    redis_client: Redis = Depends(get_redis_client),
    session_key: str = Depends(get_session_key),
):
    """
    Registers a new match session. First, validates the provided match config by sending an example request to the
    match service. If valid, constructs a new match session and registers it if it doesn't exist yet.
    """

    if req.expires_in <= 0 or req.expires_in > settings.max_session_timeout:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            f"Field 'expires_in' must be in range of 1 to {settings.max_session_timeout}",
        )

    # Perform a sample request against the match service to check if the config is valid.
    try:
        pprl_client.match(
            BaseMatchRequest(config=req.match_config).with_vectors(
                domain_lst=[random_vector()],
                range_lst=[random_vector()],
            ),
        )
    except FableError as e:
        if e.error_type == "validation":
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "Invalid match configuration")
        else:
            logger.exception("Unexpected HTTP error while trying to perform test match")
            raise HTTPException(status.HTTP_502_BAD_GATEWAY, "Unexpected response from match service")

    # Compute the expiration timestamp.
    exp_ts = int(time.time()) + req.expires_in

    match_session = MatchSession(
        config=req.match_config,
        token=hash_string(session_token.get_secret_value()),
        expires_at=exp_ts,
    )

    # Check that the session isn't already taken.
    if redis_client.exists(session_key):
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "Session already exists")
    else:
        redis_client.set(session_key, match_session.model_dump_json(), nx=True)

    logger.info(
        "Created a new session under the key %s, expires at %s (%s seconds from now)",
        session_key,
        datetime.fromtimestamp(exp_ts, tz=timezone.utc).isoformat(),
        req.expires_in,
    )

    return SessionCreationResponse(session=req.session, token=session_token, expires_at=exp_ts)


@router.get("/{session}", response_model=SessionGetResponse, status_code=status.HTTP_200_OK)
async def get_session(
    session: SecretStr,
    match_session: MatchSession = Depends(get_match_session),
):
    return SessionGetResponse(
        match_config=match_session.config,
        expires_at=match_session.expires_at,
        session=session,
    )


async def _delete_session_async(
    session_hash: str,
    match_session: MatchSession,
    driver: Driver,
):
    logger.debug("Session cancellation requested, stopping tasks and deleting data for %s...", session_hash)

    for task in match_session.tasks:
        cancel_and_delete_task(task)

    delete_for_session(driver, session_hash)


@router.delete("", status_code=status.HTTP_202_ACCEPTED, response_model=None)
async def delete_session(
    req: SessionDeletionRequest,
    background_tasks: BackgroundTasks,
    driver: Driver = Depends(get_neo4j_driver),
    match_session: MatchSession = Depends(get_match_session),
    session_hash: str = Depends(get_session_hash),
    session_key: str = Depends(get_session_key),
    redis_client: Redis = Depends(get_redis_client),
):
    """
    Checks whether the session that is supposed to be deleted is registered. If so, tries to match the provided
    token against the assigned session token. If equal, the session is deleted.
    """
    if not hmac.compare_digest(match_session.token, hash_string(req.token.get_secret_value())):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Incorrect session token")

    background_tasks.add_task(_delete_session_async, session_hash, match_session, driver)
    redis_client.unlink(session_key)

    logger.info("Successfully deleted session %s", session_hash)

    return Response(status_code=status.HTTP_202_ACCEPTED)


@router.patch("", response_model=SessionUpdateResponse, status_code=status.HTTP_200_OK)
async def refresh_session(
    req: SessionUpdateRequest,
    settings: Settings = Depends(get_settings),
    match_session: MatchSession = Depends(get_match_session),
    redis_client: Redis = Depends(get_redis_client),
    session_hash: str = Depends(get_session_hash),
    session_key: str = Depends(get_session_key),
):
    """
    Checks whether the session that is supposed to be updated is registered. If so, tries to match the provided
    token against the assigned session token. If equal, the expiration timestamp of the session is extended by
    the server-configured duration.
    """
    if not hmac.compare_digest(match_session.token, hash_string(req.token.get_secret_value())):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Incorrect session token")

    # Calculate new expiration timestamp.
    exp_ts = int(time.time()) + settings.refresh_session_interval

    def _update_expiration(match_session_: MatchSession):
        match_session_.expires_at = exp_ts

    update_match_session(session_key, redis_client, _update_expiration)

    logger.info(
        "Refreshed session %s, expires at %s (%s seconds from now)",
        session_hash,
        datetime.fromtimestamp(exp_ts, tz=timezone.utc).isoformat(),
        settings.refresh_session_interval,
    )

    return SessionUpdateResponse(
        session=req.session,
        expires_at=exp_ts,
    )


async def _submit_vectors_async(
    req: ClientSubmissionRequest,
    match_session: MatchSession,
    driver: Driver,
    redis_client: Redis,
    session_hash: str,
    session_key: str,
    client_hash: str,
):
    logger.debug(
        "Preparing %s vectors from client %s...",
        len(req.vectors),
        client_hash,
    )

    new_tasks: list[AsyncResult] = []

    def _append_task(match_session_: MatchSession):
        match_session_.tasks.extend(new_tasks)

    task: AsyncResult = persist_client_vectors.delay(
        session_hash,
        client_hash,
        [v.model_dump() for v in req.vectors],
    )

    new_tasks.append(task)

    vector_ids: list[str] = task.get(timeout=10)

    logger.debug("Vectors persisted, fetching range vectors...")

    range_lst: list[ClientVectorBatch] = []

    for other_client in match_session.clients:
        if client_hash == other_client:
            continue

        range_lst.append(
            ClientVectorBatch(
                client=SecretStr(other_client),  # TODO: does not have to be a secret
                ids=get_vector_ids_for_client(driver, session_hash, other_client),
            )
        )

    if len(range_lst) == 0:
        logger.debug("No other clients submitted vectors")
        update_match_session(session_key, redis_client, _append_task)
        return

    logger.debug("Submitting task to perform matching against %s other client(s)...", len(range_lst))

    task: AsyncResult = match_and_persist.delay(
        VectorMatchBatch(
            domain=ClientVectorBatch(
                client=SecretStr(client_hash),  # TODO: does not have to be a secret
                ids=vector_ids,
            ),
            range=range_lst,
            session=SecretStr(session_hash),  # TODO: does not have to be a secret
            config=match_session.config,
        ).model_dump(),
    )

    new_tasks.append(task)

    update_match_session(session_key, redis_client, _append_task)


@router.post("/submit", status_code=status.HTTP_202_ACCEPTED, response_model=None)
async def submit_vectors(
    req: ClientSubmissionRequest,
    background_tasks: BackgroundTasks,
    redis_client: Redis = Depends(get_redis_client),
    session_hash: str = Depends(get_session_hash),
    session_key: str = Depends(get_session_key),
    driver: Driver = Depends(get_neo4j_driver),
    client_hash: str = Depends(get_client_hash),
):
    """
    Submits vectors to a match session on behalf of a client. Matching will automatically commence in the background
    after the vectors have been submitted.
    """

    def _add_client(match_session_: MatchSession):
        match_session_.clients.add(client_hash)

    match_session = update_match_session(session_key, redis_client, _add_client)

    background_tasks.add_task(
        _submit_vectors_async,
        req,
        match_session,
        driver,
        redis_client,
        session_hash,
        session_key,
        client_hash,
    )

    logger.info(
        "Successfully submitted %s vectors to session %s for client %s",
        len(req.vectors),
        session_hash,
        client_hash,
    )

    return Response(status_code=status.HTTP_202_ACCEPTED)


@router.post("/result", status_code=status.HTTP_200_OK, response_model=ClientResultResponse)
async def get_results(
    req: ClientResultRequest,
    driver: Driver = Depends(get_neo4j_driver),
    session_hash: str = Depends(get_session_hash),
    match_session: MatchSession = Depends(get_match_session),
    client_hash: str = Depends(get_client_hash),
):
    """
    Returns the match results for a client. No matches will be returned if matching hasn't concluded, unless
    explicitly specified.
    """
    if client_hash not in match_session.clients:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "Client hasn't submitted any vectors")

    matching_finished = True

    for task in match_session.tasks:
        if not task.ready():
            matching_finished = False
            break

    if not matching_finished and not req.show_unfinished_results:
        logger.info(
            "Returned no matches for session %s for client %s because matching hasn't finished and "
            "'show_unfinished_results' is set to False.",
            session_hash,
            client_hash,
        )
        return ClientResultResponse(finished=matching_finished, matches=[])
    else:
        matches = get_matches_for_client(driver, session_hash, client_hash)

        logger.info(
            "Successfully returned %s matches for %s session %s for client %s ('show_unfinished_results' set to %s)",
            len(matches),
            "finished" if matching_finished else "unfinished",
            session_hash,
            client_hash,
            str(req.show_unfinished_results),
        )

        return ClientResultResponse(
            finished=matching_finished,
            matches=matches,
        )
