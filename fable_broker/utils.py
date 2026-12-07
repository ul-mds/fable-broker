import base64
import random
import hashlib
from itertools import islice
from typing import Iterable, Iterator, TypeVar

from celery.result import AsyncResult
from fable_model.common import BitVectorEntity


T = TypeVar("T")


def mask_string(x: str, target_len: int = 16):
    """
    Masks a string to a specified length. The first four characters or half the characters, whichever is lowest, are
    kept and the rest are discarded. Finally, the string is padded (or truncated) to the specified length with #
    characters.

    Args:
        x: string to mask
        target_len: final string length

    Returns:
        masked string
    """
    vis_len = min(len(x) // 2, 4)
    return x[:vis_len] + "#" * (target_len - vis_len)


def random_vector() -> BitVectorEntity:
    """
    Generates a random bit vector entity.

    Returns:
        new bit vector entity with random ID and value
    """
    return BitVectorEntity(
        id=str(random.randint(0, 100)),
        value=base64.b64encode(random.randbytes(16)).decode("utf-8"),
    )


def batch(iterable: Iterable[T], n: int = 500) -> Iterator[list[T]]:
    """Yield batches from an iterable.

    Args:
        iterable: iterable to batch
        n: batch size

    Returns:
        iterator of batches of the size n
    """
    it = iter(iterable)
    while b := list(islice(it, n)):
        yield b


def hash_string(s: str, length: int = 32) -> str:
    """Hashes a given string with SHA256.

    Args:
        s: string to hash
        length: length of the hash

    Returns:
        first 'length' characters of the hashed string
    """
    return hashlib.sha256(s.encode()).hexdigest()[:length]


def cancel_and_delete_task(task: AsyncResult) -> None:
    """Revokes a running task and deletes the result from Redis."""
    if not task.ready():
        task.revoke(terminate=True)
    task.forget()
