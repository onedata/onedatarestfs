"""Common test functions and fixtures."""

import random
import string
import time
from contextlib import contextmanager


@contextmanager
def timer() -> float:
    """Measure context execution time."""
    start = time.perf_counter()
    yield lambda: time.perf_counter() - start


def random_int(lower_bound=1, upper_bound=100):
    """Generate random int in a given range."""
    return random.randint(lower_bound, upper_bound)


def random_str(size=None, characters=string.ascii_uppercase + string.digits):
    """Generate random string of specified width."""
    size = random_int() if size is None else size
    return "".join(random.choice(characters) for _ in range(size))


def random_path(size=None):
    """Generate random file system path."""
    size = random_int(3, 10) if size is None else size
    return "/".join(random_str(5) for _ in range(size))


def random_bytes(size=None):
    """Generate random sequence of bytes."""
    size = random_int() if size is None else size
    return random_str(size).encode("utf-8")
