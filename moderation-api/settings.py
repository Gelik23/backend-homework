"""Runtime settings for the model and dependency timeouts."""

import os


def model_delay_bounds() -> tuple[float, float]:
    minimum = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
    maximum = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
    if minimum < 0 or maximum < minimum:
        raise ValueError("MODEL_DELAY_MIN_S and MODEL_DELAY_MAX_S must define a non-negative range")
    return minimum, maximum


def model_failure_rate() -> float:
    rate = float(os.getenv("MODEL_FAILURE_RATE", "0"))
    if not 0 <= rate <= 1:
        raise ValueError("MODEL_FAILURE_RATE must be between 0 and 1")
    return rate


def model_timeout_s() -> float:
    timeout = float(os.getenv("MODEL_TIMEOUT_S", "3"))
    if timeout <= 0:
        raise ValueError("MODEL_TIMEOUT_S must be positive")
    return timeout


def model_max_concurrency() -> int:
    # Zero is useful as the unbounded baseline in the bonus load experiment.
    maximum = int(os.getenv("MODEL_MAX_CONCURRENCY", "32"))
    if maximum < 0:
        raise ValueError("MODEL_MAX_CONCURRENCY must be non-negative")
    return maximum


def model_queue_timeout_s() -> float:
    timeout = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))
    if timeout < 0:
        raise ValueError("MODEL_QUEUE_TIMEOUT_S must be non-negative")
    return timeout
