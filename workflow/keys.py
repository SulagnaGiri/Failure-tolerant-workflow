"""Idempotency keys.

A key is derived only from (order, generation, step), never generated at
random, so it is identical on every retry and after every crash and resume.
The generation increases when a person retries an order from the dead
letters, so the new attempt is not answered with the old stored rejection.
"""


def step_key(order_id: str, gen: int, step: str) -> str:
    return f"{order_id}:g{gen}:{step}"


def undo_key(order_id: str, gen: int, step: str) -> str:
    return f"{order_id}:g{gen}:{step}:undo"
