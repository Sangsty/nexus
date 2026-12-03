"""Error classification drives the retry policy.

PermanentError: retrying cannot help (bad input, unknown task type, missing object) -> DLQ now.
Anything else from a dependency is treated as transient -> retry with backoff, then DLQ.
"""


class PermanentError(Exception):
    pass


class TransientError(Exception):
    pass
