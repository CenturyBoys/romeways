class ResendException(Exception):
    """Raise inside a handler to requeue the current message.

    romeways resends the message to the same queue while its ``rw_resend_times`` is still
    below the queue's ``retries``; otherwise it is dropped.
    """
