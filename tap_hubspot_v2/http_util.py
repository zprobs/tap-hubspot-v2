"""
HTTP plumbing the journal, install token and CRM clients share: the retry
policy, token response checks, redaction and request metrics.
"""
import datetime
import email.utils
import itertools
import re
import urllib.parse

import backoff
import requests
from singer import metrics

BASE_URL = "https://api.hubapi.com"
TOKEN_URL = BASE_URL + "/oauth/2026-03/token"
REDACTED = "**********"
DIGITS_PATTERN = re.compile(r"[0-9]+")
TOKEN_CHARS = r"A-Za-z0-9\-._~+/="
# HubSpot error bodies echo the first characters of the access token.
PREFIX_MIN_SECRET_LENGTH = 16
PREFIX_MIN_LENGTH = 6

MAX_TRIES = 5
# Without a Retry-After the waits are 5, 10, 20 and 40 seconds. HubSpot rate
# limits are per ten seconds, so a shorter first wait mostly meets the same limit.
FIRST_RETRY_SECONDS = 5
# Also the most a Retry-After is honoured for.
MAX_RETRY_SECONDS = 120
# Refresh a token this long before it expires (at most half its lifetime), so a
# request never carries one that just expired.
TOKEN_REFRESH_MARGIN = datetime.timedelta(minutes=5)


def utcnow():
    return datetime.datetime.now(datetime.timezone.utc)


def is_digits(value):
    """Whether value is a non-negative integer or a string of ASCII digits, as HubSpot ids are."""
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value >= 0
    return isinstance(value, str) and DIGITS_PATTERN.fullmatch(value) is not None


def _redact_prefix(message, secret):
    """The message with each run of token characters that starts like the secret, for 6 or more, redacted."""
    def replace(match):
        run = match.group()
        shared = sum(1 for _ in itertools.takewhile(lambda pair: pair[0] == pair[1], zip(run, secret)))
        return REDACTED + run[shared:]

    return re.sub(r"(?<![{0}]){1}[{0}]*".format(TOKEN_CHARS, re.escape(secret[:PREFIX_MIN_LENGTH])), replace,
                  message)


def redact(message, secrets=()):
    """
    The message without the given secrets, bearer tokens or query strings, which
    for journal files are presigned credentials. For a secret of 16 characters or
    more, also without any prefix of it that is at least 6 characters long, as
    HubSpot error bodies quote the start of the access token.
    """
    message = str(message)
    # Longest first, so a secret that contains another is replaced whole.
    for secret in sorted({str(secret) for secret in secrets if secret}, key=len, reverse=True):
        message = message.replace(secret, REDACTED).replace(urllib.parse.quote(secret, safe=""), REDACTED)
        if len(secret) >= PREFIX_MIN_SECRET_LENGTH:
            message = _redact_prefix(message, secret)
    message = re.sub(r"\?[^\s'\")]*", "?<redacted>", message)
    return re.sub(r"Bearer\s+[A-Za-z0-9\-._~+/]+=*", "Bearer " + REDACTED, message, flags=re.IGNORECASE)


class Redactor:
    """
    Every secret seen during the run. A rotated refresh token or a replaced
    access token can still be in a message, so none is ever forgotten.
    """

    def __init__(self, *secrets):
        self._secrets = set()
        self.add(*secrets)

    def add(self, *secrets):
        self._secrets.update(str(secret) for secret in secrets if secret)

    def __call__(self, message):
        return redact(message, self._secrets)


class RetryableError(Exception):
    """A failure worth retrying, with the server's Retry-After in seconds when it sent one."""

    def __init__(self, message, retry_after=None):
        super().__init__(message)
        self.retry_after = retry_after


def retry_after_seconds(response, now=utcnow):
    """The response's Retry-After (seconds or an HTTP date) in seconds, capped, or None."""
    value = (response.headers or {}).get("Retry-After")
    if not isinstance(value, str):
        return None
    value = value.strip()
    if DIGITS_PATTERN.fullmatch(value):
        seconds = int(value)
    else:
        try:
            moment = email.utils.parsedate_to_datetime(value)
        except (TypeError, ValueError, IndexError):
            return None
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=datetime.timezone.utc)
        seconds = (moment - now()).total_seconds()
    return min(max(seconds, 0), MAX_RETRY_SECONDS)


def is_retryable_status(status_code):
    return status_code == 429 or status_code >= 500


def _waits():
    exc = yield
    delay = FIRST_RETRY_SECONDS
    while True:
        retry_after = getattr(exc, "retry_after", None)
        exc = yield delay if retry_after is None else retry_after
        delay = min(delay * 2, MAX_RETRY_SECONDS)


def retrying(*exceptions):
    """
    The retry policy every client uses. A fresh decorator per method: backoff
    2.2.1 adds its log handler to a shared decorator each time it is applied, so
    one retry was logged once per method.
    """
    return backoff.on_exception(_waits, exceptions, max_tries=MAX_TRIES, jitter=None)


def call_redacted(description, redactor, error, send, *args, **kwargs):
    """
    send(*args, **kwargs), with a RequestException raised as `error`, redacted.
    requests puts the URL in its messages, which can be presigned or hold a
    token, so the new error is raised outside the `except` and doesn't chain it.
    """
    failure = None
    try:
        return send(*args, **kwargs)
    except requests.exceptions.RequestException as exc:
        failure = error(redactor("{} failed: {}".format(description, exc)))
    raise failure


def timed_request(endpoint, description, redactor, error, send, *args, **kwargs):
    """call_redacted under singer's http_request_timer for the endpoint."""
    with metrics.http_request_timer(endpoint) as timer:
        response = call_redacted(description, redactor, error, send, *args, **kwargs)
        timer.tags[metrics.Tag.http_status_code] = response.status_code
    return response


def token_body(response):
    """
    The body of a token response that carries a usable access_token and
    expires_in. Raises ValueError saying what is wrong, unredacted.
    """
    if response.status_code != 200:
        raise ValueError("HTTP {} {}".format(response.status_code, response.text))
    try:
        body = response.json()
    except (ValueError, RecursionError):
        body = None
    expires_in = body.get("expires_in") if isinstance(body, dict) else None
    if not (isinstance(body, dict) and isinstance(body.get("access_token"), str) and body["access_token"]
            and isinstance(expires_in, (int, float)) and not isinstance(expires_in, bool) and expires_in > 0):
        raise ValueError("the response has no usable access_token and expires_in")
    return body


def refresh_at(now, expires_in):
    """When a token issued at `now` for `expires_in` seconds should be replaced."""
    lifetime = datetime.timedelta(seconds=expires_in)
    return now + lifetime - min(TOKEN_REFRESH_MARGIN, lifetime / 2)
