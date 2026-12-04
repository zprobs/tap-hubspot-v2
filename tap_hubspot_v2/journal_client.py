"""
HTTP client for the Webhooks Journal: client credentials token, subscriptions,
journal reads, journal file downloads and snapshots.

Ported from the journal mode of singer-io/tap-hubspot, whose client was tested
against live portals. Every error it raises is redacted, and raised outside the
`except` that caught the original, so no traceback carries a presigned URL or a
credential through a chained exception.
"""
import datetime
import json
import re
import urllib.parse

import requests

from tap_hubspot_v2.http_util import (BASE_URL, TOKEN_URL, Redactor, RetryableError, call_redacted, is_digits,
                                      is_retryable_status, refresh_at, retry_after_seconds, retrying, timed_request,
                                      token_body)

JOURNAL_API_VERSION = "2026-09"
# Only this beta reports a subscription's status and accepts the list
# membership, GDPR and bulk snapshot features.
SUBSCRIPTIONS_API_VERSION = "2027-03-beta"
SNAPSHOTS_API_VERSION = "2027-03-beta"
JOURNAL_URL = "{}/webhooks-journal/journal/{}".format(BASE_URL, JOURNAL_API_VERSION)
SUBSCRIPTIONS_URL = "{}/webhooks-journal/subscriptions/{}".format(BASE_URL, SUBSCRIPTIONS_API_VERSION)
SNAPSHOTS_URL = "{}/webhooks-journal/snapshots/{}".format(BASE_URL, SNAPSHOTS_API_VERSION)
# Snapshot status is served by the journal service, not the snapshots service.
SNAPSHOT_STATUS_URL = JOURNAL_URL + "/status"
SCOPES = " ".join([
    "developer.webhooks_journal.read",
    "developer.webhooks_journal.subscriptions.read",
    "developer.webhooks_journal.subscriptions.write",
    "developer.webhooks_journal.snapshots.read",
    "developer.webhooks_journal.snapshots.write",
])

MAX_ENTRIES_PER_BATCH = 100
MAX_SNAPSHOTS_PER_REQUEST = 200
BULK_DAILY_LIMIT_SUBCATEGORY = "BULK_SNAPSHOT_DAILY_LIMIT_EXCEEDED"
# A portal or app that bulk snapshots aren't enabled for is refused with HTTP 400 and this subCategory.
BULK_NOT_ENABLED_SUBCATEGORY = "BULK_SNAPSHOT_NOT_ENABLED"
# The prefix of every subCategory the snapshots service itself returns.
SNAPSHOT_ERROR_TYPE = "WebhooksJournalSnapshotErrorType."

# Journal files are presigned Amazon S3 URLs, virtual-hosted or path style,
# global or regional.
JOURNAL_FILE_HOST_PATTERN = re.compile(
    r"(?:[a-z0-9][a-z0-9.-]*\.)?s3(?:\.dualstack)?(?:[.-][a-z]{2}(?:-[a-z]+)+-[0-9]+)?\.amazonaws\.com")
# Journal files hold a few megabytes of events. The cap, on the bytes read off
# the connection and on the decoded bytes alike, only stops a runaway download.
MAX_JOURNAL_FILE_BYTES = 64 * 1024 * 1024
JOURNAL_FILE_CHUNK_BYTES = 1024 * 1024

# The journal issues offsets and snapshot status ids as UUIDs.
UUID_PATTERN = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
OBJECT_TYPE_ID_PATTERN = re.compile(r"[0-9]+-[0-9]+")


class JournalFile(dict):
    """A downloaded journal file's JSON, with the size of the body it was decoded from."""

    def __init__(self, body, byte_length):
        super().__init__(body)
        self.byte_length = byte_length


class JournalError(Exception):
    pass


class JournalUnavailableError(JournalError):
    """The client credentials token could not be obtained."""


class OffsetExpiredError(JournalError):
    """The stored offset has aged out of the journal's retention."""


class RetryableJournalError(JournalError, RetryableError):
    pass


class ClientError(JournalError):
    """HTTP 4xx other than a retryable 429: the request itself was refused."""

    def __init__(self, message, status_code=None, sub_category=None):
        super().__init__(message)
        self.status_code = status_code
        self.sub_category = sub_category


class MissingScopeError(ClientError):
    """The app may not subscribe to an object type it can't read on the portal."""


class BulkDailyLimitError(ClientError):
    """The bulk snapshot daily limit is reached. Retrying only spends requests."""


def is_bulk_gate(exc):
    """
    Whether a refused bulk snapshot request means bulk snapshots aren't
    available to the app on the portal at all: the service says they aren't
    enabled, or a 401, 403 or 404 came from before the service (a bad token,
    or a scope the client credentials lack). Any other refusal, such as a
    missing scope for one object type, is about that request alone.
    """
    sub_category = exc.sub_category or ""
    if sub_category.endswith(BULK_NOT_ENABLED_SUBCATEGORY):
        return True
    return exc.status_code in (401, 403, 404) and not sub_category.startswith(SNAPSHOT_ERROR_TYPE)


def is_object_type_id(value):
    return isinstance(value, str) and OBJECT_TYPE_ID_PATTERN.fullmatch(value) is not None


def is_uuid(value):
    return isinstance(value, str) and UUID_PATTERN.fullmatch(value) is not None


is_offset = is_uuid


def _path_segment(value):
    return urllib.parse.quote(str(value), safe="")


def is_journal_file_url(url):
    if not isinstance(url, str):
        return False
    try:
        parsed = urllib.parse.urlsplit(url)
        port = parsed.port
    except ValueError:
        return False
    return (parsed.scheme == "https" and port in (None, 443)
            and parsed.username is None and parsed.password is None
            and parsed.hostname is not None
            and JOURNAL_FILE_HOST_PATTERN.fullmatch(parsed.hostname) is not None)


def _json_body(response):
    try:
        return response.json()
    except (ValueError, RecursionError):
        return None


def _sub_category(response):
    body = _json_body(response)
    if isinstance(body, dict) and isinstance(body.get("subCategory"), str):
        return body["subCategory"]
    return None


def _wire_bytes(response):
    """Bytes read off the connection so far, before any content decoding."""
    tell = getattr(response.raw, "tell", None)
    read = tell() if callable(tell) else 0
    return read if isinstance(read, int) else 0


class JournalClient:  # pylint: disable=too-many-public-methods
    """
    The journal, subscription and snapshot APIs authenticate as the app with a
    client credentials token, separate from the install token used for CRM reads.
    """

    def __init__(self, client_id, client_secret, portal_id, timeout, redactor=None, now=None):
        self.client_id = client_id
        self.client_secret = client_secret
        self.portal_id = int(portal_id)
        self.timeout = timeout
        self.session = requests.Session()
        self._access_token = None
        self._token_expires = None
        # Shared with the install token, so either client's errors are redacted of both clients' secrets.
        self.redact = redactor or Redactor()
        self.redact.add(client_secret)
        self._now = now or (lambda: datetime.datetime.now(datetime.timezone.utc))

    def _call(self, description, send, *args, **kwargs):
        return call_redacted(description, self.redact, RetryableJournalError, send, *args, **kwargs)

    def _timed(self, endpoint, description, send, *args, **kwargs):
        return timed_request(endpoint, description, self.redact, RetryableJournalError, send, *args, **kwargs)

    def _raise_for_redirect(self, response, description):
        # Redirects are never followed: one could send the token or the download elsewhere.
        if 300 <= response.status_code < 400:
            raise JournalError(self.redact("{} was redirected (HTTP {})".format(
                description, response.status_code)))

    def _raise_for_retryable(self, response, description, read_body=True):
        """read_body=False for a streamed download, whose body is never read for a status."""
        if response.status_code == 429 and read_body:
            sub_category = _sub_category(response)
            if sub_category and sub_category.endswith(BULK_DAILY_LIMIT_SUBCATEGORY):
                raise BulkDailyLimitError(self.redact("{} failed: HTTP 429 {}".format(
                    description, response.text)), 429, sub_category)
        if is_retryable_status(response.status_code):
            raise RetryableJournalError(self.redact("{} returned HTTP {}".format(
                description, response.status_code)), retry_after_seconds(response))

    def _error(self, description, response):
        message = self.redact("{} failed: HTTP {} {}".format(description, response.status_code, response.text))
        if 400 <= response.status_code < 500:
            sub_category = _sub_category(response)
            if response.status_code == 400 and sub_category and sub_category.endswith("MISSING_SCOPE"):
                return MissingScopeError(message, response.status_code, sub_category)
            return ClientError(message, response.status_code, sub_category)
        return JournalError(message)

    def _body(self, response, description):
        body = _json_body(response)
        if not isinstance(body, dict):
            raise JournalError(self.redact("{} returned a body that is not a JSON object".format(description)))
        return body

    @retrying(RetryableJournalError)
    def _request_token(self):
        description = "Client credentials token request"
        response = self._timed("oauth_token", description, self.session.post, TOKEN_URL, data={
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "scope": SCOPES,
        }, timeout=self.timeout, allow_redirects=False)
        self._raise_for_retryable(response, description)
        return response

    def _token(self):
        if self._access_token and self._now() < self._token_expires:
            return self._access_token
        failure = None
        body = None
        try:
            body = token_body(self._request_token())
        except (RetryableJournalError, ValueError) as exc:
            failure = str(exc)
        if failure is not None:
            raise JournalUnavailableError(self.redact(
                "Could not get a Webhooks Journal client credentials token: {}".format(failure)))
        self._access_token = body["access_token"]
        self.redact.add(self._access_token)
        self._token_expires = refresh_at(self._now(), body["expires_in"])
        return self._access_token

    def check_available(self):
        self._token()

    def _send(self, method, url, endpoint, **kwargs):
        description = "{} {}".format(method, url)
        headers = {"Authorization": "Bearer {}".format(self._token())}
        response = self._timed(endpoint, description, self.session.request, method, url, headers=headers,
                               timeout=self.timeout, allow_redirects=False, **kwargs)
        self._raise_for_redirect(response, description)
        self._raise_for_retryable(response, description)
        return response

    # Subscriptions

    @retrying(RetryableJournalError)
    def write_subscription(self, body, description):
        """Create or replace the subscription the body describes and return it as written."""
        response = self._send("POST", SUBSCRIPTIONS_URL, "subscriptions", json=body)
        if response.status_code not in (200, 201):
            raise self._error(description, response)
        subscription = self._body(response, description)
        if not is_digits(subscription.get("id")):
            raise JournalError(self.redact("{} returned no usable id: {}".format(description, response.text)))
        return subscription

    @retrying(RetryableJournalError)
    def get_subscription(self, subscription_id):
        """The subscription, or None when it doesn't exist."""
        description = "Reading subscription {}".format(subscription_id)
        response = self._send("GET", "{}/{}".format(SUBSCRIPTIONS_URL, _path_segment(subscription_id)), "subscription")
        if response.status_code == 404:
            return None
        if response.status_code != 200:
            raise self._error(description, response)
        return self._body(response, description)

    @retrying(RetryableJournalError)
    def delete_subscription(self, subscription_id):
        """Delete the subscription. One that is already gone counts as deleted."""
        if not is_digits(subscription_id):
            raise ValueError("A subscription id is digits, not {!r}".format(subscription_id))
        description = "Deleting subscription {}".format(subscription_id)
        response = self._send("DELETE", "{}/{}".format(SUBSCRIPTIONS_URL, subscription_id), "subscription_delete")
        if response.status_code not in (200, 204, 404):
            raise self._error(description, response)

    # Journal

    @retrying(RetryableJournalError)
    def latest_offset(self):
        """The offset of the newest entry for this portal, or None when the journal is empty."""
        description = "Reading the latest journal offset"
        response = self._send("GET", JOURNAL_URL + "/latest", "journal_latest",
                              params={"installPortalId": self.portal_id})
        if response.status_code == 204:
            return None
        if response.status_code != 200:
            raise self._error(description, response)
        body = self._body(response, description)
        if not is_offset(body.get("currentOffset")):
            raise JournalError("{} returned no usable currentOffset".format(description))
        return body["currentOffset"]

    @retrying(RetryableJournalError)
    def entries_after(self, offset, count=MAX_ENTRIES_PER_BATCH):
        """Up to `count` entries after `offset`, or the earliest entries when `offset` is None."""
        if offset is None:
            url = "{}/batch/earliest/{}".format(JOURNAL_URL, int(count))
        else:
            url = "{}/batch/{}/next/{}".format(JOURNAL_URL, _path_segment(offset), int(count))
        description = "Reading the journal"
        response = self._send("GET", url, "journal_batch", params={"installPortalId": self.portal_id})
        # Whatever the 404 says, the offset can't be read from.
        if response.status_code == 404 and offset is not None:
            raise OffsetExpiredError(self.redact("Journal offset {} is no longer in the journal".format(offset)))
        if response.status_code != 200:
            raise self._error(description, response)
        body = self._body(response, description)
        # A failed entry can't be skipped without losing its events, so retry the page.
        if body.get("errors"):
            raise RetryableJournalError(self.redact("{} returned errors: {}".format(description, body["errors"])))
        entries = body.get("results", [])
        if not isinstance(entries, list) or not all(
                isinstance(entry, dict) and "url" in entry and "currentOffset" in entry for entry in entries):
            raise JournalError("{} returned entries without a url and currentOffset".format(description))
        if not entries and offset is not None:
            self._check_nothing_after(offset)
        return entries

    def _check_nothing_after(self, offset):
        """
        Batch next was observed to answer an aged-out offset with the same empty
        page as being caught up, so ask the single next endpoint, which tells them apart.
        """
        description = "Reading the journal entry after the stored offset"
        url = "{}/offset/{}/next".format(JOURNAL_URL, _path_segment(offset))
        response = self._send("GET", url, "journal_next", params={"installPortalId": self.portal_id})
        if response.status_code == 404:
            raise OffsetExpiredError(self.redact("Journal offset {} is no longer in the journal".format(offset)))
        if response.status_code == 200:
            raise RetryableJournalError("The journal returned no entries after the stored offset, but has one")
        if response.status_code != 204:
            raise self._error(description, response)

    @retrying(RetryableJournalError)
    def download_entry(self, url):
        """The journal file at a presigned URL, fetched without the app's token."""
        description = "Journal file download from {}".format(url)
        if not is_journal_file_url(url):
            raise JournalError(self.redact("{} refused: not an https URL on the journal file host".format(
                description)))
        response = self._timed("journal_file", description, self.session.get, url, timeout=self.timeout,
                               allow_redirects=False, stream=True)
        try:
            return self._read_journal_file(response, description)
        finally:
            response.close()

    def _read_journal_file(self, response, description):
        self._raise_for_redirect(response, description)
        self._raise_for_retryable(response, description, read_body=False)
        # The body of a failed download can echo the signature, so it is left out.
        if response.status_code != 200:
            raise JournalError(self.redact("{} failed: HTTP {}".format(description, response.status_code)))
        too_large = JournalError(self.redact("{} is larger than {} bytes".format(
            description, MAX_JOURNAL_FILE_BYTES)))
        length = response.headers.get("Content-Length")
        if is_digits(length) and int(length) > MAX_JOURNAL_FILE_BYTES:
            raise too_large
        content = bytearray()
        chunks = response.iter_content(chunk_size=JOURNAL_FILE_CHUNK_BYTES)
        while True:
            # next(chunks, None) through _call, so a connection error mid-file is redacted too.
            chunk = self._call(description, next, chunks, None)
            if chunk is None:
                break
            content.extend(chunk)
            if len(content) > MAX_JOURNAL_FILE_BYTES or _wire_bytes(response) > MAX_JOURNAL_FILE_BYTES:
                raise too_large
        try:
            body = json.loads(bytes(content))
        except (ValueError, RecursionError):
            body = None
        if not isinstance(body, dict):
            raise JournalError(self.redact("{} is not a JSON object".format(description)))
        return JournalFile(body, len(content))

    # Snapshots

    @retrying(RetryableJournalError)
    def request_object_snapshots(self, objects):
        """
        Ask for a snapshot of each (object type id, object id), at most 200.
        Empty properties asks for every property the app may read. Returns the
        response's snapshotResponses.
        """
        if len(objects) > MAX_SNAPSHOTS_PER_REQUEST:
            raise ValueError("At most {} snapshots per request".format(MAX_SNAPSHOTS_PER_REQUEST))
        description = "Requesting {} object snapshots".format(len(objects))
        body = {"snapshotRequests": [
            {"portalId": self.portal_id, "objectId": int(object_id), "objectTypeId": object_type_id,
             "properties": []}
            for object_type_id, object_id in objects]}
        response = self._send("POST", SNAPSHOTS_URL + "/crm", "snapshots", json=body)
        if response.status_code not in (200, 201, 202):
            raise self._error(description, response)
        responses = self._body(response, description).get("snapshotResponses")
        return responses if isinstance(responses, list) else []

    @retrying(RetryableJournalError)
    def request_bulk_snapshot(self, object_type_id, updated_after=None, property_names=()):
        """
        Start a bulk export of every object of the type, or of those updated
        after `updated_after` when given, and return its status id. Without
        `property_names` the export leaves out hidden properties. Raises
        BulkDailyLimitError, which is never retried, when today's requests for
        the type are used up.
        """
        description = "Requesting a bulk snapshot of {}".format(object_type_id)
        body = {"installPortalId": self.portal_id, "objectTypeId": object_type_id,
                "propertyNameFilter": sorted(property_names)}
        if updated_after is not None:
            body["updatedAfter"] = updated_after.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        response = self._send("POST", SNAPSHOTS_URL + "/crm-bulk", "snapshots_bulk", json=body)
        if response.status_code not in (200, 201, 202):
            raise self._error(description, response)
        status_id = self._body(response, description).get("id")
        if not is_uuid(status_id):
            raise JournalError(self.redact("{} returned no usable id: {}".format(description, response.text)))
        return status_id

    @retrying(RetryableJournalError)
    def snapshot_status(self, status_id):
        """
        The snapshot's status record, or None while it doesn't exist yet: status
        records are created asynchronously, so a 404 right after a request is expected.
        """
        description = "Reading snapshot status {}".format(status_id)
        response = self._send("GET", "{}/{}".format(SNAPSHOT_STATUS_URL, _path_segment(status_id)), "snapshot_status")
        if response.status_code == 404:
            return None
        if response.status_code != 200:
            raise self._error(description, response)
        return self._body(response, description)
