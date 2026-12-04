"""The shared retry policy, redaction and metrics, and the CRM client, against a fake HTTP layer."""
import datetime
import io
import json
from unittest.mock import MagicMock, patch

import pytest
import requests
import urllib3

from tap_hubspot_v2 import http_util
from tap_hubspot_v2.auth import AuthError, InstallAuth
from tap_hubspot_v2.crm_client import CrmAccessError, CrmClient, CrmError, metrics_endpoint
from tap_hubspot_v2.journal_client import JournalClient, RetryableJournalError
from tap_hubspot_v2.output import Emitter, RunSummary

from tests.fakes import FakeClock, response, utc


class FakeAdapter(requests.adapters.BaseAdapter):
    """Answers a real requests.Session from a queue of (status, body, headers) or exceptions."""

    def __init__(self, answers):
        super().__init__()
        self.answers = list(answers)
        self.requests = []

    def send(self, request, **kwargs):  # pylint: disable=arguments-differ
        self.requests.append(request)
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        status, body, headers = answer
        raw = urllib3.HTTPResponse(body=io.BytesIO(json.dumps(body).encode()), status=status,
                                   headers=headers or {}, preload_content=False)
        return requests.adapters.HTTPAdapter().build_response(request, raw)

    def close(self):
        pass


def fake_session(*answers):
    adapter = FakeAdapter(answers)
    session = requests.Session()
    session.mount("https://", adapter)
    return session, adapter


@pytest.fixture(name="sleeps")
def fixture_sleeps():
    with patch("time.sleep") as sleep:
        yield sleep


def waits(sleep):
    return [c.args[0] for c in sleep.call_args_list]


def install_auth(answers, clock=None):
    session, adapter = fake_session(*answers)
    clock = clock or FakeClock()
    return InstallAuth("id", "client-secret", "refresh-1", 30, session=session, now=clock.now), adapter


def token(access, refresh=None, hub_id=1, expires_in=1800):
    body = {"access_token": access, "expires_in": expires_in, "hub_id": hub_id}
    if refresh:
        body["refresh_token"] = refresh
    return 200, body, None


# Retry-After and the shared policy

def test_retry_after_reads_seconds_and_http_dates_and_is_capped():
    now = utc(2026, 12, 3, 12, 0, 0)
    assert http_util.retry_after_seconds(response(429, headers={"Retry-After": "7"})) == 7
    assert http_util.retry_after_seconds(
        response(503, headers={"Retry-After": "Thu, 03 Dec 2026 12:00:30 GMT"}), now=lambda: now) == 30
    assert http_util.retry_after_seconds(
        response(503, headers={"Retry-After": "Thu, 03 Dec 2026 11:00:00 GMT"}), now=lambda: now) == 0
    assert http_util.retry_after_seconds(response(429, headers={"Retry-After": "86400"})) == (
        http_util.MAX_RETRY_SECONDS)
    assert http_util.retry_after_seconds(response(429, headers={"Retry-After": "soon"})) is None
    assert http_util.retry_after_seconds(response(429)) is None


def test_waits_double_from_five_seconds_unless_the_server_says_when(sleeps):
    calls = []

    @http_util.retrying(http_util.RetryableError)
    def flaky():
        calls.append(1)
        if len(calls) == 3:
            raise http_util.RetryableError("429", retry_after=2)
        if len(calls) < http_util.MAX_TRIES:
            raise http_util.RetryableError("503")
        return "ok"

    assert flaky() == "ok"
    assert waits(sleeps) == [5, 10, 2, 40]


def test_refresh_margin_is_at_most_half_the_token_lifetime():
    now = utc(2026, 12, 3)
    assert http_util.refresh_at(now, 1800) == now + datetime.timedelta(minutes=25)
    assert http_util.refresh_at(now, 120) == now + datetime.timedelta(minutes=1)


def test_token_body_refuses_unusable_responses():
    for resp in (response(400, text="no"), response(200, {"access_token": "", "expires_in": 60}),
                 response(200, {"access_token": "t", "expires_in": True}),
                 response(200, {"access_token": "t", "expires_in": 0}), response(200, ["x"])):
        with pytest.raises(ValueError):
            http_util.token_body(resp)
    assert http_util.token_body(response(200, {"access_token": "t", "expires_in": 60}))["access_token"] == "t"


def test_redact_replaces_a_secret_containing_another_whole():
    assert http_util.redact("abcdef", ["abc", "abcdef"]) == http_util.REDACTED


TOKEN = "CJabcdefg-0123456789-hijklmnop"


def test_redact_replaces_a_seven_character_token_prefix():
    body = '{"message":"The token CJabcde does not grant forms access","token":"CJabcdefg."}'
    redacted = http_util.redact(body, [TOKEN])
    assert "CJabcd" not in redacted
    assert redacted.count(http_util.REDACTED) == 2 and "does not grant forms access" in redacted


def test_redact_leaves_a_five_character_prefix_and_unrelated_words_alone():
    body = "CJabc is short, and CJabxyz, forms, workflows and xCJabcdef are not prefixes"
    assert http_util.redact(body, [TOKEN]) == body


def test_redact_skips_prefixes_of_short_secrets():
    assert http_util.redact("client-s is not redacted", ["client-secret"]) == "client-s is not redacted"


# Install token

def test_install_token_never_asks_token_info_when_the_refresh_has_hub_id():
    auth, adapter = install_auth([token("t1", hub_id=777)])
    assert auth.portal_id() == 777
    assert [r.url for r in adapter.requests] == [http_util.TOKEN_URL]


def test_install_refresh_honours_retry_after(sleeps):
    auth, _ = install_auth([(429, {}, {"Retry-After": "3"}), (502, {}, None), token("t1")])
    assert auth.access_token() == "t1"
    assert waits(sleeps) == [3, 10]


def test_redaction_remembers_rotated_refresh_tokens_and_replaced_access_tokens():
    clock = FakeClock()
    auth, _ = install_auth([token("access-1", refresh="refresh-2"), token("access-2", refresh="refresh-3")],
                           clock)
    auth.access_token()
    clock.advance(1800)
    auth.access_token()
    message = auth.redact("refresh-1 refresh-2 refresh-3 access-1 access-2 client-secret")
    for secret in ("refresh-1", "refresh-2", "refresh-3", "access-1", "access-2", "client-secret"):
        assert secret not in message


def test_install_refresh_connection_error_is_redacted_and_unchained(sleeps):
    failures = [requests.exceptions.ConnectionError("refresh-1 Bearer abc.def")] * http_util.MAX_TRIES
    auth, _ = install_auth(failures)
    with pytest.raises(AuthError) as raised:
        auth.access_token()
    assert "refresh-1" not in str(raised.value) and "abc.def" not in str(raised.value)
    assert raised.value.__context__ is None
    assert len(waits(sleeps)) == http_util.MAX_TRIES - 1


def test_journal_and_install_token_share_one_redactor():
    auth, _ = install_auth([token("access-1")])
    auth.access_token()
    journal = JournalClient("id", "journal-secret", 1, 30, redactor=auth.redact)
    assert "access-1" not in journal.redact("access-1")
    assert "journal-secret" not in auth.redact("journal-secret")


# CRM

def crm_with(*answers):
    auth = MagicMock()
    auth.access_token.return_value = "install-token"
    auth.redact = http_util.Redactor("install-token")
    session, adapter = fake_session(*answers)
    return CrmClient(auth, 30, session=session), adapter


def test_crm_paginate_follows_after_cursors():
    crm, adapter = crm_with((200, {"results": [{"id": "1"}], "paging": {"next": {"after": "c2"}}}, None),
                            (200, {"results": [{"id": "2"}]}, None))
    assert [r["id"] for r in crm.paginate("/crm/v3/owners", {"limit": 100})] == ["1", "2"]
    assert "after" not in adapter.requests[0].url
    assert "after=c2" in adapter.requests[1].url and "limit=100" in adapter.requests[1].url
    assert adapter.requests[0].headers["Authorization"] == "Bearer install-token"


def test_crm_retries_429_and_5xx_honouring_retry_after(sleeps):
    crm, _ = crm_with((429, {}, {"Retry-After": "4"}), (500, {}, None), (200, {"results": []}, None))
    assert crm.get("/crm/v3/owners") == {"results": []}
    assert waits(sleeps) == [4, 10]


def test_crm_gives_up_as_a_crm_error_after_the_last_try(sleeps):
    crm, adapter = crm_with(*[(503, {}, None)] * http_util.MAX_TRIES)
    with pytest.raises(CrmError) as raised:
        crm.get("/crm/v3/owners")
    assert raised.value.status_code == 503
    assert len(adapter.requests) == http_util.MAX_TRIES
    assert len(waits(sleeps)) == http_util.MAX_TRIES - 1


def test_crm_connection_errors_are_wrapped_redacted_and_unchained(sleeps):
    error = requests.exceptions.ConnectionError(
        "https://api.hubapi.com/crm/v3/owners?token=abc failed with install-token")
    crm, _ = crm_with(*[error] * http_util.MAX_TRIES)
    with pytest.raises(CrmError) as raised:
        crm.get("/crm/v3/owners")
    assert "install-token" not in str(raised.value) and "token=abc" not in str(raised.value)
    assert raised.value.__context__ is None and raised.value.__cause__ is None
    assert not isinstance(raised.value, requests.exceptions.RequestException)


def test_crm_refused_reads_are_redacted():
    crm, _ = crm_with((403, {"message": "install-token lacks scope"}, None))
    with pytest.raises(CrmAccessError) as raised:
        crm.get("/crm/v3/owners")
    assert "install-token" not in str(raised.value)


def test_crm_refused_reads_redact_a_token_prefix_from_the_body():
    crm, _ = crm_with((403, {"message": "The token install-tok is not allowed"}, None))
    crm.auth.redact = http_util.Redactor("install-token-0123456789")
    with pytest.raises(CrmAccessError) as raised:
        crm.get("/forms/v2/forms")
    assert "install-tok" not in str(raised.value) and http_util.REDACTED in str(raised.value)


def test_crm_metrics_endpoint_leaves_ids_out():
    assert metrics_endpoint("/crm/v4/objects/0-1/123/associations/0-2") == (
        "/crm/v4/objects/{id}/{id}/associations/{id}")
    assert metrics_endpoint("/crm/v3/properties/contacts") == "/crm/v3/properties/contacts"


# Metrics

def test_http_requests_are_timed_with_endpoint_and_status():
    crm, _ = crm_with((200, {"results": []}, None))
    with patch("singer.metrics.log") as log:
        crm.get("/crm/v3/objects/0-1/5")
    point = log.call_args.args[1]
    assert (point.metric_type, point.metric) == ("timer", "http_request_duration")
    assert point.tags == {"endpoint": "/crm/v3/objects/{id}/{id}", "http_status_code": 200, "status": "succeeded"}


def test_emitter_counts_records_per_stream_in_metrics():
    emitter = Emitter(RunSummary(), write=lambda message: None)
    with patch("singer.metrics.log") as log:
        emitter.record("contacts", {"id": "1"})
        emitter.record("contacts", {"id": "2"})
        emitter.record("deals", {"id": "3"})
        emitter.close()
    counts = {call.args[1].tags["endpoint"]: call.args[1].value for call in log.call_args_list}
    assert counts == {"contacts": 2, "deals": 1}


# Journal

def test_journal_429_honours_retry_after(sleeps):
    journal = JournalClient("id", "secret", 1, 30)
    journal.session = MagicMock()
    journal.session.post.return_value = response(200, {"access_token": "cc", "expires_in": 1800})
    journal.session.request.side_effect = [response(429, headers={"Retry-After": "6"}), response(204)]
    assert journal.latest_offset() is None
    assert waits(sleeps) == [6]


def test_a_rate_limited_download_body_is_never_read(sleeps):
    journal = JournalClient("id", "secret", 1, 30)
    journal.session = MagicMock()
    limited = response(429)
    journal.session.get.return_value = limited
    with pytest.raises(RetryableJournalError):
        journal.download_entry("https://bucket.s3.amazonaws.com/f.json")
    limited.json.assert_not_called()
    limited.iter_content.assert_not_called()
    assert len(waits(sleeps)) == http_util.MAX_TRIES - 1
