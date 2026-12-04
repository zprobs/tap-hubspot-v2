"""The journal HTTP client: token, paths, versions, downloads, snapshots and redaction."""
import datetime
import json
import logging
from unittest.mock import MagicMock, patch

import pytest
import requests

from tap_hubspot_v2 import http_util
from tap_hubspot_v2 import journal_client as jc

from tests.fakes import off, response, status_id


@pytest.fixture(autouse=True)
def no_sleep():
    with patch("time.sleep"):
        yield


def client():
    c = jc.JournalClient("client-id", "secret", "123", 30)
    c.session = MagicMock()
    c.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
    return c


def test_token_requests_every_journal_scope_and_is_reused():
    c = client()
    c.session.request.return_value = response(204)
    c.latest_offset()
    c.latest_offset()
    assert c.session.post.call_count == 1
    data = c.session.post.call_args.kwargs["data"]
    assert data["grant_type"] == "client_credentials"
    assert set(data["scope"].split()) == {
        "developer.webhooks_journal.read", "developer.webhooks_journal.subscriptions.read",
        "developer.webhooks_journal.subscriptions.write", "developer.webhooks_journal.snapshots.read",
        "developer.webhooks_journal.snapshots.write"}
    assert c.session.request.call_args.kwargs["headers"] == {"Authorization": "Bearer cc-token"}


def test_failed_token_is_unavailable_and_redacted():
    c = client()
    c.session.post.return_value = response(400, text="bad secret: secret")
    with pytest.raises(jc.JournalUnavailableError) as raised:
        c.check_available()
    assert "secret:" not in str(raised.value).replace("bad secret", "")
    assert http_util.REDACTED in str(raised.value)


def test_journal_reads_use_2026_09_and_subscriptions_2027_03_beta():
    assert jc.JOURNAL_URL.endswith("/webhooks-journal/journal/2026-09")
    assert jc.SUBSCRIPTIONS_URL.endswith("/webhooks-journal/subscriptions/2027-03-beta")
    assert jc.SNAPSHOTS_URL.endswith("/webhooks-journal/snapshots/2027-03-beta")


def test_batch_next_reads_for_the_portal():
    c = client()
    entries = [{"url": "u", "currentOffset": off("o2")}]
    c.session.request.return_value = response(200, {"results": entries})
    assert c.entries_after(off("o1"), 20) == entries
    args, kwargs = c.session.request.call_args
    assert args == ("GET", jc.JOURNAL_URL + "/batch/{}/next/20".format(off("o1")))
    assert kwargs["params"] == {"installPortalId": 123}
    assert kwargs["allow_redirects"] is False


def test_not_found_after_an_offset_means_it_expired():
    c = client()
    c.session.request.return_value = response(404, {"category": "OBJECT_NOT_FOUND"})
    with pytest.raises(jc.OffsetExpiredError):
        c.entries_after(off("o1"))
    assert c.session.request.call_count == 1


def test_empty_page_is_probed_with_single_next_404_is_expired():
    c = client()
    c.session.request.side_effect = [response(200, {"results": []}), response(404)]
    with pytest.raises(jc.OffsetExpiredError):
        c.entries_after(off("o1"))
    assert c.session.request.call_args.args[1] == jc.JOURNAL_URL + "/offset/{}/next".format(off("o1"))


def test_empty_page_is_probed_with_single_next_204_is_caught_up():
    c = client()
    c.session.request.side_effect = [response(200, {"results": []}), response(204)]
    assert c.entries_after(off("o1")) == []


def test_page_with_failed_entries_is_retried_not_skipped():
    c = client()
    good = [{"url": "u1", "currentOffset": off("o1")}]
    c.session.request.side_effect = [response(200, {"results": [], "errors": [{"x": 1}]}),
                                     response(200, {"results": good})]
    assert c.entries_after(off("o0")) == good


def test_server_errors_are_retried():
    c = client()
    c.session.request.side_effect = [response(503), response(200, {"currentOffset": off("o1")})]
    assert c.latest_offset() == off("o1")


class ListHandler(logging.Handler):
    def __init__(self):
        super().__init__()
        self.messages = []

    def emit(self, record):
        self.messages.append(record.getMessage())


def test_a_retry_is_logged_once():
    # Not caplog: singer's metrics reconfigure the root logger, which drops caplog's handler.
    handler = ListHandler()
    logging.getLogger("backoff").addHandler(handler)
    try:
        c = client()
        c.session.request.side_effect = [response(503), response(200, {"currentOffset": off("o1")})]
        c.latest_offset()
    finally:
        logging.getLogger("backoff").removeHandler(handler)
    assert len([m for m in handler.messages if m.startswith("Backing off")]) == 1


def test_latest_of_an_empty_journal_is_none():
    c = client()
    c.session.request.return_value = response(204)
    assert c.latest_offset() is None


def test_missing_scope_on_a_subscription_write_is_its_own_error():
    c = client()
    c.session.request.return_value = response(400, {"subCategory": "WebhooksJournalErrorType.MISSING_SCOPE"})
    with pytest.raises(jc.MissingScopeError):
        c.write_subscription({"subscriptionType": "OBJECT"}, "write")


def test_gate_refusal_is_a_client_error_with_its_status():
    c = client()
    c.session.request.return_value = response(403, {"subCategory": "FEATURE_NOT_ENABLED"}, text="gated")
    with pytest.raises(jc.ClientError) as raised:
        c.write_subscription({"subscriptionType": "LIST_MEMBERSHIP"}, "write")
    assert raised.value.status_code == 403


def test_subscription_read_404_is_none():
    c = client()
    c.session.request.return_value = response(404)
    assert c.get_subscription(5) is None


@pytest.mark.parametrize("status", [200, 204, 404])
def test_subscription_delete_succeeds_on_200_204_and_404(status):
    c = client()
    c.session.request.return_value = response(status)
    c.delete_subscription("77")
    args = c.session.request.call_args[0]
    assert args[0] == "DELETE" and args[1] == jc.SUBSCRIPTIONS_URL + "/77"


def test_subscription_delete_refusal_is_a_client_error():
    c = client()
    c.session.request.return_value = response(403, {"subCategory": "FEATURE_NOT_ENABLED"}, text="gated")
    with pytest.raises(jc.ClientError) as raised:
        c.delete_subscription(77)
    assert raised.value.status_code == 403 and c.session.request.call_count == 1


def test_subscription_delete_is_retried_on_server_errors():
    c = client()
    c.session.request.side_effect = [response(503), response(204)]
    c.delete_subscription(77)
    assert c.session.request.call_count == 2


@pytest.mark.parametrize("subscription_id", ["../x", "", None, "7/8"])
def test_subscription_delete_refuses_a_non_numeric_id(subscription_id):
    c = client()
    with pytest.raises(ValueError):
        c.delete_subscription(subscription_id)
    c.session.request.assert_not_called()


def test_bulk_daily_limit_is_never_retried():
    c = client()
    c.session.request.return_value = response(
        429, {"subCategory": "WebhooksJournalErrorType.BULK_SNAPSHOT_DAILY_LIMIT_EXCEEDED"})
    with pytest.raises(jc.BulkDailyLimitError):
        c.request_bulk_snapshot("0-1")
    assert c.session.request.call_count == 1


def test_bulk_snapshot_body_and_id():
    c = client()
    c.session.request.return_value = response(202, {"id": status_id("b"), "objectTypeId": "0-1"})
    assert c.request_bulk_snapshot("0-1") == status_id("b")
    args, kwargs = c.session.request.call_args
    assert args == ("POST", jc.SNAPSHOTS_URL + "/crm-bulk")
    assert kwargs["json"] == {"installPortalId": 123, "objectTypeId": "0-1", "propertyNameFilter": []}


def test_object_snapshot_body():
    c = client()
    c.session.request.return_value = response(200, {"snapshotResponses": [{"snapshotStatusId": status_id("x")}]})
    assert c.request_object_snapshots([("0-1", "5")]) == [{"snapshotStatusId": status_id("x")}]
    args, kwargs = c.session.request.call_args
    assert args == ("POST", jc.SNAPSHOTS_URL + "/crm")
    assert kwargs["json"] == {"snapshotRequests": [
        {"portalId": 123, "objectId": 5, "objectTypeId": "0-1", "properties": []}]}


def test_object_snapshots_are_capped_at_200():
    with pytest.raises(ValueError):
        client().request_object_snapshots([("0-1", str(i)) for i in range(201)])


def test_snapshot_status_404_is_not_yet_available():
    c = client()
    c.session.request.return_value = response(404)
    assert c.snapshot_status(status_id("b")) is None
    assert c.session.request.call_args.args[1] == jc.SNAPSHOT_STATUS_URL + "/" + status_id("b")


def stream_response(chunks, status=200, headers=None):
    resp = response(status, headers=headers or {})
    resp.iter_content.return_value = iter(chunks)
    resp.raw.tell.return_value = 0
    return resp


def test_download_reads_a_presigned_s3_file_without_the_token():
    c = client()
    body = {"offset": off("o1"), "journalEvents": [], "publishedAt": "x"}
    c.session.get.return_value = stream_response([json.dumps(body).encode()])
    url = "https://bucket.s3.us-east-1.amazonaws.com/f.json?X-Amz-Signature=abc"
    downloaded = c.download_entry(url)
    assert downloaded == body
    # The batch byte cap is measured by this, not by serializing the events again.
    assert downloaded.byte_length == len(json.dumps(body).encode())
    assert "headers" not in c.session.get.call_args.kwargs


@pytest.mark.parametrize("url", ["http://bucket.s3.amazonaws.com/f", "https://evil.example.com/f",
                                 "https://user:pw@bucket.s3.amazonaws.com/f", "https://bucket.s3.amazonaws.com:8443/f"])
def test_download_refuses_urls_off_the_journal_file_host(url):
    with pytest.raises(jc.JournalError):
        client().download_entry(url)


def test_download_over_the_cap_is_refused():
    c = client()
    c.session.get.return_value = stream_response([], headers={"Content-Length": str(jc.MAX_JOURNAL_FILE_BYTES + 1)})
    with pytest.raises(jc.JournalError, match="larger than"):
        c.download_entry("https://bucket.s3.amazonaws.com/f.json")


def test_download_cap_counts_decoded_bytes_too():
    c = client()
    big = b"x" * (jc.MAX_JOURNAL_FILE_BYTES // 2 + 1)
    c.session.get.return_value = stream_response([big, big])
    with pytest.raises(jc.JournalError, match="larger than"):
        c.download_entry("https://bucket.s3.amazonaws.com/f.json")


def test_failed_download_never_logs_the_presigned_query_string():
    c = client()
    c.session.get.side_effect = requests.exceptions.ConnectionError(
        "failed https://bucket.s3.amazonaws.com/f.json?X-Amz-Signature=topsecret")
    with pytest.raises(jc.JournalError) as raised:
        c.download_entry("https://bucket.s3.amazonaws.com/f.json?X-Amz-Signature=topsecret")
    assert "topsecret" not in str(raised.value)
    assert raised.value.__context__ is None


def test_redirects_are_refused():
    c = client()
    c.session.request.return_value = response(302)
    with pytest.raises(jc.JournalError, match="redirected"):
        c.latest_offset()


def test_redact_strips_bearer_tokens_query_strings_and_secrets():
    message = "Bearer abc.def url https://x/y?sig=1 and s3cr3t and s3cr%3Ft"
    redacted = http_util.redact(message, ["s3cr3t", "s3cr?t"])
    assert "abc.def" not in redacted and "sig=1" not in redacted and "s3cr3t" not in redacted
    assert "s3cr%3Ft" not in redacted


def test_bulk_snapshot_names_the_properties_sorted():
    c = client()
    c.session.request.return_value = response(202, {"id": status_id("b")})
    c.request_bulk_snapshot("0-1", property_names=["hs_pipeline", "email"])
    assert c.session.request.call_args.kwargs["json"]["propertyNameFilter"] == ["email", "hs_pipeline"]


def test_bulk_snapshot_sends_updated_after_as_iso_seconds():
    c = client()
    c.session.request.return_value = response(200, {"id": status_id("b"), "objectTypeId": "0-1"})
    moment = datetime.datetime(2026, 11, 28, 10, 30, 15, 999000, tzinfo=datetime.timezone.utc)
    c.request_bulk_snapshot("0-1", updated_after=moment)
    assert c.session.request.call_args.kwargs["json"]["updatedAfter"] == "2026-11-28T10:30:15Z"
