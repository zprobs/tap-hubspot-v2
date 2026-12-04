"""The sync loop: subscriptions, pin, baselines, journal batches, state and run modes."""
import copy
import json
import sys

import pytest

from tap_hubspot_v2 import baseline
from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.crm_client import CrmError
from tap_hubspot_v2.journal_client import (BulkDailyLimitError, ClientError, JournalError, JournalFile,
                                           MissingScopeError, OffsetExpiredError)
from tap_hubspot_v2.streams import selected_streams
from tap_hubspot_v2.sync import (MAX_BATCH_BYTES, READ_OFFSETS_KEPT, BulkSnapshotUnavailableError, JournalReader,
                                  Settings, StreamsUnavailableError, sync)

from tests.fakes import (PORTAL_ID, Captured, FakeClock, FakeCrm, FakeJournalClient, catalog, crm_event,
                         gate_error, gdpr_event, off, page, server_error, snapshot_event, status_id, stop_event, utc)

T1 = "2026-12-03T11:00:00.000Z"
T2 = "2026-12-03T11:00:01.000Z"
CONTACTS_BATCH_READ = "/crm/v3/objects/0-1/batch/read"


OBJECT_BODY = {"subscriptionType": "OBJECT", "portalId": PORTAL_ID, "objectTypeId": "0-1",
               "actions": ["CREATE", "UPDATE", "DELETE", "MERGE", "RESTORE"],
               "includeSensitivePropertiesChanged": True}
GDPR_BODY = {"subscriptionType": "GDPR_PRIVACY_DELETION", "portalId": PORTAL_ID, "objectTypeId": "0-1",
             "actions": ["GDPR_DELETE"]}


def subscribed(journal_state):
    """A client and journal state that already have the contacts subscriptions in place."""
    client = FakeJournalClient()
    client.put_subscription(OBJECT_BODY, subscription_id=5)
    client.put_subscription(GDPR_BODY, subscription_id=6)
    journal_state["subscriptions"] = {"OBJECT:0-1": {"id": 5, "verified_at": "x"},
                                      "GDPR_PRIVACY_DELETION:0-1": {"id": 6, "verified_at": "x"}}
    return client, {"bookmarks": {"_journal": journal_state}}


class Run:  # pylint: disable=too-many-instance-attributes
    def __init__(self, *names, pages=(), files=None, state=None, client=None, crm=None, clock=None,
                 unavailable_ok=False, no_bulk_ok=False, select_fields=(), **config):
        self.client = client or FakeJournalClient()
        self.client.pages.extend(pages)
        self.client.files.update(files or {})
        self.crm = crm or FakeCrm()
        self.clock = clock or FakeClock()
        self.stop = stop_event()
        self.out = Captured()
        self.state = state if state is not None else {}
        self.names = names or ("contacts",)
        self.settings = Settings.from_config(config)
        self.unavailable_ok = unavailable_ok
        self.no_bulk_ok = no_bulk_ok
        self.select_fields = select_fields
        self.error = None

    def __call__(self):
        try:
            sync(self.settings, catalog(*self.names, select_fields=self.select_fields), self.state,
                 client=self.client, crm=self.crm,
                 emitter=self.out.emitter, summary=self.out.summary, clock=self.clock, stop=self.stop)
        except StreamsUnavailableError as exc:
            if not self.unavailable_ok:
                raise
            self.error = exc
        except BulkSnapshotUnavailableError as exc:
            if not self.no_bulk_ok:
                raise
            self.error = exc
        return self

    def journal(self):
        return self.state["bookmarks"]["_journal"]

    def calls(self, name):
        return [entry for entry in self.client.log if entry[0] == name]


def offsets_claimed_before_records(out):
    """For each record, the offset the last STATE before it claimed."""
    claimed, last = [], None
    for message in out.messages:
        kind = type(message).__name__
        if kind == "StateMessage":
            last = message.value["bookmarks"].get("_journal", {}).get("offset")
        elif kind == "RecordMessage":
            claimed.append((message.record.get("firstname"), last))
    return claimed


def contacts_spec(**kwargs):
    return next(spec for spec in selected_streams(catalog("contacts", **kwargs)) if spec.stream_id == "contacts")


def test_the_bulk_snapshot_names_the_selected_properties_merged_ids_and_last_modified():
    run = Run(pages=[page((off("o1"), "f1"))],
              files={"f1": [crm_event("CREATE", 1, T1, changes={"firstname": "Ann"})]})()
    names = run.client.bulk_property_names[0]
    assert names == baseline.bulk_property_names(contacts_spec())
    assert {"email", "firstname", "lastmodifieddate", "hs_merged_object_ids"} <= set(names)


def test_bulk_property_names_leave_out_ids_metadata_and_deselected_columns():
    names = baseline.bulk_property_names(contacts_spec(deselect_fields=("ssn", "birthday", "lastmodifieddate")))
    assert names == sorted(names)
    assert not {"id", "ssn", "birthday"} & set(names)
    assert not [name for name in names if name.startswith(("_hs_", "_sdc_"))]
    assert "hs_lastmodifieddate" in names and "hs_merged_object_ids" in names


def test_first_run_subscribes_pins_reads_requests_bulk_after_the_delay_and_exits():
    run = Run(pages=[page((off("o1"), "f1"))],
              files={"f1": [crm_event("CREATE", 1, T1, changes={"firstname": "Ann"})]})()
    order = [entry[0] for entry in run.client.log if entry[0] in ("write", "latest", "bulk", "entries_after")]
    # The bulk export lags recent changes, so a caught-up bounded run waits out the delay to request it.
    assert order[:6] == ["write", "write", "latest", "entries_after", "entries_after", "bulk"]
    assert set(order[6:]) == {"entries_after"}
    assert baseline.DEFAULT_BULK_SNAPSHOT_DELAY.total_seconds() in run.clock.sleeps
    assert run.calls("entries_after")[0][1] == off("latest")
    assert run.out.records("contacts") == [{
        "id": "1", "firstname": "Ann", "_hs_occurred_at": "2026-12-03T11:00:00.000000Z", "_hs_action": "CREATE",
        "_hs_full_record": False, "_hs_cleared_properties": None, "_sdc_deleted_at": None}]
    assert run.journal()["offset"] == off("o1")
    assert run.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_BULK_REQUESTED
    assert run.out.kinds()[0] == "SCHEMA:contacts"
    assert run.out.kinds()[-1] == "STATE"


def test_state_is_written_after_each_batch_records_never_before():
    files = {"f1": [crm_event("UPDATE", 1, T1, changes={"firstname": "one"})],
             "f2": [crm_event("UPDATE", 2, T1, changes={"firstname": "two"})]}
    run = Run(pages=[page((off("o1"), "f1")), page((off("o2"), "f2"))], files=files,
              journal_entries_per_batch=1)()
    assert offsets_claimed_before_records(run.out) == [("one", off("latest")), ("two", off("o1"))]
    states = [s["bookmarks"]["_journal"].get("offset") for s in run.out.states()]
    assert states[-1] == off("o2")
    assert run.calls("entries_after")[-1][2] == 1


def test_state_round_trips_and_a_second_run_resumes_without_writing_subscriptions():
    first = Run(pages=[page((off("o1"), "f1"))], files={"f1": []})()
    state = json.loads(json.dumps(first.state))
    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(first.client.subscriptions)
    second = Run(state=state, client=client, pages=[page((off("o2"), "f2"))], files={"f2": []})()
    assert second.calls("write") == [] and second.calls("latest") == [] and second.calls("bulk") == []
    assert second.calls("entries_after")[0][1] == off("o1")
    assert second.journal()["offset"] == off("o2")


def test_expired_offset_repins_and_rebaselines_every_object_stream():
    client, state = subscribed({"portal_id": PORTAL_ID, "offset": off("old"),
                                "baselines": {"contacts": {"status": "done"}}})
    run = Run(state=state, client=client, pages=[OffsetExpiredError("gone"), page((off("o1"), "f1"))],
              files={"f1": []})()
    assert len(run.calls("latest")) == 1
    assert len(run.calls("bulk")) == 1
    assert run.journal()["offset"] == off("o1")
    assert run.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_BULK_REQUESTED
    assert run.out.summary.notes["offset_expired"] == 1


def test_offset_that_expires_again_right_after_a_pin_fails_the_run():
    state = {"bookmarks": {"_journal": {"portal_id": PORTAL_ID, "offset": off("old")}}}
    with pytest.raises(JournalError):
        Run(state=state, pages=[OffsetExpiredError("gone"), OffsetExpiredError("gone again")])()


def contacts_change_run(*names, **kwargs):
    """A run whose journal holds one contacts change."""
    return Run(*names, pages=[page((off("o1"), "f1"))],
               files={"f1": [crm_event("UPDATE", 1, T1, changes={"firstname": "A"})]}, no_bulk_ok=True, **kwargs)()


def assert_failed_without_bulk(run, *reasons):
    """The run read the journal, wrote its final STATE, then failed naming each stream's reason."""
    assert isinstance(run.error, BulkSnapshotUnavailableError)
    for stream_id, reason in reasons:
        assert stream_id in str(run.error) and reason in run.out.summary.no_bulk_snapshot[stream_id]
    assert run.out.kinds()[-1] == "STATE"
    assert not [call for call in run.crm.calls if call[1].startswith("/crm/v3/objects/")]


def logged_errors(monkeypatch):
    errors = []
    monkeypatch.setattr(baseline.LOGGER, "error", lambda message, *args: errors.append(message % args))
    monkeypatch.setattr(sys.modules[JournalReader.__module__].LOGGER, "error",
                        lambda message, *args: errors.append(message % args))
    return errors


def test_a_bulk_gate_reads_nothing_through_crm_and_fails_the_run_after_the_final_state(monkeypatch):
    errors = logged_errors(monkeypatch)
    client = FakeJournalClient()
    client.bulk_errors = [gate_error()]
    run = Run("contacts", "companies", client=client, pages=[page((off("o1"), "f1"))],
              files={"f1": [crm_event("UPDATE", 1, T1, changes={"firstname": "A"})]}, no_bulk_ok=True)()
    # Bulk export is enabled per portal and app, so the other stream doesn't ask.
    assert len(run.calls("bulk")) == 1
    assert_failed_without_bulk(run, ("contacts", "not available for this app and portal"),
                               ("companies", "not available for this app and portal"))
    assert "BULK_SNAPSHOT_NOT_ENABLED" in str(run.error)
    assert [r["firstname"] for r in run.out.records("contacts")] == ["A"]
    for stream_id in ("contacts", "companies"):
        entry = run.journal()["baselines"][stream_id]
        assert entry["status"] == tap_state.BASELINE_PENDING and "method" not in entry
    assert "bulk_snapshot" in run.out.summary.gated
    assert "bulk_snapshot" in run.journal()["gated"]
    # One as each baseline is refused, one as the run ends.
    assert len(errors) == 3 and all("enable bulk snapshots for the app" in error for error in errors[:2])


def test_a_bulk_gate_noted_in_state_is_asked_again_after_the_recheck():
    client, state = subscribed({"portal_id": PORTAL_ID, "offset": off("o0"), "baselines": {
        "contacts": {"status": "pending", "mode": "full", "version": 5, "began_at": "2026-12-02T00:00:00.000000Z"}},
        "gated": {"bulk_snapshot": {"noted_at": "2026-12-02T13:00:00.000000Z", "reason": "HTTP 403"}}})
    waiting = Run(state=copy.deepcopy(state), client=copy.deepcopy(client), no_bulk_ok=True)()
    assert waiting.calls("bulk") == []
    assert_failed_without_bulk(waiting, ("contacts", "asked for again after 2026-12-03T13:00:00"))
    tap_state.journal(state)["gated"]["bulk_snapshot"]["noted_at"] = "2026-12-02T11:59:00.000000Z"
    retried = Run(state=state, client=client)()
    assert retried.calls("bulk") == [("bulk", "0-1")]
    assert retried.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_BULK_REQUESTED
    assert "bulk_snapshot" not in retried.journal()["gated"]


def test_a_refused_bulk_snapshot_is_not_asked_again_this_run_and_is_asked_again_next_run():
    client = FakeJournalClient()
    client.bulk_errors = [ClientError("HTTP 400 bad request", 400, "INVALID")]
    first = contacts_change_run(client=client)
    assert len(first.calls("bulk")) == 1
    assert_failed_without_bulk(first, ("contacts", "asked for again on the next run"),
                               ("contacts", "HTTP 400 bad request"))
    assert not first.out.summary.gated
    second = Run(state=json.loads(json.dumps(first.state)), client=client)()
    assert len(second.calls("bulk")) == 2
    assert second.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_BULK_REQUESTED
    assert second.error is None


def snapshot_refusal(status, error_type):
    sub_category = error_type and "WebhooksJournalSnapshotErrorType." + error_type
    return ClientError("HTTP {} {}".format(status, sub_category), status, sub_category)


@pytest.mark.parametrize("error", [snapshot_refusal(400, "BULK_SNAPSHOT_NOT_ENABLED"), snapshot_refusal(403, None),
                                   snapshot_refusal(401, None), snapshot_refusal(404, None)])
def test_bulk_snapshots_not_enabled_or_refused_before_the_service_gate_the_app(error):
    client = FakeJournalClient()
    client.bulk_errors = [error]
    run = contacts_change_run("contacts", "companies", client=client)
    assert len(run.calls("bulk")) == 1
    assert_failed_without_bulk(run, ("contacts", "ask HubSpot to enable bulk snapshots"),
                               ("companies", "ask HubSpot to enable bulk snapshots"))
    assert "bulk_snapshot" in run.journal()["gated"]


@pytest.mark.parametrize("error", [
    MissingScopeError("HTTP 400 MISSING_SCOPE", 400, "WebhooksJournalSnapshotErrorType.MISSING_SCOPE"),
    snapshot_refusal(400, "SENSITIVE_DATA_PERMISSION_DENIED"), snapshot_refusal(400, "NO_EXPORTABLE_PROPERTIES"),
    snapshot_refusal(400, "UNRECOGNIZED_OBJECT_TYPE_ID"), snapshot_refusal(403, "MISSING_SCOPE")])
def test_a_refusal_about_one_object_type_refuses_only_its_stream(error):
    client = FakeJournalClient()
    client.bulk_errors = [error]
    run = contacts_change_run("contacts", "companies", client=client)
    assert run.calls("bulk") == [("bulk", "0-1"), ("bulk", "0-2")]
    assert run.journal()["baselines"]["companies"]["status"] == tap_state.BASELINE_BULK_REQUESTED
    assert run.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_PENDING
    assert_failed_without_bulk(run, ("contacts", "the app's scope for object type 0-1"))
    assert "companies" not in str(run.error) and "bulk_snapshot" not in run.journal()["gated"]
    assert not run.out.summary.gated


def test_bulk_daily_limit_is_not_retried_reads_nothing_through_crm_and_fails_the_run():
    client = FakeJournalClient()
    client.bulk_errors = [BulkDailyLimitError("429", 429, "BULK_SNAPSHOT_DAILY_LIMIT_EXCEEDED")]
    crm = FakeCrm(gets={"/crm/v3/pipelines/deals": {"results": [{"id": "default", "label": "Sales"}]}})
    run = contacts_change_run("contacts", "deal_pipelines", client=client, crm=crm)
    assert len(run.calls("bulk")) == 1
    # The REST stream is still polled.
    assert [r["id"] for r in run.out.records("deal_pipelines")] == ["default"]
    assert run.journal()["bulk_usage"] == {"0-1": {"date": "2026-12-03", "count": 2}}
    assert run.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_PENDING
    assert_failed_without_bulk(run, ("contacts", "daily limit of 2 bulk snapshots for object type 0-1 is spent"))
    assert [r["firstname"] for r in run.out.records("contacts")] == ["A"]
    assert run.journal()["offset"] == off("o1")


def test_a_used_up_daily_bulk_count_skips_the_request_without_waiting_for_the_delay():
    state = {"bookmarks": {"_journal": {"portal_id": PORTAL_ID, "baselines": {"contacts": {"status": "pending"}},
                                        "bulk_usage": {"0-1": {"date": "2026-12-03", "count": 2}}}}}
    run = Run(state=state, no_bulk_ok=True)()
    assert run.calls("bulk") == []
    assert run.journal()["bulk_usage"] == {"0-1": {"date": "2026-12-03", "count": 2}}
    assert_failed_without_bulk(run, ("contacts", "resets at 00:00 UTC"))
    assert sum(run.clock.sleeps) < baseline.MIN_BULK_SNAPSHOT_DELAY.total_seconds()


def test_a_used_up_daily_bulk_count_is_asked_again_the_next_utc_day():
    client, state = subscribed({"portal_id": PORTAL_ID, "offset": off("o0"), "baselines": {
        "contacts": {"status": "pending", "mode": "full", "version": 5, "began_at": "2026-12-03T10:00:00.000000Z"}},
        "bulk_usage": {"0-1": {"date": "2026-12-03", "count": 2}}})
    capped = Run(state=copy.deepcopy(state), client=copy.deepcopy(client),
                 clock=FakeClock(utc(2026, 12, 3, 23, 59)), no_bulk_ok=True)()
    assert capped.calls("bulk") == []
    next_day = Run(state=state, client=client, clock=FakeClock(utc(2026, 12, 4, 0, 1)))()
    assert next_day.calls("bulk") == [("bulk", "0-1")]
    assert next_day.journal()["bulk_usage"] == {"0-1": {"date": "2026-12-04", "count": 1}}
    assert next_day.error is None


def test_a_continuous_run_asks_again_once_the_daily_cap_resets_and_then_does_not_fail(monkeypatch):
    errors = logged_errors(monkeypatch)
    client, state = subscribed({"portal_id": PORTAL_ID, "offset": off("o0"), "baselines": {
        "contacts": {"status": "pending", "mode": "full", "version": 5, "began_at": "2026-12-03T10:00:00.000000Z"}},
        "bulk_usage": {"0-1": {"date": "2026-12-03", "count": 2}}})
    clock = FakeClock(utc(2026, 12, 3, 23, 59))
    run = Run(state=state, client=client, clock=clock, continuous=True, poll_interval_seconds=30)
    clock.on_sleep = lambda c, _seconds: run.stop.set() if run.calls("bulk") else None
    run()
    assert run.calls("bulk") == [("bulk", "0-1")]
    assert run.error is None and not run.out.summary.no_bulk_snapshot
    assert len(errors) == 1 and "can't get a bulk snapshot" in errors[0]


def test_the_bulk_count_is_per_day_and_earlier_days_are_pruned():
    state = {"bookmarks": {"_journal": {"portal_id": PORTAL_ID, "baselines": {"contacts": {"status": "pending"}},
                                        "bulk_usage": {"0-1": {"date": "2026-12-02", "count": 2},
                                                       "0-2": {"date": "2026-12-01", "count": 1}}}}}
    run = Run(state=state)()
    assert len(run.calls("bulk")) == 1
    assert run.journal()["bulk_usage"] == {"0-1": {"date": "2026-12-03", "count": 1}}


def test_a_bulk_count_kept_in_a_stream_baseline_by_older_state_is_still_counted():
    state = {"bookmarks": {"_journal": {"portal_id": PORTAL_ID, "baselines": {
        "contacts": {"status": "pending", "bulk_day": "2026-12-03", "bulk_count": 2}}}}}
    run = Run(state=state, no_bulk_ok=True)()
    assert run.calls("bulk") == []
    assert run.journal()["bulk_usage"] == {"0-1": {"date": "2026-12-03", "count": 2}}
    assert "bulk_count" not in run.journal()["baselines"]["contacts"]


def test_the_bulk_count_survives_a_deselected_stream_and_a_baseline_reset():
    first = Run("contacts", "companies", pages=[page((off("o1"), "f1"))], files={"f1": []})()
    assert first.journal()["bulk_usage"]["0-2"] == {"date": "2026-12-03", "count": 1}
    first.journal()["bulk_usage"]["0-2"]["count"] = 2

    second = Run("contacts", state=json.loads(json.dumps(first.state)), pages=[page((off("o2"), "f2"))],
                 files={"f2": []})()
    assert "companies" not in second.journal()["baselines"]
    assert second.journal()["bulk_usage"]["0-2"]["count"] == 2

    third = Run("contacts", "companies", state=json.loads(json.dumps(second.state)),
                pages=[page((off("o3"), "f3"))], files={"f3": []}, no_bulk_ok=True)()
    assert ("bulk", "0-2") not in third.client.log
    assert third.journal()["baselines"]["companies"]["status"] == tap_state.BASELINE_PENDING
    assert third.journal()["bulk_usage"]["0-2"]["count"] == 2
    assert_failed_without_bulk(third, ("companies", "object type 0-2"))

    tap_state.reset_baseline(third.state, "companies", mode="full")
    fourth = Run("contacts", "companies", state=json.loads(json.dumps(third.state)),
                 pages=[page((off("o4"), "f4"))], files={"f4": []}, no_bulk_ok=True)()
    assert ("bulk", "0-2") not in fourth.client.log
    assert_failed_without_bulk(fourth, ("companies", "object type 0-2"))


def bulk_requested(snapshot_status_id, requested_at="2026-12-03T11:00:00.000000Z"):
    """(client, state) with a bulk snapshot of contacts already requested."""
    return subscribed({"portal_id": PORTAL_ID, "offset": off("o0"), "baselines": {
        "contacts": {"status": "bulk_requested", "snapshot_status_id": snapshot_status_id,
                     "requested_at": requested_at, "bulk_day": "2026-12-03", "bulk_count": 1}}})


def test_bulk_success_marks_the_baseline_done():
    client, state = bulk_requested(status_id("b1"))
    client.statuses[status_id("b1")] = {"status": "SUCCESS"}
    run = Run(state=state, client=client)()
    assert run.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_DONE


def test_bulk_failure_requests_it_again():
    client, state = bulk_requested(status_id("b1"))
    client.statuses[status_id("b1")] = {"status": "FAILED", "errorCode": "TIMEOUT"}
    run = Run(state=state, client=client)()
    assert len(run.calls("bulk")) == 1
    entry = run.journal()["baselines"]["contacts"]
    assert entry["status"] == tap_state.BASELINE_BULK_REQUESTED
    assert run.journal()["bulk_usage"] == {"0-1": {"date": "2026-12-03", "count": 2}}
    assert run.out.summary.notes["bulk_snapshot_failed"] == 1


def test_a_bulk_status_that_never_appears_and_no_events_after_a_day_starts_the_baseline_again():
    client, state = bulk_requested(status_id("b1"), requested_at="2026-12-01T00:00:00.000000Z")
    run = Run(state=state, client=client)()
    assert len(run.calls("bulk")) == 1
    assert run.journal()["baselines"]["contacts"]["snapshot_status_id"] != status_id("b1")
    assert run.out.summary.notes["bulk_snapshot_given_up"] == 1
    assert run.journal()["bulk_usage"] == {"0-1": {"date": "2026-12-03", "count": 2}}


def test_a_given_up_bulk_snapshot_with_the_cap_spent_waits_for_bulk_and_fails_the_run():
    client, state = bulk_requested(status_id("b1"), requested_at="2026-12-01T00:00:00.000000Z")
    tap_state.journal(state)["bulk_usage"] = {"0-1": {"date": "2026-12-03", "count": 2}}
    run = Run(state=state, client=client, no_bulk_ok=True)()
    assert run.calls("bulk") == []
    assert run.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_PENDING
    assert_failed_without_bulk(run, ("contacts", "daily limit"))


@pytest.mark.parametrize("status", [{"status": "EXPIRED"}, None])
def test_a_bulk_snapshot_whose_status_is_unknown_completes_once_its_events_stop(status):
    # The journal marks a status EXPIRED 30 minutes after it started if not completed, while the export runs on.
    client, state = bulk_requested(status_id("b1"), requested_at="2026-12-01T00:00:00.000000Z")
    tap_state.journal(state)["baselines"]["contacts"].update(mode="full", version=5, method="bulk",
                                                             last_event_at="2026-12-03T11:50:00.000000Z")
    if status:
        client.statuses[status_id("b1")] = status
    run = Run(state=state, client=client, pages=[page((off("o1"), "f1"))],
              files={"f1": [snapshot_event(1, T1, {"firstname": "A"}, snapshot_status_id=status_id("b1"))]})()
    assert run.calls("bulk") == []
    entry = run.journal()["baselines"]["contacts"]
    assert entry["status_unknown"] is True and entry["last_event_at"] == "2026-12-03T12:00:00.000000Z"
    # Complete once a caught-up read started 30 minutes after the last event: the run waited for it.
    assert entry["complete"] is True
    assert run.out.activations() == [("contacts", 5)]
    assert run.journal()["caught_up_at"] == "2026-12-03T12:30:00.000000Z"


def test_an_expired_bulk_status_with_no_events_yet_keeps_waiting():
    client, state = bulk_requested(status_id("b1"))
    client.statuses[status_id("b1")] = {"status": "EXPIRED"}
    run = Run(state=state, client=client)()
    entry = run.journal()["baselines"]["contacts"]
    assert entry["status"] == tap_state.BASELINE_BULK_REQUESTED and run.calls("bulk") == []


def test_a_bounded_run_waits_for_an_in_progress_bulk_snapshot_and_activates_after_the_quiet_period():
    client, state = bulk_requested(status_id("b1"))
    tap_state.journal(state)["baselines"]["contacts"].update(mode="full", version=5, method="bulk")
    snapshot = snapshot_event(1, T1, {"firstname": "A"}, snapshot_status_id=status_id("b1"))
    client.pages.append(page((off("o1"), "f1")))
    client.files["f1"] = [snapshot]
    clock = FakeClock()
    polls = []

    def succeed_after_three_polls(_clock, _seconds):
        polls.append(1)
        if len(polls) == 3:
            client.statuses[status_id("b1")] = {"status": "SUCCESS"}

    clock.on_sleep = succeed_after_three_polls
    run = Run(state=state, client=client, clock=clock, max_run_seconds=3600, poll_interval_seconds=30)()
    entry = run.journal()["baselines"]["contacts"]
    assert entry["complete"] is True
    assert run.out.activations() == [("contacts", 5)]
    assert run.out.kinds()[-1] == "STATE"
    assert 30 in clock.sleeps and len(clock.sleeps) > 3


def test_a_bounded_run_exits_at_the_deadline_with_the_bulk_snapshot_still_in_progress():
    client, state = bulk_requested(status_id("b1"))
    run = Run(state=state, client=client, max_run_seconds=100, poll_interval_seconds=30)()
    assert run.clock.sleeps == [30, 30, 30, 10]
    assert run.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_BULK_REQUESTED
    assert run.journal()["baselines"]["contacts"]["snapshot_status_id"] == status_id("b1")
    assert run.journal()["offset"] == off("o0")
    assert run.out.kinds()[-1] == "STATE" and run.out.activations() == []


def test_a_stop_signal_while_waiting_for_a_bulk_snapshot_exits_cleanly():
    client, state = bulk_requested(status_id("b1"))
    clock = FakeClock()
    run = Run(state=state, client=client, clock=clock, max_run_seconds=3600)
    clock.on_sleep = lambda _clock, _seconds: run.stop.set()
    run()
    assert clock.sleeps == [30]
    assert run.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_BULK_REQUESTED
    assert run.out.kinds()[-1] == "STATE"


def test_a_bounded_run_with_nothing_outstanding_exits_as_soon_as_it_is_caught_up():
    client, state = subscribed({"portal_id": PORTAL_ID, "offset": off("o0"), "baselines": {
        "contacts": {"status": "done", "mode": "full", "version": 5, "complete": True, "method": "bulk"}}})
    run = Run(state=state, client=client)()
    assert run.clock.sleeps == []
    assert len(run.calls("entries_after")) == 1


def test_bulk_status_not_yet_available_stays_requested():
    client, state = bulk_requested(status_id("b1"))
    run = Run(state=state, client=client)()
    assert run.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_BULK_REQUESTED


def test_merges_and_restores_flush_snapshot_requests_in_batches_of_200():
    merges = [crm_event("MERGE", 10_000 + i, T1, merged=[20_000 + i]) for i in range(400)]
    restores = [crm_event("RESTORE", 30_000 + i, T1) for i in range(50)]
    run = Run(pages=[page((off("o1"), "f1"))], files={"f1": merges + restores})()
    assert [len(batch) for batch in run.client.snapshot_requests] == [200, 200, 50]
    assert run.journal()["pending_snapshots"] == []
    assert run.out.summary.notes["snapshot_requests_sent"] == 450
    deleted = [r for r in run.out.records("contacts") if r.get("_hs_merged_into")]
    assert len(deleted) == 400


def test_snapshot_requests_that_fail_stay_pending_in_state():
    client = FakeJournalClient()
    client.snapshot_errors = [server_error(), server_error()]
    run = Run(client=client, pages=[page((off("o1"), "f1"))],
              files={"f1": [crm_event("RESTORE", 1, T1), crm_event("RESTORE", 2, T2)]})()
    assert run.journal()["pending_snapshots"] == [["0-1", "1"], ["0-1", "2"]]


def test_refused_snapshot_requests_are_dropped():
    client = FakeJournalClient()
    client.snapshot_errors = [gate_error(400, "VALIDATION_ERROR")]
    run = Run(client=client, pages=[page((off("o1"), "f1"))], files={"f1": [crm_event("RESTORE", 1, T1)]})()
    assert run.journal()["pending_snapshots"] == []
    assert run.out.summary.notes["snapshot_requests_refused"] == 1


class SlowDownloads(FakeJournalClient):
    def __init__(self, clock, seconds, on_download=None):
        super().__init__()
        self.clock = clock
        self.seconds = seconds
        self.on_download = on_download

    def download_entry(self, url):
        self.clock.advance(self.seconds)
        if self.on_download:
            self.on_download()
        return super().download_entry(url)


def test_bounded_run_stops_at_max_run_seconds_and_leaves_a_due_full_table_poll_for_the_next_run():
    clock = FakeClock()
    client = SlowDownloads(clock, 6)
    pages = [page((off("o{}".format(i)), "f")) for i in range(1, 10)]
    crm = FakeCrm(gets={"/crm/v3/owners": {"results": [{"id": "7", "email": "o@x.y", "archived": False}]}})
    run = Run("contacts", "owners", client=client, clock=clock, crm=crm, pages=pages, files={"f": []},
              max_run_seconds=20, journal_entries_per_batch=1)()
    assert len(run.calls("entries_after")) == 2
    assert run.journal()["offset"] == off("o2")
    assert run.out.summary.notes["stopped_at_max_run_seconds"] == 1
    # Started past the deadline, the poll would run past it too, so it waits for a run with time left.
    assert run.out.records("owners") == [] and crm.calls == []
    assert "last_polled_at" not in run.state["bookmarks"].get("owners", {})
    assert run.out.summary.notes["rest_reads_stopped_at_max_run_seconds"] >= 1


def test_continuous_run_polls_until_stopped_then_writes_state():
    clock = FakeClock()
    files = {"f1": [crm_event("UPDATE", 1, T1, changes={"firstname": "a"})],
             "f2": [crm_event("UPDATE", 2, T1, changes={"firstname": "b"})]}
    run = Run(clock=clock, pages=[page((off("o1"), "f1")), [], page((off("o2"), "f2")), []], files=files,
              continuous=True)

    def stop_after_second_idle_poll(_clock, seconds):
        if seconds == 30 and clock.sleeps.count(30) == 3:
            run.stop.set()

    clock.on_sleep = stop_after_second_idle_poll
    run()
    assert [r["id"] for r in run.out.records("contacts")] == ["1", "2"]
    assert clock.sleeps.count(30) == 3
    assert run.journal()["offset"] == off("o2")
    assert run.out.kinds()[-1] == "STATE"


def test_continuous_run_ignores_max_run_seconds_and_polls_rest_streams():
    clock = FakeClock()
    crm = FakeCrm(gets={"/crm/v3/pipelines/deals": {"results": [{"id": "default", "label": "Sales"}]}})
    run = Run("contacts", "deal_pipelines", clock=clock, crm=crm, continuous=True, max_run_seconds=1,
              rest_poll_interval_seconds=60)

    def stop_after(_clock, _seconds):
        if len(clock.sleeps) >= 5:
            run.stop.set()

    clock.on_sleep = stop_after
    run()
    # Polled at start, then again once 60 seconds of 30-second idle polls had passed.
    assert len(run.out.records("deal_pipelines")) == 2


def test_stop_during_a_batch_finishes_it_and_writes_state():
    clock = FakeClock()
    client = SlowDownloads(clock, 1)
    run = Run(client=client, clock=clock, continuous=True,
              pages=[page((off("o1"), "f1")), page((off("o2"), "f2"))],
              files={"f1": [crm_event("UPDATE", 1, T1, changes={"firstname": "a"})], "f2": []},
              journal_entries_per_batch=1)
    client.on_download = run.stop.set
    run()
    assert [r["id"] for r in run.out.records("contacts")] == ["1"]
    assert run.journal()["offset"] == off("o1")
    assert len(run.calls("entries_after")) == 1
    assert run.out.kinds()[-1] == "STATE"


def test_gated_gdpr_and_list_memberships_degrade_and_the_run_continues():
    client = FakeJournalClient()
    client.failing_writes["GDPR_PRIVACY_DELETION"] = gate_error(403, "FEATURE_NOT_ENABLED")
    client.failing_writes["LIST_MEMBERSHIP"] = gate_error(400, "NOT_ENABLED")
    run = Run("contacts", "list_memberships", client=client, pages=[page((off("o1"), "f1"))],
              files={"f1": [crm_event("UPDATE", 1, T1, changes={"firstname": "a"})]})()
    assert set(run.out.summary.gated) == {"GDPR_PRIVACY_DELETION:0-1", "LIST_MEMBERSHIP"}
    assert set(run.journal()["gated"]) == {"GDPR_PRIVACY_DELETION:0-1", "LIST_MEMBERSHIP"}
    assert len(run.out.records("contacts")) == 1
    assert run.out.summary.notes["gdpr_deletions_not_received"] == 1


def test_gdpr_in_use_is_not_flagged():
    run = Run(pages=[page((off("o1"), "f1"))], files={"f1": []})()
    assert "gdpr_deletions_not_received" not in run.out.summary.notes


def test_a_rewritten_association_subscription_rebaselines_its_from_type():
    first = Run("contacts", "companies", "associations", pages=[page((off("o1"), "f1"))], files={"f1": []})()
    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(first.client.subscriptions)
    association_sub = first.journal()["subscriptions"]["ASSOCIATION:0-2"]["id"]
    client.subscriptions[association_sub]["actions"] = ["ASSOCIATION_ADDED"]
    second = Run("contacts", "companies", "associations", state=json.loads(json.dumps(first.state)), client=client,
                 pages=[page((off("o2"), "f2"))], files={"f2": []})()
    assert ("write", "ASSOCIATION", "0-2", None) in client.log
    assert second.calls("bulk") == [("bulk", "0-2")]
    assert "companies" in second.journal()["association_reread"]["streams"]


def test_a_superset_association_subscription_is_not_rewritten_and_nothing_is_rebaselined():
    first = Run("contacts", "companies", "associations", pages=[page((off("o1"), "f1"))], files={"f1": []})()
    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(first.client.subscriptions)
    association_sub = first.journal()["subscriptions"]["ASSOCIATION:0-2"]["id"]
    client.subscriptions[association_sub]["actions"].append("SOMETHING_ELSE")
    second = Run("contacts", "companies", "associations", state=json.loads(json.dumps(first.state)), client=client,
                 pages=[page((off("o2"), "f2"))], files={"f2": []})()
    assert second.calls("write") == [] and second.calls("bulk") == []
    assert "subscription_widened" not in second.out.summary.notes


def test_selecting_another_stream_leaves_the_association_subscriptions_alone():
    first = Run("contacts", "associations", pages=[page((off("o1"), "f1"))], files={"f1": []})()
    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(first.client.subscriptions)
    second = Run("contacts", "companies", "associations", state=json.loads(json.dumps(first.state)), client=client,
                 pages=[page((off("o2"), "f2"))], files={"f2": []})()
    association_writes = [entry for entry in client.log if entry[:2] == ("write", "ASSOCIATION")]
    assert association_writes == [("write", "ASSOCIATION", "0-2", None)]
    assert second.calls("bulk") == [("bulk", "0-2")]


def test_unknown_event_types_are_counted_in_the_summary():
    run = Run(pages=[page((off("o1"), "f1"))],
              files={"f1": [{"type": "brandNew", "portalId": PORTAL_ID}, crm_event("UPDATE", 1, T1)]})()
    summary = run.out.summary.as_dict()
    assert summary["events"]["unknown_type:brandNew"] == 1
    assert summary["events"]["routed:crmObject"] == 1
    assert summary["events"]["read"] == 2
    assert summary["records"]["contacts"] == {"UPDATE": 1}


def test_events_for_another_portal_fail_the_batch_before_anything_is_emitted():
    run = Run(pages=[page((off("o1"), "f1"))], files={"f1": [crm_event("UPDATE", 1, T1, portal_id=999)]})
    with pytest.raises(JournalError):
        run()
    assert run.out.records("contacts") == []
    assert run.journal()["offset"] == off("latest")


def test_rewritten_object_subscription_resets_the_baseline():
    state = {"bookmarks": {"_journal": {"portal_id": PORTAL_ID, "offset": off("o0"),
                                        "subscriptions": {"OBJECT:0-1": {"id": 77, "verified_at": "x"}},
                                        "baselines": {"contacts": {"status": "done"}}}}}
    run = Run(state=state)()
    assert ("write", "OBJECT", "0-1", None) in run.client.log
    assert len(run.calls("bulk")) == 1


def test_state_of_another_portal_starts_over():
    state = {"bookmarks": {"_journal": {"portal_id": 999, "offset": off("o0")}}}
    run = Run(state=state)()
    assert run.journal()["portal_id"] == PORTAL_ID
    assert len(run.calls("latest")) == 1


def test_empty_journal_at_pin_reads_from_earliest():
    client = FakeJournalClient(latest=None)
    client.latest = None
    run = Run(client=client, pages=[page((off("o1"), "f1"))], files={"f1": []})()
    assert run.calls("entries_after")[0][1] is None
    assert run.journal()["offset"] == off("o1")


def test_rest_only_catalog_skips_the_journal():
    crm = FakeCrm(gets={"/crm/v3/pipelines/tickets": {"results": [{"id": "0", "label": "Support"}]}})
    run = Run("ticket_pipelines", crm=crm)()
    assert run.client.log == []
    assert [r["id"] for r in run.out.records("ticket_pipelines")] == ["0"]


def test_continuous_rest_only_catalog_polls_until_stopped():
    clock = FakeClock()
    crm = FakeCrm(gets={"/crm/v3/pipelines/tickets": {"results": [{"id": "0", "label": "Support"}]}})
    run = Run("ticket_pipelines", crm=crm, clock=clock, continuous=True, rest_poll_interval_seconds=60)

    def stop_after(_clock, _seconds):
        if len(clock.sleeps) >= 4:
            run.stop.set()

    clock.on_sleep = stop_after
    run()
    assert len(run.out.records("ticket_pipelines")) == 2
    assert run.out.kinds()[-1] == "STATE"


def test_a_catalog_object_type_id_that_hubspot_does_not_issue_fails_before_any_request():
    cat = catalog("contacts")
    for item in cat["streams"][0]["metadata"]:
        if not item["breadcrumb"]:
            item["metadata"]["tap-hubspot-v2.object-type-id"] = "0-1/../../oauth"
    client = FakeJournalClient()
    out = Captured()
    with pytest.raises(ValueError, match="object type id"):
        sync(Settings.from_config({}), cat, {}, client=client, crm=FakeCrm(), emitter=out.emitter,
             summary=out.summary, clock=FakeClock(), stop=stop_event())
    assert client.log == []


def test_the_reader_remembers_a_bounded_number_of_offsets():
    reader = JournalReader({}, FakeJournalClient(), None, None, None, FakeClock(), 1)
    for i in range(READ_OFFSETS_KEPT + 5):
        reader._next_offset([{"currentOffset": off(str(i))}], None)  # pylint: disable=protected-access
    assert len(reader._read_offsets) == READ_OFFSETS_KEPT  # pylint: disable=protected-access
    with pytest.raises(JournalError):
        reader._next_offset([{"currentOffset": off(str(READ_OFFSETS_KEPT))}], None)  # pylint: disable=protected-access


def test_a_deselected_stream_loses_its_subscription_and_state_and_is_rebaselined_when_selected_again():
    first = Run("contacts", "companies", pages=[page((off("o1"), "f1"))], files={"f1": []})()
    assert set(first.journal()["baselines"]) == {"contacts", "companies"}
    company_sub = first.journal()["subscriptions"]["OBJECT:0-2"]["id"]

    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(first.client.subscriptions)
    client.delete_errors = [server_error()]
    second = Run("contacts", state=json.loads(json.dumps(first.state)), client=client,
                 pages=[page((off("o2"), "f2"))], files={"f2": []})()
    assert ("delete", company_sub) in client.log
    assert "companies" not in second.journal()["baselines"]
    assert "companies" not in second.journal()["versions"]
    assert second.journal()["selected_streams"] == ["contacts"]
    assert second.out.summary.notes["subscription_deletes_failed"] == 1

    # The delete failed, so the subscription is still in place and stored, yet the stream missed changes
    # while deselected.
    assert company_sub in client.subscriptions and "OBJECT:0-2" in second.journal()["subscriptions"]
    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(second.client.subscriptions)
    third = Run("contacts", "companies", state=json.loads(json.dumps(second.state)), client=client,
                pages=[page((off("o3"), "f3"))], files={"f3": []})()
    assert ("bulk", "0-2") in client.log and ("bulk", "0-1") not in client.log
    assert third.journal()["baselines"]["companies"]["mode"] == "full"


def deselect_companies(**config):
    first = Run("contacts", "companies", pages=[page((off("o1"), "f1"))], files={"f1": []})()
    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(first.client.subscriptions)
    second = Run("contacts", state=json.loads(json.dumps(first.state)), client=client,
                 pages=[page((off("o2"), "f2"))], files={"f2": []}, **config)()
    return first.journal()["subscriptions"]["OBJECT:0-2"]["id"], second


def test_a_deselected_stream_has_its_subscription_deleted_by_default():
    company_sub, second = deselect_companies()
    assert second.calls("delete") == [("delete", company_sub)]
    assert company_sub not in second.client.subscriptions
    assert "OBJECT:0-2" not in second.journal()["subscriptions"]
    assert second.out.summary.notes["subscriptions_deleted"] == 1


def test_deselecting_with_deleting_off_forgets_the_subscription_and_deletes_nothing():
    company_sub, second = deselect_companies(delete_unused_subscriptions=False)
    assert second.calls("delete") == []
    assert company_sub in second.client.subscriptions
    assert "OBJECT:0-2" not in second.journal()["subscriptions"]
    assert "companies" not in second.journal()["baselines"]
    assert "subscriptions_deleted" not in second.out.summary.notes

    # Selected again, the forgotten subscription is written again, and the stream is rebaselined.
    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(second.client.subscriptions)
    third = Run("contacts", "companies", state=json.loads(json.dumps(second.state)), client=client,
                pages=[page((off("o3"), "f3"))], files={"f3": []}, delete_unused_subscriptions=False)()
    assert third.calls("write") == [("write", "OBJECT", "0-2", None)]
    assert ("bulk", "0-2") in client.log


def test_a_deselected_stream_whose_subscription_changed_is_forgotten_without_a_delete():
    first = Run("contacts", "companies", pages=[page((off("o1"), "f1"))], files={"f1": []})()
    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(first.client.subscriptions)
    company_sub = first.journal()["subscriptions"]["OBJECT:0-2"]["id"]
    client.subscriptions[company_sub]["objectTypeId"] = "0-3"
    second = Run("contacts", state=json.loads(json.dumps(first.state)), client=client,
                 pages=[page((off("o2"), "f2"))], files={"f2": []})()
    assert second.calls("delete") == []
    assert company_sub in client.subscriptions
    assert "OBJECT:0-2" not in second.journal()["subscriptions"]


def test_a_failed_delete_of_a_deselected_stream_does_not_fail_the_run_and_is_retried_next_run():
    first = Run("contacts", "companies", pages=[page((off("o1"), "f1"))], files={"f1": []})()
    company_sub = first.journal()["subscriptions"]["OBJECT:0-2"]["id"]
    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(first.client.subscriptions)
    client.delete_errors = [server_error()]
    second = Run("contacts", state=json.loads(json.dumps(first.state)), client=client,
                 pages=[page((off("o2"), "f2"))], files={"f2": []})()
    assert second.error is None and second.out.summary.notes["subscription_deletes_failed"] == 1
    assert "OBJECT:0-2" in second.journal()["subscriptions"]
    assert second.journal()["offset"] == off("o2")

    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(second.client.subscriptions)
    third = Run("contacts", state=json.loads(json.dumps(second.state)), client=client,
                pages=[page((off("o3"), "f3"))], files={"f3": []})()
    assert third.calls("delete") == [("delete", company_sub)]
    assert "OBJECT:0-2" not in third.journal()["subscriptions"]


def test_state_without_a_recorded_selection_forces_no_baseline():
    client, state = subscribed({"portal_id": PORTAL_ID, "offset": off("o0"),
                                "baselines": {"contacts": {"status": "done"}}})
    run = Run(state=state, client=client, pages=[page((off("o1"), "f1"))], files={"f1": []})()
    assert run.calls("bulk") == []
    assert run.journal()["selected_streams"] == ["contacts"]


def rest_only_after_contacts(**config):
    first = Run("contacts", pages=[page((off("o1"), "f1"))], files={"f1": []})()
    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(first.client.subscriptions)
    crm = FakeCrm(gets={"/crm/v3/pipelines/tickets": {"results": []}})
    return Run("ticket_pipelines", state=json.loads(json.dumps(first.state)), client=client, crm=crm, **config)()


def test_a_rest_only_selection_deletes_the_journal_subscriptions():
    run = rest_only_after_contacts()
    assert len(run.calls("delete")) == 2
    assert run.client.subscriptions == {}
    assert run.journal()["subscriptions"] == {}


def test_a_rest_only_selection_with_deleting_off_forgets_the_journal_subscriptions_without_deleting_them():
    run = rest_only_after_contacts(delete_unused_subscriptions=False)
    assert run.calls("delete") == []
    assert len(run.client.subscriptions) == 2
    assert run.journal()["subscriptions"] == {}


def list_in_progress_state(**entry):
    """State an older version wrote while it read the contacts baseline through CRM v3."""
    client, state = subscribed({"portal_id": PORTAL_ID, "offset": off("o0"), "baselines": {
        "contacts": dict({"status": "list_in_progress", "mode": "full", "version": 5, "method": "list",
                          "after": "c2", "crm_failures": 1, "began_at": "2026-12-03T10:00:00.000000Z",
                          "started_at": "2026-12-03T10:00:00.000000Z"}, **entry)}})
    return client, state


def test_a_crm_v3_baseline_in_progress_in_older_state_waits_for_a_bulk_snapshot_instead():
    client, state = list_in_progress_state()
    run = Run(state=state, client=client)()
    assert run.crm.calls == []
    assert run.calls("bulk") == [("bulk", "0-1")]
    entry = run.journal()["baselines"]["contacts"]
    assert entry["status"] == tap_state.BASELINE_BULK_REQUESTED and entry["method"] == "bulk"
    assert (entry["mode"], entry["version"], entry["began_at"]) == ("full", 5, "2026-12-03T10:00:00.000000Z")
    assert not {"after", "crm_failures", "started_at"} & set(entry)


def test_an_unavailable_crm_v3_baseline_in_older_state_asks_for_a_bulk_snapshot_without_its_backoff():
    client, state = list_in_progress_state(status="unavailable", unavailable_count=2,
                                           unavailable_at="2026-12-03T11:30:00.000000Z", reason="HTTP 403")
    run = Run(state=state, client=client)()
    assert run.crm.calls == []
    assert run.calls("bulk") == [("bulk", "0-1")]
    entry = run.journal()["baselines"]["contacts"]
    assert entry["status"] == tap_state.BASELINE_BULK_REQUESTED
    assert not {"after", "crm_failures", "unavailable_count", "unavailable_at", "reason"} & set(entry)
    assert run.error is None and "contacts" not in run.out.summary.unavailable


def test_a_crm_v3_baseline_in_older_state_with_the_cap_spent_fails_the_run_instead_of_reading():
    client, state = list_in_progress_state()
    tap_state.journal(state)["bulk_usage"] = {"0-1": {"date": "2026-12-03", "count": 2}}
    run = Run(state=state, client=client, no_bulk_ok=True)()
    assert run.journal()["baselines"]["contacts"]["status"] == tap_state.BASELINE_PENDING
    assert_failed_without_bulk(run, ("contacts", "daily limit"))


def test_one_refused_snapshot_request_does_not_drop_the_rest_of_its_chunk():
    class RefusesOne(FakeJournalClient):
        def request_object_snapshots(self, objects):
            if ("0-1", "13") in objects:
                self.log.append(("snapshots", len(objects)))
                raise gate_error(400, "VALIDATION_ERROR")
            return super().request_object_snapshots(objects)

    client = RefusesOne()
    restores = [crm_event("RESTORE", 10 + i, T1) for i in range(8)]
    run = Run(client=client, pages=[page((off("o1"), "f1"))], files={"f1": restores})()
    sent = sorted(object_id for batch in client.snapshot_requests for _, object_id in batch)
    assert sent == [str(10 + i) for i in range(8) if i != 3]
    assert run.out.summary.notes["snapshot_requests_refused"] == 1
    assert run.out.summary.notes["snapshot_requests_sent"] == 7
    assert run.journal()["pending_snapshots"] == []


def test_a_refusal_for_the_whole_app_is_not_split():
    client = FakeJournalClient()
    client.snapshot_errors = [gate_error(403, "FEATURE_NOT_ENABLED")]
    run = Run(client=client, pages=[page((off("o1"), "f1"))],
              files={"f1": [crm_event("RESTORE", 1, T1), crm_event("RESTORE", 2, T1)]})()
    assert run.calls("snapshots") == [("snapshots", 2)]
    assert run.out.summary.notes["snapshot_requests_refused"] == 2


def test_a_batch_stops_taking_files_at_the_byte_cap_and_resumes_after_the_last_one_read(monkeypatch):
    monkeypatch.setattr(sys.modules[JournalReader.__module__], "MAX_BATCH_BYTES", 1500)
    files = {"f{}".format(i): [crm_event("UPDATE", i, T1, changes={"firstname": "x" * 1000})] for i in (1, 2, 3)}
    run = Run(pages=[page((off("o1"), "f1"), (off("o2"), "f2"), (off("o3"), "f3")), page((off("o3"), "f3")), []],
              files=files)()
    offsets = [s["bookmarks"]["_journal"].get("offset") for s in run.out.states()]
    assert off("o2") in offsets and offsets[-1] == off("o3")
    assert [r["id"] for r in run.out.records("contacts")] == ["1", "2", "3"]
    assert run.calls("entries_after")[1][1] == off("o2")
    assert run.out.summary.notes["batches_cut_at_byte_cap"] == 1


class SizedFiles(FakeJournalClient):
    """Gives each file the downloaded size in `sizes`, as the real client does."""

    def __init__(self, sizes):
        super().__init__()
        self.sizes = sizes

    def download_entry(self, url):
        return JournalFile(super().download_entry(url), self.sizes[url])


def test_the_byte_cap_counts_downloaded_bytes_and_a_file_over_it_is_a_batch_of_its_own():
    assert MAX_BATCH_BYTES == 64 * 1024 * 1024
    client = SizedFiles({"f1": MAX_BATCH_BYTES + 1, "f2": MAX_BATCH_BYTES // 2, "f3": MAX_BATCH_BYTES // 2})
    files = {name: [crm_event("UPDATE", index, T1, changes={"firstname": name})]
             for index, name in enumerate(("f1", "f2", "f3"), 1)}
    run = Run(client=client, pages=[page((off("o1"), "f1"), (off("o2"), "f2"), (off("o3"), "f3")),
                                    page((off("o2"), "f2"), (off("o3"), "f3")), []],
              files=files)()
    assert [call[1] for call in run.calls("entries_after")[:3]] == [off("latest"), off("o1"), off("o3")]
    assert [r["firstname"] for r in run.out.records("contacts")] == ["f1", "f2", "f3"]
    assert run.out.summary.notes["batches_cut_at_byte_cap"] == 1


def test_a_gdpr_deleted_contacts_records_are_dropped_in_later_batches_and_runs():
    files = {"f1": [gdpr_event(1, T1)],
             "f2": [crm_event("RESTORE", 1, T2), snapshot_event(1, T2, {"firstname": "Ann"}),
                    crm_event("UPDATE", 2, T2, changes={"firstname": "Bo"})]}
    first = Run(pages=[page((off("o1"), "f1")), page((off("o2"), "f2"))], files=files,
                journal_entries_per_batch=1)()
    assert [(r["id"], r["_hs_action"]) for r in first.out.records("contacts")] == [("1", "GDPR_DELETE"),
                                                                                  ("2", "UPDATE")]
    assert first.client.snapshot_requests == []
    assert list(first.journal()["gdpr_deleted"]) == ["1"]

    client = FakeJournalClient()
    client.subscriptions = copy.deepcopy(first.client.subscriptions)
    second = Run(state=json.loads(json.dumps(first.state)), client=client, pages=[page((off("o3"), "f3"))],
                 files={"f3": [crm_event("UPDATE", 1, T2, changes={"firstname": "Ann"})]})()
    assert second.out.records("contacts") == []
    assert second.out.summary.events["suppressed_by_gdpr"] == 1


def test_gdpr_deleted_ids_expire_after_7_days():
    client, state = subscribed({"portal_id": PORTAL_ID, "offset": off("o0"), "baselines": {"contacts": {"status": "done"}},
                                "gdpr_deleted": {"1": "2026-11-26T11:59:00.000000Z", "2": "2026-11-27T12:00:00.000000Z",
                                                 "3": "garbage"}})
    run = Run(state=state, client=client, pages=[page((off("o1"), "f1"))], files={"f1": []})()
    assert run.journal()["gdpr_deleted"] == {"2": "2026-11-27T12:00:00.000000Z"}


def test_a_stream_that_could_not_be_read_warns_and_the_run_succeeds_when_another_was_read(monkeypatch):
    warnings = []
    monkeypatch.setattr(sys.modules[JournalReader.__module__].LOGGER, "warning",
                        lambda message, *args: warnings.append(message % args))
    client = FakeJournalClient()
    client.failing_writes["OBJECT"] = gate_error(403, "SCOPE")
    crm = FakeCrm(gets={"/crm/v3/pipelines/deals": {"results": [{"id": "default", "label": "Sales"}]}})
    run = Run("contacts", "deal_pipelines", client=client, crm=crm)()
    assert run.error is None
    assert "contacts" in run.out.summary.as_dict()["unavailable_streams"]
    degraded = [message for message in warnings if "could not be read" in message]
    assert len(degraded) == 1 and "contacts" in degraded[0]
    assert [r["id"] for r in run.out.records("deal_pipelines")] == ["default"]


def test_a_run_that_could_read_no_selected_stream_fails_after_the_final_state():
    client = FakeJournalClient()
    client.failing_writes["OBJECT"] = gate_error(403, "SCOPE")
    crm = FakeCrm(gets={"/crm/v3/pipelines/deals": CrmError("GET returned HTTP 503", 503)})
    run = Run("contacts", "deal_pipelines", client=client, crm=crm, pages=[page((off("o1"), "f1"))],
              files={"f1": []}, unavailable_ok=True)()
    assert "contacts" in str(run.error) and "deal_pipelines" in str(run.error)
    assert run.out.kinds()[-1] == "STATE"


def test_a_gdpr_subscription_alone_does_not_count_as_reading_contacts():
    client = FakeJournalClient()
    client.failing_writes["OBJECT"] = gate_error(403, "SCOPE")
    run = Run(client=client, pages=[page((off("o1"), "f1"))], files={"f1": []}, unavailable_ok=True)()
    assert "contacts" in str(run.error)


def test_a_gated_feature_does_not_fail_the_run():
    client = FakeJournalClient()
    client.failing_writes["GDPR_PRIVACY_DELETION"] = gate_error(403, "FEATURE_NOT_ENABLED")
    run = Run(client=client, pages=[page((off("o1"), "f1"))], files={"f1": []})()
    assert run.error is None


def test_a_rest_connection_error_marks_the_stream_unavailable_instead_of_crashing():
    crm = FakeCrm(gets={"/crm/v3/pipelines/tickets": CrmError("GET failed: connection reset")})
    run = Run("ticket_pipelines", crm=crm, unavailable_ok=True)()
    assert "ticket_pipelines" in str(run.error)
    assert run.state["bookmarks"]["ticket_pipelines"]["last_failure"] == "GET failed: connection reset"


EMAIL_EVENTS = "/email/public/v1/events"


def email_events_crm(count, log, clock=None, seconds_per_page=0):
    """count events on 2026-12-01, one per page. Each page read is logged as ("rest_page",) in log."""
    day = int(utc(2026, 12, 1).timestamp() * 1000)
    rows = [{"id": "e{:02}".format(i), "created": day + i * 1000, "type": "OPEN"} for i in range(count)]

    def answer(params):
        log.append(("rest_page",))
        if clock:
            clock.advance(seconds_per_page)
        matching = [row for row in rows if params["startTimestamp"] <= row["created"] <= params["endTimestamp"]]
        start = int(params.get("offset") or 0)
        return {"events": matching[start:start + 1], "hasMore": start + 1 < len(matching), "offset": str(start + 1)}
    return FakeCrm(gets={EMAIL_EVENTS: answer})


def steady_contacts():
    return subscribed({"portal_id": PORTAL_ID, "offset": off("o0"), "baselines": {"contacts": {"status": "done"}}})


def test_email_events_interleave_with_journal_reads_in_a_bounded_run():
    client, state = steady_contacts()
    crm = email_events_crm(25, client.log)
    run = Run("contacts", "email_events", state=state, client=client, crm=crm, pages=[page((off("o1"), "f1"))],
              files={"f1": [crm_event("UPDATE", 1, T1, changes={"firstname": "a"})]},
              start_date="2026-12-01T00:00:00Z")()
    order = [entry[0] for entry in client.log if entry[0] in ("entries_after", "rest_page")]
    # 25 pages in the first day's window and one in each later window, PAGES_PER_TURN at a time.
    assert order == (["entries_after"] + ["rest_page"] * 10 + ["entries_after"] + ["rest_page"] * 10
                     + ["entries_after"] + ["rest_page"] * 7)
    assert len(run.out.records("email_events")) == 25
    assert run.state["bookmarks"]["email_events"]["cursor"] == "2026-12-03T11:45:00.000000Z"


def test_a_bounded_run_stops_email_events_at_max_run_seconds_and_the_next_run_resumes():
    clock = FakeClock()
    client, state = steady_contacts()
    crm = email_events_crm(25, client.log, clock=clock, seconds_per_page=10)
    first = Run("contacts", "email_events", state=state, client=client, crm=crm, clock=clock,
                pages=[page((off("o1"), "f1"))], files={"f1": []}, start_date="2026-12-01T00:00:00Z",
                max_run_seconds=35)()
    assert len(first.out.records("email_events")) == 4
    assert first.state["bookmarks"]["email_events"]["offset"] == "4"
    assert first.out.kinds()[-1] == "STATE"

    second = Run("contacts", "email_events", state=json.loads(json.dumps(first.state)), client=client, crm=crm,
                 clock=clock, start_date="2026-12-01T00:00:00Z")()
    ids = [r["id"] for r in first.out.records("email_events") + second.out.records("email_events")]
    assert ids == ["e{:02}".format(i) for i in range(25)]


def test_continuous_mode_reads_rest_pages_left_without_waiting():
    clock = FakeClock()
    log = []
    run = Run("email_events", crm=email_events_crm(25, log), clock=clock, continuous=True,
              start_date="2026-12-01T00:00:00Z")

    def stop(_clock, _seconds):
        run.stop.set()

    clock.on_sleep = stop
    run()
    assert len(log) == 27 and clock.sleeps == [30]
    assert len(run.out.records("email_events")) == 25


def test_an_incremental_rest_stream_needs_start_date():
    with pytest.raises(ValueError, match="start_date"):
        Run("email_events")()
    assert Settings.from_config({"start_date": "2026-01-01T00:00:00Z"}).start_date.isoformat() == \
        "2026-01-01T00:00:00+00:00"
    with pytest.raises(ValueError, match="start_date"):
        Settings.from_config({"start_date": "last tuesday"})
