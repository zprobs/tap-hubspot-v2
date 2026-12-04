"""The REST streams: full tables polled when due, and incremental streams read from a cursor."""
import datetime
import json

from tap_hubspot_v2 import rest_streams, sources
from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.crm_client import CrmAccessError
from tap_hubspot_v2.http_util import REDACTED, Redactor
from tap_hubspot_v2.streams import selected_streams

from tests.fakes import Captured, FakeClock, FakeCrm, catalog, iso, stop_event, utc
from tests.test_http import crm_with

OWNERS = "/crm/v3/owners"


def owners_crm():
    def owners(params):
        if params["archived"] == "false":
            if params.get("after") == "p2":
                return {"results": [{"id": "2", "email": "b@x.y", "archived": False}]}
            return {"results": [{"id": "1", "email": "a@x.y", "userId": 5, "archived": False,
                                 "teams": [{"id": "t", "name": "Team", "primary": True, "extra": 1}],
                                 "unknownField": "dropped"}],
                    "paging": {"next": {"after": "p2"}}}
        return {"results": [{"id": "3", "email": "gone@x.y", "archived": True,
                             "updatedAt": "2026-11-01T00:00:00.000Z"}]}
    return FakeCrm(gets={OWNERS: owners})


def poll(names, crm, state=None, clock=None, interval=3600):
    out = Captured()
    state = state if state is not None else {}
    out.emitter.use_versions(tap_state.VersionLookup(state))
    clock = clock or FakeClock()
    specs = [spec for spec in selected_streams(catalog(*names)) if spec.kind == "rest"]
    for spec in specs:
        out.emitter.schema(spec)
    rest_streams.poll_due(state, specs, crm, out.emitter, out.summary, clock, interval, stop_event())
    return out, state


def test_owners_include_archived_owners_as_deleted():
    out, state = poll(["owners"], owners_crm())
    records = out.records("owners")
    assert [r["id"] for r in records] == ["1", "2", "3"]
    assert records[0] == {"id": "1", "email": "a@x.y", "userId": 5, "archived": False,
                          "teams": [{"id": "t", "name": "Team", "primary": True}],
                          "_hs_occurred_at": "2026-12-03T12:00:00.000000Z", "_hs_action": "REST",
                          "_hs_full_record": True, "_sdc_deleted_at": None}
    assert records[2]["_sdc_deleted_at"] == "2026-11-01T00:00:00.000000Z"
    assert state["bookmarks"]["owners"]["last_polled_at"] == "2026-12-03T12:00:00.000000Z"
    assert out.kinds()[-2:] == ["ACTIVATE_VERSION:owners", "STATE"]


def test_pipelines():
    crm = FakeCrm(gets={"/crm/v3/pipelines/deals": {"results": [
        {"id": "default", "label": "Sales", "displayOrder": 0, "archived": False,
         "stages": [{"id": "s1", "label": "New", "metadata": {"probability": "0.1"}}]}]}})
    out, _ = poll(["deal_pipelines"], crm)
    record = out.records("deal_pipelines")[0]
    assert record["stages"] == [{"id": "s1", "label": "New", "metadata": {"probability": "0.1"}}]
    assert record["_hs_action"] == "REST"


def test_not_due_is_skipped_and_due_is_polled():
    clock = FakeClock()
    _, state = poll(["owners"], owners_crm(), clock=clock)
    clock.advance(1800)
    out, _ = poll(["owners"], owners_crm(), state=state, clock=clock)
    assert out.records() == []
    clock.advance(1800)
    out, _ = poll(["owners"], owners_crm(), state=state, clock=clock)
    assert len(out.records("owners")) == 3


def test_unreadable_stream_is_skipped_and_reported():
    crm = FakeCrm(gets={"/crm/v3/pipelines/tickets": CrmAccessError("HTTP 403")})
    out, state = poll(["ticket_pipelines"], crm)
    assert out.records() == []
    assert "ticket_pipelines" in out.summary.unavailable
    assert "ticket_pipelines" not in state.get("bookmarks", {}) or \
        "last_polled_at" not in state["bookmarks"]["ticket_pipelines"]


def test_failed_stream_waits_the_interval_and_is_still_reported():
    # Live: continuous mode retried a 403 owners read, and logged an error, on every 30 second poll.
    clock = FakeClock()
    failing = FakeCrm(gets={"/crm/v3/pipelines/tickets": CrmAccessError("HTTP 403")})
    _, state = poll(["ticket_pipelines"], failing, clock=clock)
    clock.advance(1800)
    out, state = poll(["ticket_pipelines"], failing, state=state, clock=clock)
    assert failing.calls == [("GET", "/crm/v3/pipelines/tickets", {})]
    assert "HTTP 403" in out.summary.unavailable["ticket_pipelines"]
    clock.advance(1800)
    fixed = FakeCrm(gets={"/crm/v3/pipelines/tickets": {"results": [{"id": "0", "label": "Support"}]}})
    out, state = poll(["ticket_pipelines"], fixed, state=state, clock=clock)
    assert len(out.records("ticket_pipelines")) == 1
    assert "ticket_pipelines" not in out.summary.unavailable
    assert set(state["bookmarks"]["ticket_pipelines"]) == {"last_polled_at", "version"}


def test_each_poll_is_a_new_version_that_is_activated_after_its_records():
    clock = FakeClock()
    crm = FakeCrm(gets={"/crm/v3/pipelines/deals": {"results": [{"id": "default", "label": "Sales"}]}})
    first, state = poll(["deal_pipelines"], crm, clock=clock)
    version = state["bookmarks"]["deal_pipelines"]["version"]
    assert first.versions("deal_pipelines") == [version]
    assert first.activations() == [("deal_pipelines", version)]
    clock.advance(3600)
    second, state = poll(["deal_pipelines"], crm, state=state, clock=clock)
    assert second.versions("deal_pipelines") == [version + 3_600_000]
    assert second.activations() == [("deal_pipelines", version + 3_600_000)]


def test_a_new_version_is_above_the_last_even_when_the_clock_went_back():
    clock = FakeClock()
    state = {"bookmarks": {"deal_pipelines": {"version": 10 ** 13}}}
    crm = FakeCrm(gets={"/crm/v3/pipelines/deals": {"results": []}})
    out, state = poll(["deal_pipelines"], crm, state=state, clock=clock)
    assert out.activations() == [("deal_pipelines", 10 ** 13 + 1)]


def test_a_failed_poll_keeps_the_version_and_activates_nothing():
    state = {"bookmarks": {"ticket_pipelines": {"version": 5}}}
    out, state = poll(["ticket_pipelines"], FakeCrm(gets={"/crm/v3/pipelines/tickets": CrmAccessError("HTTP 403")}),
                      state=state)
    assert out.activations() == []
    assert state["bookmarks"]["ticket_pipelines"]["version"] == 5


# The streams tap-hubspot reads that the journal doesn't carry yet

START = utc(2026, 12, 1)
EVENTS = "/email/public/v1/events"
TIMELINE = "/email/public/v1/subscriptions/timeline"
FORMS = "/forms/v2/forms"


def ms(moment):
    return int(moment.timestamp() * 1000)


def run_poll(names, crm, state=None, clock=None, interval=3600, start_date=START, deadline_reached=lambda: False):
    """poll_due once; returns (output, state, whether a stream has more to read)."""
    out = Captured()
    state = state if state is not None else {}
    out.emitter.use_versions(tap_state.VersionLookup(state))
    clock = clock or FakeClock()
    specs = [spec for spec in selected_streams(catalog(*names)) if spec.kind == "rest"]
    for spec in specs:
        out.emitter.schema(spec)
    more = rest_streams.poll_due(state, specs, crm, out.emitter, out.summary, clock, interval, stop_event(),
                                 start_date, deadline_reached)
    return out, state, more


def event_api(rows, key="events", page_size=2):
    """The v1 events APIs: the rows created within the window, paged by offset."""
    def answer(params):
        field = "created" if key == "events" else "timestamp"
        matching = [row for row in rows if params["startTimestamp"] <= row[field] <= params["endTimestamp"]]
        start = int(params.get("offset") or 0)
        more = start + page_size < len(matching)
        return {key: matching[start:start + page_size], "hasMore": more, "offset": str(start + page_size)}
    return answer


def email_event(event_id, created, **extra):
    return dict({"id": event_id, "created": ms(created), "type": "OPEN", "recipient": "r@x.y",
                 "portalId": 123, "emailCampaignId": 9, "browser": {"name": "x", "ignored": 1}}, **extra)


def requested_windows(crm, path=EVENTS):
    return [(params["startTimestamp"], params["endTimestamp"], params.get("offset"))
            for method, called, params in crm.calls if method == "GET" and called == path]


def test_email_events_are_read_in_day_windows_from_start_date_with_state_after_every_page():
    rows = [email_event("e1", utc(2026, 12, 1, 5)), email_event("e2", utc(2026, 12, 1, 6)),
            email_event("e3", utc(2026, 12, 1, 7)), email_event("e4", utc(2026, 12, 3, 9)),
            email_event("late", utc(2026, 12, 3, 11, 50))]
    crm = FakeCrm(gets={EVENTS: event_api(rows)})
    out, state, more = run_poll(["email_events"], crm)
    assert more is False
    # Windows of a day, up to 15 minutes before the read, so an event the API lists late isn't skipped.
    assert requested_windows(crm) == [
        (ms(utc(2026, 12, 1)), ms(utc(2026, 12, 2)), None), (ms(utc(2026, 12, 1)), ms(utc(2026, 12, 2)), "2"),
        (ms(utc(2026, 12, 2)), ms(utc(2026, 12, 3)), None),
        (ms(utc(2026, 12, 3)), ms(utc(2026, 12, 3, 11, 45)), None)]
    records = out.records("email_events")
    assert [r["id"] for r in records] == ["e1", "e2", "e3", "e4"]
    assert records[0] == {"id": "e1", "created": "2026-12-01T05:00:00.000000Z", "type": "OPEN",
                          "recipient": "r@x.y", "portalId": 123, "emailCampaignId": 9, "browser": {"name": "x"},
                          "_hs_occurred_at": "2026-12-01T05:00:00.000000Z", "_hs_action": "REST",
                          "_hs_full_record": True, "_sdc_deleted_at": None}
    assert out.kinds()[1:] == ["RECORD:email_events", "RECORD:email_events", "STATE", "RECORD:email_events",
                               "STATE", "STATE", "RECORD:email_events", "STATE", "STATE"]
    assert out.activations() == [] and set(out.versions("email_events")) == {None}
    bookmark = state["bookmarks"]["email_events"]
    assert bookmark == {"cursor": "2026-12-03T11:45:00.000000Z", "last_polled_at": "2026-12-03T12:00:00.000000Z"}


def test_email_events_resume_mid_window_where_the_last_run_stopped():
    rows = [email_event("e{:02}".format(i), utc(2026, 12, 1, 1, i)) for i in range(25)]
    clock = FakeClock()
    crm = FakeCrm(gets={EVENTS: event_api(rows)})
    first, state, more = run_poll(["email_events"], crm, clock=clock)
    # A turn reads at most PAGES_PER_TURN pages, then hands back so the journal is read in between.
    assert more is True
    assert len(first.records("email_events")) == 20
    bookmark = state["bookmarks"]["email_events"]
    assert bookmark == {"offset": "20", "window_end": "2026-12-02T00:00:00.000000Z"}
    assert first.states()[-1]["bookmarks"]["email_events"] == bookmark

    clock.advance(600)
    second, state, more = run_poll(["email_events"], crm, state=json.loads(json.dumps(state)), clock=clock)
    assert requested_windows(crm)[10] == (ms(utc(2026, 12, 1)), ms(utc(2026, 12, 2)), "20")
    assert [r["id"] for r in first.records() + second.records()] == ["e{:02}".format(i) for i in range(25)]
    assert more is False and state["bookmarks"]["email_events"]["cursor"] == "2026-12-03T11:55:00.000000Z"


def test_an_incremental_read_stops_at_the_deadline_and_stays_due():
    crm = FakeCrm(gets={EVENTS: event_api([email_event("e1", utc(2026, 12, 1, 1))])})
    out, state, more = run_poll(["email_events"], crm, deadline_reached=lambda: True)
    assert more is True and crm.calls == [] and out.records() == []
    assert rest_streams.is_due(state, "email_events", FakeClock().now(), 3600)


def test_a_caught_up_incremental_stream_waits_the_interval():
    clock = FakeClock()
    crm = FakeCrm(gets={EVENTS: event_api([])})
    _, state, _ = run_poll(["email_events"], crm, clock=clock)
    calls = len(crm.calls)
    clock.advance(1800)
    run_poll(["email_events"], crm, state=state, clock=clock)
    assert len(crm.calls) == calls
    clock.advance(1800)
    run_poll(["email_events"], crm, state=state, clock=clock)
    assert requested_windows(crm)[-1] == (ms(utc(2026, 12, 3, 11, 45)), ms(utc(2026, 12, 3, 12, 45)), None)


def test_a_refused_incremental_stream_keeps_its_cursor_and_waits_the_interval():
    clock = FakeClock()
    state = {"bookmarks": {"email_events": {"cursor": "2026-12-03T00:00:00.000000Z"}}}
    refused = FakeCrm(gets={EVENTS: CrmAccessError("HTTP 403 MISSING_SCOPES")})
    out, state, more = run_poll(["email_events"], refused, state=state, clock=clock)
    assert "MISSING_SCOPES" in out.summary.unavailable["email_events"]
    assert more is False
    bookmark = state["bookmarks"]["email_events"]
    assert bookmark["cursor"] == "2026-12-03T00:00:00.000000Z"
    assert bookmark["last_failed_at"] == "2026-12-03T12:00:00.000000Z"
    clock.advance(1800)
    out, state, _ = run_poll(["email_events"], refused, state=state, clock=clock)
    assert len(refused.calls) == 1 and "not retried until due" in out.summary.unavailable["email_events"]


def test_a_page_that_says_it_has_more_without_a_new_offset_fails_the_stream():
    crm = FakeCrm(gets={EVENTS: {"events": [], "hasMore": True}})
    out, _, _ = run_poll(["email_events"], crm)
    assert "without a new offset" in out.summary.unavailable["email_events"]


def test_subscription_changes_are_keyed_and_stamped_as_tap_hubspot_keys_them():
    rows = [{"timestamp": ms(utc(2026, 12, 2, 8)), "portalId": 123, "recipient": "r@x.y",
             "changes": [{"change": "UNSUBSCRIBED", "timestamp": ms(utc(2026, 12, 2, 8)), "subscriptionId": 7,
                          "causedByEvent": {"id": "c", "created": ms(utc(2026, 12, 2, 7))}}]}]
    crm = FakeCrm(gets={TIMELINE: event_api(rows, key="timeline")})
    out, state, _ = run_poll(["subscription_changes"], crm)
    assert [spec.key_properties for spec in selected_streams(catalog("subscription_changes"))] == [
        ("timestamp", "portalId", "recipient")]
    record = out.records("subscription_changes")[0]
    assert (record["timestamp"], record["portalId"], record["recipient"]) == (
        "2026-12-02T08:00:00.000000Z", 123, "r@x.y")
    assert record["changes"][0]["causedByEvent"]["created"] == "2026-12-02T07:00:00.000000Z"
    assert record["_hs_occurred_at"] == "2026-12-02T08:00:00.000000Z"
    assert state["bookmarks"]["subscription_changes"]["cursor"] == "2026-12-03T11:45:00.000000Z"


def submissions_api(by_form):
    """Each form's submissions, newest first, paged by after."""
    def answer(guid):
        def page(params):
            rows = by_form[guid]
            start = int(params.get("after") or 0)
            body = {"results": rows[start:start + 2]}
            if start + 2 < len(rows):
                body["paging"] = {"next": {"after": str(start + 2)}}
            return body
        return page
    gets = {"/form-integrations/v1/submissions/forms/{}".format(guid): answer(guid) for guid in by_form}
    gets[FORMS] = [{"guid": guid, "name": guid} for guid in reversed(sorted(by_form))]
    return gets


def submission(conversion_id, submitted_at):
    return {"conversionId": conversion_id, "submittedAt": ms(submitted_at), "pageUrl": "https://x.y",
            "values": [{"name": "email", "value": "a@x.y", "objectTypeId": "0-1"}]}


def test_form_submissions_read_each_form_from_the_cursor_and_move_it_to_the_poll_start():
    by_form = {"form-a": [submission("a3", utc(2026, 12, 3, 9)), submission("a2", utc(2026, 12, 2)),
                          submission("a1", utc(2026, 11, 1))],
               "form-b": [submission("b1", utc(2026, 12, 2))]}
    clock = FakeClock()
    crm = FakeCrm(gets=submissions_api(by_form))
    out, state, more = run_poll(["form_submissions"], crm, clock=clock)
    assert more is False
    records = out.records("form_submissions")
    # a1 is older than start_date.
    assert [(r["conversionId"], r["formId"]) for r in records] == [("a3", "form-a"), ("a2", "form-a"),
                                                                     ("b1", "form-b")]
    assert records[0]["_hs_occurred_at"] == "2026-12-03T09:00:00.000000Z"
    assert records[0]["submittedAt"] == "2026-12-03T09:00:00.000000Z"
    assert state["bookmarks"]["form_submissions"] == {"cursor": "2026-12-03T12:00:00.000000Z",
                                                      "last_polled_at": "2026-12-03T12:00:00.000000Z"}

    by_form["form-a"].insert(0, submission("a4", utc(2026, 12, 3, 12, 30)))
    clock.advance(3600)
    out, state, _ = run_poll(["form_submissions"], crm, state=state, clock=clock)
    assert [r["conversionId"] for r in out.records("form_submissions")] == ["a4"]


def test_form_submissions_resume_inside_a_form_and_skip_the_forms_already_read(monkeypatch):
    monkeypatch.setattr(rest_streams, "PAGES_PER_TURN", 1)
    by_form = {"form-a": [submission("a{}".format(i), utc(2026, 12, 2, i)) for i in range(3)],
               "form-b": [submission("b0", utc(2026, 12, 2))]}
    crm = FakeCrm(gets=submissions_api(by_form))
    clock = FakeClock()
    seen, state, turns = [], {}, 0
    more = True
    while more:
        out, state, more = run_poll(["form_submissions"], crm, state=json.loads(json.dumps(state)), clock=clock)
        seen += [r["conversionId"] for r in out.records("form_submissions")]
        turns += 1
        clock.advance(60)
        if turns == 1:
            assert state["bookmarks"]["form_submissions"]["poll"] == {
                "started_at": "2026-12-03T12:00:00.000000Z", "done_through": None, "form": "form-a", "after": "2"}
        if turns == 2:
            assert state["bookmarks"]["form_submissions"]["poll"] == {
                "started_at": "2026-12-03T12:00:00.000000Z", "done_through": "form-a"}
    assert seen == ["a0", "a1", "a2", "b0"]
    assert turns == 3
    submission_pages = [(path, params) for method, path, params in crm.calls if path != FORMS]
    assert submission_pages == [("/form-integrations/v1/submissions/forms/form-a", {"limit": 50}),
                                ("/form-integrations/v1/submissions/forms/form-a", {"limit": 50, "after": "2"}),
                                ("/form-integrations/v1/submissions/forms/form-b", {"limit": 50})]
    # The cursor is the poll's start, not the end of its last turn.
    assert state["bookmarks"]["form_submissions"]["cursor"] == "2026-12-03T12:00:00.000000Z"


def test_forms_are_a_versioned_full_table_stamped_with_their_own_update_time():
    crm = FakeCrm(gets={FORMS: [
        {"guid": "g1", "name": "Signup", "portalId": 123, "createdAt": ms(utc(2026, 1, 1)),
         "updatedAt": ms(utc(2026, 6, 1)), "deletedAt": 0, "formFieldGroups": [
             {"fields": [{"name": "email", "required": True, "options": [], "extra": 1}], "default": True}]},
        {"guid": "g2", "name": "No timestamps"}]})
    clock = FakeClock()
    out, state, _ = run_poll(["forms"], crm, clock=clock)
    first, second = out.records("forms")
    assert first["guid"] == "g1" and first["updatedAt"] == "2026-06-01T00:00:00.000000Z"
    assert first["_hs_occurred_at"] == "2026-06-01T00:00:00.000000Z"
    assert first["formFieldGroups"] == [{"fields": [{"name": "email", "required": True, "options": []}],
                                         "default": True}]
    assert second["_hs_occurred_at"] == "2026-12-03T12:00:00.000000Z"
    version = state["bookmarks"]["forms"]["version"]
    assert out.versions("forms") == [version, version]
    assert out.kinds()[-2:] == ["ACTIVATE_VERSION:forms", "STATE"]
    clock.advance(3600)
    out, state, _ = run_poll(["forms"], crm, state=state, clock=clock)
    assert out.activations() == [("forms", version + 3_600_000)]


def test_a_refused_full_table_stream_is_unavailable_and_keeps_its_version():
    state = {"bookmarks": {"workflows": {"version": 5}}}
    crm = FakeCrm(gets={"/automation/v3/workflows": CrmAccessError("HTTP 403 requires workflows-read")})
    out, state, _ = run_poll(["workflows"], crm, state=state)
    assert "workflows-read" in out.summary.unavailable["workflows"]
    assert out.activations() == [] and state["bookmarks"]["workflows"]["version"] == 5


def test_a_refused_stream_stores_a_redacted_last_failure_when_the_body_quotes_the_token():
    crm, _ = crm_with((403, {"message": "The token install-tok is not allowed"}, None))
    crm.auth.redact = Redactor("install-token-0123456789")
    state = {}
    out, state = poll(["forms"], crm, state=state)
    stored = state["bookmarks"]["forms"][tap_state.REST_LAST_FAILURE]
    assert "install-tok" not in stored and REDACTED in stored
    assert "install-tok" not in out.summary.unavailable["forms"]


def test_workflows():
    crm = FakeCrm(gets={"/automation/v3/workflows": {"workflows": [
        {"id": 11, "name": "Nurture", "type": "DRIP_DELAY", "enabled": True, "insertedAt": ms(utc(2026, 1, 1)),
         "updatedAt": ms(utc(2026, 2, 1)), "contactListIds": {"enrolled": 1, "active": 2, "steps": [3]}}]}})
    out, _, _ = run_poll(["workflows"], crm)
    record = out.records("workflows")[0]
    assert record["id"] == 11 and record["_hs_occurred_at"] == "2026-02-01T00:00:00.000000Z"
    assert record["contactListIds"] == {"enrolled": 1, "active": 2, "steps": ["3"]}
    assert out.activations()[0][0] == "workflows"


def test_a_full_table_read_stops_between_requests_at_the_deadline_and_stays_due():
    clock = FakeClock()

    def by_id(params):
        return {"campaigns": [{"id": 1}, {"id": 2}, {"id": 3}], "hasMore": False}

    def details(campaign_id):
        def answer(_params):
            clock.advance(30)
            return {"id": campaign_id, "name": "C{}".format(campaign_id)}
        return answer

    gets = {"/email/public/v1/campaigns/by-id": by_id}
    gets.update({"/email/public/v1/campaigns/{}".format(i): details(i) for i in (1, 2, 3)})
    crm = FakeCrm(gets=gets)
    deadline = clock.now() + datetime.timedelta(seconds=45)
    out, state, more = run_poll(["campaigns"], crm, clock=clock, deadline_reached=lambda: clock.now() >= deadline)
    assert [r["id"] for r in out.records("campaigns")] == [1, 2]
    assert out.activations() == []
    assert out.summary.notes["rest_reads_not_swept"] == 1
    assert out.summary.notes["rest_reads_stopped_at_max_run_seconds"] == 1
    assert more is True and "last_polled_at" not in tap_state.rest_bookmark(state, "campaigns")
    assert rest_streams.is_due(state, "campaigns", clock.now(), 3600)

    out, state, more = run_poll(["campaigns"], crm, state=state, clock=clock)
    assert [r["id"] for r in out.records("campaigns")] == [1, 2, 3]
    assert len(out.activations()) == 1 and more is False


def test_an_owners_read_stops_between_pages_at_the_deadline():
    pages = {None: {"results": [{"id": "1", "archived": False}], "paging": {"next": {"after": "a2"}}},
             "a2": {"results": [{"id": "2", "archived": False}]}}
    calls = []

    def owners(params):
        calls.append(params)
        return pages[params.get("after")] if params["archived"] == "false" else {"results": []}

    crm = FakeCrm(gets={"/crm/v3/owners": owners})
    out, state, more = run_poll(["owners"], crm, deadline_reached=lambda: len(calls) >= 1)
    assert [r["id"] for r in out.records("owners")] == ["1"] and len(calls) == 1
    assert out.activations() == [] and more is True and "last_polled_at" not in tap_state.rest_bookmark(state, "owners")


def test_a_full_table_poll_is_not_started_past_the_deadline():
    crm = FakeCrm(gets={"/crm/v3/pipelines/deals": {"results": [{"id": "default", "label": "Sales"}]}})
    out, state, more = run_poll(["deal_pipelines"], crm, deadline_reached=lambda: True)
    assert crm.calls == [] and out.records("deal_pipelines") == [] and more is True
    assert rest_streams.is_due(state, "deal_pipelines", FakeClock().now(), 3600)


def test_campaigns_page_by_offset_and_read_each_campaigns_details():
    def by_id(params):
        if params.get("offset") == "o2":
            return {"campaigns": [{"id": 2}], "hasMore": False}
        return {"campaigns": [{"id": 1}], "hasMore": True, "offset": "o2"}
    crm = FakeCrm(gets={"/email/public/v1/campaigns/by-id": by_id,
                        "/email/public/v1/campaigns/1": {"id": 1, "name": "One", "counters": {"open": 4}},
                        "/email/public/v1/campaigns/2": {"id": 2, "name": "Two", "appId": 113}})
    out, _, _ = run_poll(["campaigns"], crm)
    records = out.records("campaigns")
    assert [(r["id"], r["name"]) for r in records] == [(1, "One"), (2, "Two")]
    assert records[0]["counters"] == {"open": 4}
    # Campaigns have no time of their own, so they are stamped with the read's start.
    assert {r["_hs_occurred_at"] for r in records} == {"2026-12-03T12:00:00.000000Z"}
    assert [params for _, path, params in crm.calls if path.endswith("by-id")] == [
        {"limit": 500}, {"limit": 500, "offset": "o2"}]


def lists_api(lists, total=None):
    def search(body):
        rows = sorted(lists, key=lambda row: row["updatedAt"], reverse=body["sort"].startswith("-"))
        start = body.get("offset", 0)
        return {"lists": rows[start:start + 2], "hasMore": start + 2 < len(rows), "offset": start + 2,
                "total": len(rows) if total is None else total}
    return FakeCrm(posts={"/crm/v3/lists/search": search})


def a_list(list_id, updated_at):
    return {"listId": list_id, "name": "L" + list_id, "objectTypeId": "0-1", "listVersion": 3,
            "processingType": "MANUAL", "updatedAt": iso(updated_at),
            "additionalProperties": {"hs_list_size": "10"}}


def test_contact_lists_are_a_versioned_full_table():
    crm = lists_api([a_list("1", utc(2026, 1, 1)), a_list("2", utc(2026, 2, 1)), a_list("3", utc(2026, 3, 1))])
    out, state, _ = run_poll(["contact_lists"], crm)
    records = out.records("contact_lists")
    assert [r["listId"] for r in records] == ["1", "2", "3"]
    assert records[0]["listVersion"] == "3"
    assert records[0]["_hs_occurred_at"] == "2026-01-01T00:00:00.000000Z"
    assert out.activations() == [("contact_lists", state["bookmarks"]["contact_lists"]["version"])]
    assert [body for _, _, body in crm.calls] == [{"count": 250, "sort": "HS_UPDATED_AT"},
                                                  {"count": 250, "sort": "HS_UPDATED_AT", "offset": 2}]


def test_contact_lists_past_the_search_limit_are_also_read_newest_first(monkeypatch):
    monkeypatch.setattr(rest_streams, "LIST_SEARCH_MAX_OFFSET", 2)
    lists = [a_list(str(i), utc(2026, 1, i + 1)) for i in range(4)]
    out, _, _ = run_poll(["contact_lists"], lists_api(lists))
    assert sorted(r["listId"] for r in out.records("contact_lists")) == ["0", "1", "2", "3"]
    assert [stream for stream, _ in out.activations()] == ["contact_lists"]


def test_contact_lists_beyond_what_both_searches_reach_are_not_swept(monkeypatch):
    monkeypatch.setattr(rest_streams, "LIST_SEARCH_MAX_OFFSET", 2)
    lists = [a_list(str(i), utc(2026, 1, i + 1)) for i in range(6)]
    out, state, _ = run_poll(["contact_lists"], lists_api(lists))
    assert sorted(r["listId"] for r in out.records("contact_lists")) == ["0", "1", "4", "5"]
    assert out.activations() == []
    assert out.summary.notes["rest_reads_not_swept"] == 1
    assert "last_polled_at" in state["bookmarks"]["contact_lists"]


def test_rows_without_their_key_are_counted_and_left_out():
    crm = FakeCrm(gets={"/automation/v3/workflows": {"workflows": [{"name": "no id"}, {"id": 1}]}})
    out, _, _ = run_poll(["workflows"], crm)
    assert [r["id"] for r in out.records("workflows")] == [1]
    assert out.summary.notes["rest_rows_without_key"] == 1


def test_every_rest_source_has_a_reader_for_its_replication():
    rest = sources.rest_sources()
    assert {s.stream_id for s in rest if s.replication == sources.FULL_TABLE} == set(rest_streams.FULL_READERS)
    assert {s.stream_id for s in rest if s.replication == sources.INCREMENTAL} == \
        set(rest_streams.INCREMENTAL_READERS)
    assert not {s.stream_id for s in rest} & {stream_id for stream_id, _ in sources.journal_objects()}
