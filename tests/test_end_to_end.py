"""The tap's output loaded by the reference target, across a gap in the journal."""
import datetime
import io
import sqlite3

import pytest

from tap_hubspot_v2.events import parse_instant
from tap_hubspot_v2.journal_client import OffsetExpiredError
from tools.reference_target.target import SqliteTarget

from tests.fakes import FakeCrm, FakeJournalClient, iso, off, page, snapshot_event, status_id, utc
from tests.test_gap import CONTACTS_LIST, archived_list, rerun
from tests.test_sync import Run

FIRST_RUN = utc(2026, 12, 3, 12, 0, 0)
SWEPT_AT = utc(2027, 6, 1, 0, 0, 0)


class Target:
    def __init__(self):
        self.conn = sqlite3.connect(":memory:")
        self.target = SqliteTarget(self.conn, out=io.StringIO(), err=io.StringIO(), now=lambda: SWEPT_AT)

    def load(self, run):
        self.target.run(run.out.lines())
        return self

    def rows(self):
        cursor = self.conn.execute('SELECT * FROM "contacts"')
        names = [d[0] for d in cursor.description]
        return {row["id"]: row for row in (dict(zip(names, values)) for values in cursor.fetchall())}


def snapshot(object_id, at, **properties):
    return snapshot_event(object_id, iso(at), dict(properties, lastmodifieddate=iso(at)))


@pytest.fixture(name="first_run")
def fixture_first_run():
    """A first run whose full baseline of contacts 1, 2 and 3 completed and was loaded."""
    client = FakeJournalClient()
    client.bulk_ids = [status_id("first")]
    client.statuses[status_id("first")] = {"status": "SUCCESS"}
    first = Run(client=client, crm=FakeCrm(), pages=[page((off("o1"), "f1"))], files={"f1": [
        snapshot(1, FIRST_RUN, firstname="Ann"), snapshot(2, FIRST_RUN, firstname="Bo"),
        snapshot(3, FIRST_RUN, firstname="Cy")]})()
    assert len(first.out.activations()) == 1
    target = Target().load(first)
    assert {row_id: row["_sdc_deleted_at"] for row_id, row in target.rows().items()} == {
        "1": None, "2": None, "3": None}
    return first, target


def test_a_record_deleted_during_a_gap_over_90_days_is_swept(first_run):
    first, target = first_run
    first.client.bulk_ids = [status_id("rebuild")]
    returned = rerun(first, 120 * 86400, pages=[OffsetExpiredError("gone")])
    returned.client.statuses[status_id("rebuild")] = {"status": "SUCCESS"}
    back_at = returned.clock.now()
    # Contact 2 was deleted while the tap was away, so the new baseline doesn't have it.
    rebuilt = rerun(returned, 120 * 86400 + 600, pages=[page((off("o2"), "f2"))], files={"f2": [
        snapshot(1, back_at, firstname="Ann"), snapshot(3, back_at, firstname="Cyrus")]})
    version = rebuilt.journal()["versions"]["contacts"]
    assert rebuilt.out.activations() == [("contacts", version)]

    target.load(returned).load(rebuilt)
    rows = target.rows()
    assert rows["2"]["_sdc_deleted_at"] == "2027-06-01T00:00:00.000000Z"
    assert rows["2"]["firstname"] == "Bo"
    assert rows["1"]["_sdc_deleted_at"] is None and rows["1"]["_sdc_table_version"] == version
    assert rows["3"]["firstname"] == "Cyrus" and rows["3"]["_sdc_deleted_at"] is None


def test_a_record_deleted_during_a_10_day_gap_gets_a_delete_row_from_the_archive(first_run):
    first, target = first_run
    first.client.bulk_ids = [status_id("changes")]
    deleted_at = utc(2026, 12, 8, 9, 30, 0)
    first.crm.gets[CONTACTS_LIST] = archived_list([
        {"id": "2", "archived": True, "archivedAt": iso(deleted_at)},
        {"id": "77", "archived": True, "archivedAt": iso(utc(2026, 11, 1))},
    ])
    returned = rerun(first, 10 * 86400, pages=[OffsetExpiredError("gone")])
    last_caught_up = parse_instant(first.journal()["caught_up_at"])
    assert returned.client.bulk_updated_after == [last_caught_up - datetime.timedelta(hours=1)]
    returned.client.statuses[status_id("changes")] = {"status": "SUCCESS"}
    back_at = returned.clock.now()
    # Contact 1 changed during the gap, and 3 was merged into a new contact 5.
    caught_up = rerun(returned, 10 * 86400 + 600, pages=[page((off("o2"), "f2"))], files={"f2": [
        snapshot(1, back_at, firstname="Annie"), snapshot(5, back_at, firstname="Cy", hs_merged_object_ids="3")]})
    assert returned.out.activations() == [] and caught_up.out.activations() == []
    assert caught_up.journal()["baselines"]["contacts"]["complete"] is True

    target.load(returned).load(caught_up)
    rows = target.rows()
    assert rows["2"]["_sdc_deleted_at"] == iso(deleted_at)
    assert rows["2"]["firstname"] == "Bo"
    assert rows["1"]["firstname"] == "Annie" and rows["1"]["_sdc_deleted_at"] is None
    assert rows["3"]["_hs_merged_into"] == "5" and rows["3"]["_sdc_deleted_at"] == iso(back_at)
    assert rows["5"]["_sdc_deleted_at"] is None
    assert "77" not in rows


def test_rest_streams_load_into_the_reference_target_and_a_poll_sweeps_what_it_no_longer_lists():
    def ms(moment):
        return int(moment.timestamp() * 1000)

    forms = [{"guid": "g1", "name": "Signup", "updatedAt": ms(utc(2026, 6, 1))}, {"guid": "g2", "name": "Gone"}]
    timeline = [{"timestamp": ms(utc(2026, 12, 2, 8)), "portalId": 123, "recipient": "r@x.y",
                 "changes": [{"change": "UNSUBSCRIBED", "subscriptionId": 7}]}]
    crm = FakeCrm(gets={
        "/forms/v2/forms": lambda _params: [dict(form) for form in forms],
        "/email/public/v1/subscriptions/timeline": lambda params: {
            "timeline": [row for row in timeline
                         if params["startTimestamp"] <= row["timestamp"] <= params["endTimestamp"]],
            "hasMore": False}})
    first = Run("forms", "subscription_changes", crm=crm, start_date="2026-12-01T00:00:00Z")()
    target = Target().load(first)
    forms.pop()
    first.clock.advance(3600)
    second = Run("forms", "subscription_changes", state=first.state, crm=crm, clock=first.clock,
                 start_date="2026-12-01T00:00:00Z")()
    target.load(second)
    stored = {row[0]: row[1] for row in target.conn.execute('SELECT guid, _sdc_deleted_at FROM "forms"')}
    assert stored == {"g1": None, "g2": iso(SWEPT_AT)}
    changes = target.conn.execute('SELECT timestamp, portalId, recipient FROM "subscription_changes"').fetchall()
    assert changes == [("2026-12-02T08:00:00.000000Z", 123, "r@x.y")]
