"""
Streams the journal doesn't carry, read through REST when they are due.
sources.py says which streams these are, and how each is replicated:

* A FULL_TABLE poll emits full records with `_hs_action: REST` under a new
  table version, then ACTIVATE_VERSION, so the target sweeps rows the poll no
  longer listed. It isn't started once max_run_seconds has passed, and stops
  between requests when it passes: what it read is emitted without
  ACTIVATE_VERSION, and the stream stays due, so the next run reads it again.
* An INCREMENTAL stream is append-only. It is read page by page from its
  cursor, at most PAGES_PER_TURN pages at a time with STATE after each page, so
  the journal is read in between and a stopped run resumes mid-window.
"""
import datetime

import singer

from tap_hubspot_v2 import discovery, events, sources
from tap_hubspot_v2 import state as tap_state
from tap_hubspot_v2.crm_client import CrmError

LOGGER = singer.get_logger()

DEFAULT_POLL_INTERVAL_SECONDS = 3600
PAGES_PER_TURN = 10
# tap-hubspot's default email_chunk_size and subscription_chunk_size.
EVENT_WINDOW = datetime.timedelta(days=1)
# Events newer than this are left to the next read, so one the API lists a little late isn't skipped.
EVENT_SETTLE_TIME = datetime.timedelta(minutes=15)
EVENT_PAGE_SIZE = 1000
# The list search pages no further than this offset.
LIST_SEARCH_MAX_OFFSET = 10000

FORMS = "/forms/v2/forms"


class Deadline:
    """Whether a full read should stop before its next request, and whether it did."""

    def __init__(self, reached=lambda: False):
        self._reached = reached
        self.cut = False

    def reached(self):
        self.cut = self.cut or bool(self._reached())
        return self.cut


def _owners(crm, deadline):
    """Active owners, then archived ones, which the API only lists on request."""
    rows = []
    for archived in (False, True):
        params = {"limit": 500, "archived": str(archived).lower()}
        while True:
            page, after = crm.get_page("/crm/v3/owners", params)
            rows.extend(page)
            if not after:
                break
            if deadline.reached():
                return rows, False
            params["after"] = after
        if not archived and deadline.reached():
            return rows, False
    return rows, True


def _pipelines(object_type):
    def read(crm, _deadline):
        return crm.get("/crm/v3/pipelines/{}".format(object_type)).get("results") or [], True
    return read


def _listed(data, key, path):
    rows = data.get(key)
    if not isinstance(rows, list):
        raise CrmError("{} returned no {} list".format(path, key))
    return rows


def _offset_page(crm, path, params, key):
    """(the rows, the offset of the next page or None), for the v1 APIs that page by hasMore and offset."""
    data = crm.get(path, params)
    rows = _listed(data, key, path)
    if not data.get("hasMore"):
        return rows, None
    if data.get("offset") in (None, "", params.get("offset")):
        raise CrmError("{} said it has more without a new offset".format(path))
    return rows, data["offset"]


def _forms(crm, _deadline):
    return crm.get_list(FORMS), True


def _workflows(crm, _deadline):
    path = "/automation/v3/workflows"
    return _listed(crm.get(path), "workflows", path), True


def _campaigns(crm, deadline):
    """Each campaign's details, as the list only has ids: one GET per campaign."""
    rows, params = [], {"limit": 500}
    while True:
        page, offset = _offset_page(crm, "/email/public/v1/campaigns/by-id", params, "campaigns")
        for row in page:
            if not isinstance(row, dict) or row.get("id") is None:
                continue
            if deadline.reached():
                return rows, False
            rows.append(crm.get("/email/public/v1/campaigns/{}".format(row["id"])))
        if offset is None:
            return rows, True
        if deadline.reached():
            return rows, False
        params["offset"] = offset


def all_lists(crm, deadline=None):
    """
    Every list. A search reaches only LIST_SEARCH_MAX_OFFSET lists, so past that
    they are also read newest first, as tap-hubspot does. The read is complete
    when a pass reached the end, or the two passes found the search's total.
    """
    deadline = deadline or Deadline()
    path = "/crm/v3/lists/search"
    rows, total = {}, None
    for sort in ("HS_UPDATED_AT", "-HS_UPDATED_AT"):
        body = {"count": 250, "sort": sort}
        while True:
            if rows and deadline.reached():
                return list(rows.values()), False
            data = crm.post(path, body)
            rows.update((row["listId"], row) for row in _listed(data, "lists", path)
                        if isinstance(row, dict) and row.get("listId") is not None)
            if isinstance(data.get("total"), int):
                total = data["total"]
            if not data.get("hasMore"):
                return list(rows.values()), True
            offset = data.get("offset")
            if not isinstance(offset, int) or offset >= LIST_SEARCH_MAX_OFFSET:
                break
            body["offset"] = offset
    return list(rows.values()), total is not None and len(rows) >= total


def _ms(moment):
    return int(moment.timestamp() * 1000)


def _windowed(path, key):
    """
    Pages of the API's events in windows of EVENT_WINDOW from the cursor, as
    tap-hubspot reads them, up to EVENT_SETTLE_TIME ago. A window keeps its end
    while it is paged, so a resumed offset asks for the same window.
    """
    def read(crm, bookmark, start, now):
        horizon = now - EVENT_SETTLE_TIME
        while True:
            window_start = events.parse_instant(bookmark.get(tap_state.REST_CURSOR)) or start
            window_end = events.parse_instant(bookmark.get(tap_state.REST_WINDOW_END)) \
                or min(window_start + EVENT_WINDOW, horizon)
            if window_start >= window_end:
                return
            params = {"startTimestamp": _ms(window_start), "endTimestamp": _ms(window_end), "limit": EVENT_PAGE_SIZE}
            if bookmark.get(tap_state.REST_OFFSET) is not None:
                params["offset"] = bookmark[tap_state.REST_OFFSET]
            rows, offset = _offset_page(crm, path, params, key)

            def commit(offset=offset, window_end=window_end):
                if offset is None:
                    bookmark[tap_state.REST_CURSOR] = events.to_iso(window_end)
                    bookmark.pop(tap_state.REST_OFFSET, None)
                    bookmark.pop(tap_state.REST_WINDOW_END, None)
                else:
                    bookmark[tap_state.REST_OFFSET] = offset
                    bookmark[tap_state.REST_WINDOW_END] = events.to_iso(window_end)
            yield rows, commit, offset is None and window_end >= horizon
    return read


def _submitted_since(row, since):
    submitted_at = events.parse_instant(row.get("submittedAt"))
    return submitted_at is None or submitted_at >= since


def _form_submissions(crm, bookmark, start, now):
    """
    Every form's submissions from the cursor, each form read in full as
    tap-hubspot reads it. A poll takes the forms in guid order, so a resumed one
    skips those it finished. Once every form is read, the cursor moves to when
    the poll began.
    """
    poll = bookmark.get(tap_state.REST_POLL)
    if not isinstance(poll, dict) or events.parse_instant(poll.get("started_at")) is None:
        poll = {"started_at": events.to_iso(now)}
    since = events.parse_instant(bookmark.get(tap_state.REST_CURSOR)) or start
    guids = sorted({form["guid"] for form in crm.get_list(FORMS)
                    if isinstance(form, dict) and isinstance(form.get("guid"), str)})
    if isinstance(poll.get("done_through"), str):
        guids = [guid for guid in guids if guid > poll["done_through"]]

    def finish(started_at=poll["started_at"]):
        bookmark[tap_state.REST_CURSOR] = started_at
        bookmark.pop(tap_state.REST_POLL, None)
    if not guids:
        yield [], finish, True
    for guid in guids:
        after = poll.get("after") if guid == poll.get("form") else None
        while True:
            params = {"limit": 50}
            if after:
                params["after"] = after
            page, after = crm.get_page("/form-integrations/v1/submissions/forms/{}".format(guid), params)
            rows = [dict(row, formId=guid) for row in page if isinstance(row, dict) and _submitted_since(row, since)]
            last = not after and guid == guids[-1]
            if after:
                poll = {"started_at": poll["started_at"], "done_through": poll.get("done_through"), "form": guid,
                        "after": after}
            else:
                poll = {"started_at": poll["started_at"], "done_through": guid}

            def commit(poll=poll, last=last):
                bookmark[tap_state.REST_POLL] = poll
                if last:
                    finish()
            yield rows, commit, last
            if not after:
                break


FULL_READERS = {
    "owners": _owners,
    "deal_pipelines": _pipelines("deals"),
    "ticket_pipelines": _pipelines("tickets"),
    "forms": _forms,
    "workflows": _workflows,
    "campaigns": _campaigns,
    "contact_lists": all_lists,
}
INCREMENTAL_READERS = {
    "email_events": _windowed("/email/public/v1/events", "events"),
    "subscription_changes": _windowed("/email/public/v1/subscriptions/timeline", "timeline"),
    "form_submissions": _form_submissions,
}


def _conform(value, schema):
    """
    The value with only what the schema describes, so a strict target accepts
    it. As in tap-hubspot, epoch milliseconds in a date-time column become
    ISO-8601, and a number in a string column becomes a string.
    """
    if isinstance(value, dict) and "properties" in schema:
        return {key: _conform(item, schema["properties"][key])
                for key, item in value.items() if key in schema["properties"]}
    if isinstance(value, list) and isinstance(schema.get("items"), dict):
        return [_conform(item, schema["items"]) for item in value]
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return value
    if schema.get("format") == "date-time":
        moment = events.parse_instant(value)
        return events.to_iso(moment) if moment else value
    types = schema.get("type") or []
    types = [types] if isinstance(types, str) else types
    if "string" in types and "integer" not in types and "number" not in types:
        return str(value)
    return value


def to_record(spec, row, extracted):
    """
    The row as a full record, or None when it lacks a key. It is stamped with
    its own timestamp when it has one, otherwise with when the read began.
    """
    source = sources.BY_ID[spec.stream_id]
    columns = _conform({key: value for key, value in row.items()
                        if key in spec.schema["properties"] and key not in discovery.COMMON_METADATA_COLUMNS},
                       spec.schema)
    key_fields = {field: columns.pop(field, None) for field in spec.key_properties}
    if any(value is None for value in key_fields.values()):
        return None
    occurred_at = (events.parse_instant(row.get(source.occurred_at)) if source.occurred_at else None) or extracted
    deleted_at = None
    if row.get("archived") is True:
        moment = events.parse_instant(row.get("archivedAt")) or events.parse_instant(row.get("updatedAt")) \
            or extracted
        deleted_at = events.to_iso(moment)
    return events.make_record(key_fields, occurred_at, "REST", full=True, columns=columns, deleted_at=deleted_at)


def _emit(spec, rows, extracted, emitter, summary):
    for row in rows:
        record = to_record(spec, row, extracted) if isinstance(row, dict) else None
        if record is None:
            summary.note("rest_rows_without_key")
            continue
        emitter.record(spec.stream_id, record, time_extracted=extracted)


def _new_version(bookmark, extracted):
    """Epoch milliseconds, always above the stream's last version."""
    version = int(extracted.timestamp() * 1000)
    last = bookmark.get(tap_state.REST_VERSION)
    if isinstance(last, int) and not isinstance(last, bool):
        version = max(version, last + 1)
    return version


def is_due(state, stream_id, now, interval_seconds):
    """
    A stream that failed waits the same interval, so continuous mode doesn't
    retry it on every poll. An incremental stream counts as polled only once it
    caught up, so one with more to read stays due.
    """
    bookmark = tap_state.rest_bookmark(state, stream_id)
    attempts = [events.parse_instant(bookmark.get(key))
                for key in (tap_state.REST_LAST_POLLED_AT, tap_state.REST_LAST_FAILED_AT)]
    attempts = [moment for moment in attempts if moment is not None]
    return not attempts or now - max(attempts) >= datetime.timedelta(seconds=interval_seconds)


def _poll_full(spec, bookmark, crm, emitter, summary, clock, deadline_reached):
    """Returns when it was polled, or None when max_run_seconds stopped it, so it stays due."""
    extracted = clock.now()
    deadline = Deadline(deadline_reached)
    rows, complete = FULL_READERS[spec.stream_id](crm, deadline)
    version = _new_version(bookmark, extracted)
    bookmark[tap_state.REST_VERSION] = version
    _emit(spec, rows, extracted, emitter, summary)
    if complete:
        emitter.activate_version(spec.stream_id, version)
    else:
        # The rows it didn't reach can't be told from deleted ones, so nothing is swept.
        LOGGER.warning("%s: the read didn't reach every row%s, so its %d rows are not activated as a version",
                       spec.stream_id, " before max_run_seconds" if deadline.cut else "", len(rows))
        summary.note("rest_reads_not_swept")
    if deadline.cut:
        summary.note("rest_reads_stopped_at_max_run_seconds")
        LOGGER.info("Polled %s: %d records; stopped at max_run_seconds, so it is read again next run",
                    spec.stream_id, len(rows))
        return None
    LOGGER.info("Polled %s: %d records", spec.stream_id, len(rows))
    return extracted


def _poll_incremental(spec, bookmark, crm, emitter, summary, clock, state, start_date, deadline_reached, stop):
    """Read up to PAGES_PER_TURN pages. Returns when it caught up, or None when there is more to read."""
    pages = INCREMENTAL_READERS[spec.stream_id](crm, bookmark, start_date, clock.now())
    count = 0
    for _ in range(PAGES_PER_TURN):
        if stop.is_set() or deadline_reached():
            break
        extracted = clock.now()
        page = next(pages, None)
        if page is None:
            LOGGER.info("Read %s: %d records; caught up", spec.stream_id, count)
            return extracted
        rows, commit, last = page
        _emit(spec, rows, extracted, emitter, summary)
        count += len(rows)
        # Only after the page's records, so a restart reads the page again instead of skipping it.
        commit()
        emitter.state(state)
        if last:
            LOGGER.info("Read %s: %d records; caught up", spec.stream_id, count)
            return extracted
    LOGGER.info("Read %s: %d records; more to read", spec.stream_id, count)
    return None


def poll_due(state, specs, crm, emitter, summary, clock, interval_seconds, stop, start_date=None,
             deadline_reached=lambda: False):
    """
    Read each REST stream that is due: a FULL_TABLE one in full, an INCREMENTAL
    one for up to PAGES_PER_TURN pages. Returns whether one has more to read.
    """
    more = False
    for spec in specs:
        if stop.is_set():
            return more
        bookmark = tap_state.rest_bookmark(state, spec.stream_id)
        if not is_due(state, spec.stream_id, clock.now(), interval_seconds):
            if bookmark.get(tap_state.REST_LAST_FAILURE) is not None:
                summary.stream_unavailable(spec.stream_id, "not retried until due; failed at {}: {}".format(
                    bookmark.get(tap_state.REST_LAST_FAILED_AT), bookmark[tap_state.REST_LAST_FAILURE]))
            continue
        started = clock.now()
        try:
            if sources.BY_ID[spec.stream_id].replication == sources.INCREMENTAL:
                polled_at = _poll_incremental(spec, bookmark, crm, emitter, summary, clock, state, start_date,
                                              deadline_reached, stop)
            elif deadline_reached():
                # Left due, as an incremental read is: started now, it would run past max_run_seconds.
                summary.note("rest_reads_stopped_at_max_run_seconds")
                more = True
                continue
            else:
                polled_at = _poll_full(spec, bookmark, crm, emitter, summary, clock, deadline_reached)
        except CrmError as exc:
            LOGGER.error("Skipping %s until it is due again: %s", spec.stream_id, exc)
            summary.stream_unavailable(spec.stream_id, str(exc))
            bookmark[tap_state.REST_LAST_FAILED_AT] = events.to_iso(started)
            bookmark[tap_state.REST_LAST_FAILURE] = tap_state.reason(exc)
            emitter.state(state)
            continue
        bookmark.pop(tap_state.REST_LAST_FAILED_AT, None)
        bookmark.pop(tap_state.REST_LAST_FAILURE, None)
        if polled_at is None:
            more = True
        else:
            bookmark[tap_state.REST_LAST_POLLED_AT] = events.to_iso(polled_at)
        emitter.state(state)
    return more
