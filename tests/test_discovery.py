"""The catalog and the selection read from it."""
import json
import os

from singer import metadata

from tap_hubspot_v2 import discovery
from tap_hubspot_v2.crm_client import CrmAccessError
from tap_hubspot_v2.streams import selected_streams

from tests.fakes import CONTACT_PROPERTIES, FakeCrm, catalog, properties_answer


def crm():
    # Looked up by object type id, which the properties API takes for every type.
    gets = {"/crm/v3/properties/{}".format(type_id): properties_answer([{"name": "hs_object_id", "type": "number"}])
            for _, type_id in list(discovery.STANDARD_OBJECTS) + [("cars", "2-100"), ("deals", "2-101")]}
    gets["/crm/v3/properties/0-1"] = properties_answer(CONTACT_PROPERTIES + [
        {"name": "hs_health_condition", "type": "string", "dataSensitivity": "sensitive"}])
    gets["/crm/v3/properties/0-116"] = CrmAccessError("HTTP 403")
    gets["/crm/v3/schemas"] = {"results": [
        {"name": "cars", "objectTypeId": "2-100", "properties": [{"name": "vin", "type": "string"}]},
        {"name": "deals", "objectTypeId": "2-101", "properties": []}]}
    return FakeCrm(gets=gets)


def by_id(found):
    return {entry["tap_stream_id"]: entry for entry in found["streams"]}


def test_one_flat_stream_per_object_type_with_typed_columns():
    contacts = by_id(discovery.discover(crm()))["contacts"]
    columns = contacts["schema"]["properties"]
    assert columns["id"] == {"type": ["string"]}
    assert columns["lastmodifieddate"] == {"type": ["null", "string"], "format": "date-time"}
    assert columns["birthday"] == {"type": ["null", "string"], "format": "date-time"}
    assert columns["num_employees"] == {"type": ["null", "number", "string"]}
    assert columns["is_vip"] == {"type": ["null", "boolean", "string"]}
    assert columns["email"] == {"type": ["null", "string"]}
    assert columns["ssn"] == {"type": ["null", "string"]}
    for column in ("_hs_occurred_at", "_hs_action", "_hs_full_record", "_hs_cleared_properties",
                   "_sdc_deleted_at", "_hs_merged_into"):
        assert column in columns


def test_metadata():
    mdata = metadata.to_map(by_id(discovery.discover(crm()))["contacts"]["metadata"])
    assert mdata[()]["table-key-properties"] == ["id"]
    assert mdata[()]["forced-replication-method"] == "LOG_BASED"
    assert mdata[()][discovery.MD_OBJECT_TYPE_ID] == "0-1"
    assert mdata[("properties", "id")]["inclusion"] == "automatic"
    assert mdata[("properties", "_hs_occurred_at")]["inclusion"] == "automatic"
    assert mdata[("properties", "email")]["inclusion"] == "available"
    assert mdata[("properties", "email")]["selected-by-default"] is True
    assert discovery.MD_DATA_SENSITIVITY not in mdata[("properties", "email")]


def test_sensitive_properties_are_columns_not_selected_by_default():
    contacts = by_id(discovery.discover(crm()))["contacts"]
    mdata = metadata.to_map(contacts["metadata"])
    for name, level in (("ssn", "highly_sensitive"), ("hs_health_condition", "sensitive")):
        assert contacts["schema"]["properties"][name] == {"type": ["null", "string"]}
        assert mdata[("properties", name)] == {"inclusion": "available", "selected-by-default": False,
                                               discovery.MD_DATA_SENSITIVITY: level}
    spec = selected_streams({"streams": [select_stream(contacts)]})[0]
    assert "ssn" not in spec.schema["properties"] and not spec.sensitive_kinds
    assert "email" in spec.value_kinds


def test_a_selected_sensitive_column_is_emitted_apart_from_the_journal_columns():
    contacts = select_stream(by_id(discovery.discover(crm()))["contacts"], ("ssn",))
    spec = selected_streams({"streams": [contacts]})[0]
    assert spec.sensitive_kinds == {"ssn": "string"}
    assert "ssn" in spec.schema["properties"]
    assert "ssn" not in spec.value_kinds and "hs_health_condition" not in spec.schema["properties"]


def test_sensitive_properties_that_cant_be_read_leave_only_those_columns_out():
    fake = crm()
    answer = fake.gets["/crm/v3/properties/0-1"]

    def refusing_sensitive(params):
        if (params or {}).get("dataSensitivity") == "sensitive":
            raise CrmAccessError("HTTP 403")
        return answer(params)
    fake.gets["/crm/v3/properties/0-1"] = refusing_sensitive
    columns = by_id(discovery.discover(fake))["contacts"]["schema"]["properties"]
    assert "email" in columns and "ssn" in columns and "hs_health_condition" not in columns


def select_stream(entry, fields=()):
    """The stream selected, and the named fields with it."""
    entry = json.loads(json.dumps(entry))
    for item in entry["metadata"]:
        if not item["breadcrumb"]:
            item["metadata"]["selected"] = True
        elif item["breadcrumb"][-1] in fields:
            item["metadata"]["selected"] = True
    return entry


def test_engagement_subtypes_not_legacy_engagements():
    streams = by_id(discovery.discover(crm()))
    for name, type_id in (("notes", "0-46"), ("meetings", "0-47"), ("calls", "0-48"), ("emails", "0-49"),
                          ("tasks", "0-27"), ("communications", "0-18")):
        assert metadata.to_map(streams[name]["metadata"])[()][discovery.MD_OBJECT_TYPE_ID] == type_id
    assert "engagements" not in streams


def test_unreadable_object_type_is_left_out():
    assert "postal_mail" not in by_id(discovery.discover(crm()))


def test_custom_objects_and_name_collisions():
    streams = by_id(discovery.discover(crm()))
    assert "vin" in streams["cars"]["schema"]["properties"]
    assert metadata.to_map(streams["custom_object_deals"]["metadata"])[()][discovery.MD_OBJECT_TYPE_ID] == "2-101"


def test_other_streams_and_list_memberships_is_opt_in():
    streams = by_id(discovery.discover(crm()))
    assert streams["associations"]["key_properties"] == list(discovery.ASSOCIATION_KEYS)
    assert streams["list_memberships"]["key_properties"] == ["list_id", "object_type_id", "object_id"]
    assert metadata.to_map(streams["list_memberships"]["metadata"])[()]["selected-by-default"] is False
    for name in ("owners", "deal_pipelines", "ticket_pipelines"):
        assert streams[name]["key_properties"] == ["id"]


def test_only_selected_streams_and_fields():
    specs = {spec.stream_id: spec for spec in selected_streams(catalog("contacts", deselect_fields=("email",)))}
    assert set(specs) == {"contacts"}
    contacts = specs["contacts"]
    assert "email" not in contacts.schema["properties"]
    assert "email" not in contacts.value_kinds
    assert contacts.value_kinds["num_employees"] == "number"
    assert contacts.value_kinds["is_vip"] == "boolean"
    assert contacts.value_kinds["lastmodifieddate"] == "datetime"
    assert "_hs_action" in contacts.schema["properties"]
    assert "_hs_action" not in contacts.value_kinds


def test_streams_tap_hubspot_reads_that_the_journal_does_not_carry_are_rest_streams_with_its_columns():
    streams = by_id(discovery.discover(crm()))
    expected = {"forms": (["guid"], "FULL_TABLE"), "workflows": (["id"], "FULL_TABLE"),
                "campaigns": (["id"], "FULL_TABLE"), "contact_lists": (["listId"], "FULL_TABLE"),
                "email_events": (["id"], "INCREMENTAL"),
                "subscription_changes": (["timestamp", "portalId", "recipient"], "INCREMENTAL"),
                "form_submissions": (["conversionId"], "INCREMENTAL")}
    for name, (keys, replication) in expected.items():
        entry = streams[name]
        root = metadata.to_map(entry["metadata"])[()]
        assert entry["key_properties"] == keys
        assert root["forced-replication-method"] == replication
        # They need scopes beyond the CRM ones, so they are opt-in.
        assert root["selected-by-default"] is False
        with open(os.path.join(discovery.SCHEMAS_DIR, name + ".json"), encoding="utf-8") as v1_schema:
            v1_columns = set(json.load(v1_schema)["properties"])
        assert set(entry["schema"]["properties"]) == v1_columns | set(discovery.COMMON_METADATA_COLUMNS)
    assert metadata.to_map(streams["email_events"]["metadata"])[()]["valid-replication-keys"] == ["created"]
    assert metadata.to_map(streams["owners"]["metadata"])[()]["selected-by-default"] is True
