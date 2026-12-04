"""
The catalog: one flat stream per CRM object type, with a column per property,
plus the associations, list_memberships and REST streams. docs/CONTRACT.md
describes the columns every record carries.
"""
import json
import os

import singer
from singer import metadata

from tap_hubspot_v2 import sources
from tap_hubspot_v2.crm_client import CrmAccessError

LOGGER = singer.get_logger()

STANDARD_OBJECTS = sources.journal_objects()

KIND_CRM_OBJECT = "crm_object"
KIND_ASSOCIATIONS = "associations"
KIND_LIST_MEMBERSHIPS = "list_memberships"
KIND_REST = "rest"

# Catalog metadata keys this tap adds at the stream level.
MD_KIND = "tap-hubspot-v2.kind"
MD_OBJECT_TYPE_ID = "tap-hubspot-v2.object-type-id"
# Set on a sensitive property's column: its HubSpot dataSensitivity.
MD_DATA_SENSITIVITY = "tap-hubspot-v2.data-sensitivity"

ASSOCIATIONS_STREAM = "associations"
LIST_MEMBERSHIPS_STREAM = "list_memberships"
REST_STREAM_IDS = tuple(source.stream_id for source in sources.rest_sources())

# The journal never carries these values, so their columns are opt-in and read through CRM v3.
SENSITIVE_LEVELS = ("sensitive", "highly_sensitive")

NULL_STRING = {"type": ["null", "string"]}
DATE_TIME = {"type": ["null", "string"], "format": "date-time"}
BOOLEAN = {"type": ["null", "boolean"]}
INTEGER = {"type": ["null", "integer"]}

OCCURRED_AT = "_hs_occurred_at"
ACTION = "_hs_action"
FULL_RECORD = "_hs_full_record"
CLEARED = "_hs_cleared_properties"
DELETED_AT = "_sdc_deleted_at"
MERGED_INTO = "_hs_merged_into"

COMMON_METADATA_COLUMNS = {
    OCCURRED_AT: {"type": ["string"], "format": "date-time"},
    ACTION: {"type": ["string"]},
    FULL_RECORD: {"type": ["boolean"]},
    DELETED_AT: DATE_TIME,
}
CRM_METADATA_COLUMNS = dict(COMMON_METADATA_COLUMNS, **{
    CLEARED: NULL_STRING,
    MERGED_INTO: NULL_STRING,
})
RESERVED_COLUMNS = frozenset(CRM_METADATA_COLUMNS) | {"id"}


def property_schema(hubspot_type):
    """
    A column's schema from the HubSpot property type. A value that won't convert
    is emitted as its raw string, so number and bool columns also allow string.
    """
    if hubspot_type in ("datetime", "date"):
        return dict(DATE_TIME)
    if hubspot_type == "number":
        return {"type": ["null", "number", "string"]}
    if hubspot_type == "bool":
        return {"type": ["null", "boolean", "string"]}
    return dict(NULL_STRING)


def _stream_metadata(schema, key_properties, kind, object_type_id=None, selected_by_default=True, source=None,
                     sensitive=None):
    sensitive = sensitive or {}
    mdata = metadata.new()
    mdata = metadata.write(mdata, (), "table-key-properties", list(key_properties))
    mdata = metadata.write(mdata, (), "forced-replication-method", source.replication if source else "LOG_BASED")
    if source and source.replication == sources.INCREMENTAL:
        mdata = metadata.write(mdata, (), "valid-replication-keys", [source.occurred_at])
    mdata = metadata.write(mdata, (), "inclusion", "available")
    mdata = metadata.write(mdata, (), "selected-by-default", selected_by_default)
    mdata = metadata.write(mdata, (), MD_KIND, kind)
    if object_type_id is not None:
        mdata = metadata.write(mdata, (), MD_OBJECT_TYPE_ID, object_type_id)
    automatic = set(key_properties) | set(CRM_METADATA_COLUMNS)
    for field in schema["properties"]:
        breadcrumb = ("properties", field)
        if field in automatic:
            mdata = metadata.write(mdata, breadcrumb, "inclusion", "automatic")
        else:
            mdata = metadata.write(mdata, breadcrumb, "inclusion", "available")
            mdata = metadata.write(mdata, breadcrumb, "selected-by-default", field not in sensitive)
            if field in sensitive:
                mdata = metadata.write(mdata, breadcrumb, MD_DATA_SENSITIVITY, sensitive[field])
    return metadata.to_list(mdata)


def _catalog_entry(stream_id, schema, key_properties, kind, object_type_id=None, selected_by_default=True,
                   source=None, sensitive=None):
    return {
        "tap_stream_id": stream_id,
        "stream": stream_id,
        "key_properties": list(key_properties),
        "schema": schema,
        "metadata": _stream_metadata(schema, key_properties, kind, object_type_id, selected_by_default, source,
                                     sensitive),
    }


def object_stream_entry(stream_id, object_type_id, properties):
    """
    A CRM object stream from the type's property definitions. A sensitive
    property's column is not selected by default.
    """
    columns = {"id": {"type": ["string"]}}
    sensitive = {}
    for prop in properties:
        name = prop.get("name")
        if not isinstance(name, str) or not name or name in RESERVED_COLUMNS or name in columns:
            continue
        columns[name] = property_schema(prop.get("type"))
        if prop.get("dataSensitivity") in SENSITIVE_LEVELS:
            sensitive[name] = prop["dataSensitivity"]
    columns.update(CRM_METADATA_COLUMNS)
    schema = {"type": ["object"], "additionalProperties": False, "properties": columns}
    return _catalog_entry(stream_id, schema, ["id"], KIND_CRM_OBJECT, object_type_id, sensitive=sensitive)


ASSOCIATION_KEYS = ("from_object_type_id", "from_object_id", "to_object_type_id", "to_object_id",
                    "association_type_id")


def associations_entry():
    columns = {
        "from_object_type_id": {"type": ["string"]},
        "from_object_id": {"type": ["string"]},
        "to_object_type_id": {"type": ["string"]},
        "to_object_id": {"type": ["string"]},
        "association_type_id": {"type": ["integer"]},
        "association_category": NULL_STRING,
        "is_primary": BOOLEAN,
    }
    columns.update(COMMON_METADATA_COLUMNS)
    schema = {"type": ["object"], "additionalProperties": False, "properties": columns}
    return _catalog_entry(ASSOCIATIONS_STREAM, schema, ASSOCIATION_KEYS, KIND_ASSOCIATIONS)


LIST_MEMBERSHIP_KEYS = ("list_id", "object_type_id", "object_id")


def list_memberships_entry():
    columns = {
        "list_id": {"type": ["string"]},
        "object_type_id": {"type": ["string"]},
        "object_id": {"type": ["string"]},
        "list_version": INTEGER,
        "source": NULL_STRING,
    }
    columns.update(COMMON_METADATA_COLUMNS)
    schema = {"type": ["object"], "additionalProperties": False, "properties": columns}
    # Gated and needs crm.lists.read, so it is opt-in.
    return _catalog_entry(LIST_MEMBERSHIPS_STREAM, schema, LIST_MEMBERSHIP_KEYS, KIND_LIST_MEMBERSHIPS,
                          selected_by_default=False)


def _rest_schema(columns):
    columns = dict(columns)
    columns.update(COMMON_METADATA_COLUMNS)
    return {"type": ["object"], "additionalProperties": False, "properties": columns}


OWNERS_SCHEMA = _rest_schema({
    "id": {"type": ["string"]},
    "email": NULL_STRING,
    "firstName": NULL_STRING,
    "lastName": NULL_STRING,
    "userId": INTEGER,
    "userIdIncludingInactive": INTEGER,
    "type": NULL_STRING,
    "createdAt": DATE_TIME,
    "updatedAt": DATE_TIME,
    "archived": BOOLEAN,
    "teams": {"type": ["null", "array"], "items": {
        "type": ["object"],
        "properties": {"id": NULL_STRING, "name": NULL_STRING, "primary": BOOLEAN}}},
})

PIPELINE_SCHEMA = _rest_schema({
    "id": {"type": ["string"]},
    "label": NULL_STRING,
    "displayOrder": INTEGER,
    "archived": BOOLEAN,
    "createdAt": DATE_TIME,
    "updatedAt": DATE_TIME,
    "archivedAt": DATE_TIME,
    "stages": {"type": ["null", "array"], "items": {
        "type": ["object"],
        "properties": {
            "id": NULL_STRING,
            "label": NULL_STRING,
            "displayOrder": INTEGER,
            "archived": BOOLEAN,
            "createdAt": DATE_TIME,
            "updatedAt": DATE_TIME,
            "archivedAt": DATE_TIME,
            "metadata": {"type": ["null", "object"], "additionalProperties": {"type": ["null", "string"]}},
        }}},
})

SCHEMAS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schemas")


def _v1_schema(stream_id):
    """tap-hubspot's schema for the stream, so the columns match its tables."""
    with open(os.path.join(SCHEMAS_DIR, stream_id + ".json"), encoding="utf-8") as schema_file:
        return _rest_schema(json.load(schema_file)["properties"])


OWN_SCHEMAS = {
    "owners": OWNERS_SCHEMA,
    "deal_pipelines": PIPELINE_SCHEMA,
    "ticket_pipelines": PIPELINE_SCHEMA,
}
REST_SCHEMAS = {stream_id: OWN_SCHEMAS.get(stream_id) or _v1_schema(stream_id) for stream_id in REST_STREAM_IDS}


def rest_entries():
    return [_catalog_entry(source.stream_id, REST_SCHEMAS[source.stream_id], source.key_properties, KIND_REST,
                           selected_by_default=source.selected_by_default, source=source)
            for source in sources.rest_sources()]


def _properties(crm, object_type_id):
    return crm.get("/crm/v3/properties/{}".format(object_type_id)).get("results") or []


def _sensitive_properties(crm, stream_id, object_type_id):
    """
    The type's sensitive and highly sensitive properties, which the properties
    API lists only when asked for by level. Without them the stream has no
    sensitive columns.
    """
    found = []
    for level in SENSITIVE_LEVELS:
        try:
            results = crm.get("/crm/v3/properties/{}".format(object_type_id),
                              {"dataSensitivity": level}).get("results") or []
        except CrmAccessError as exc:
            LOGGER.warning("Leaving %s properties of %s out of the catalog: they can't be read: %s", level,
                           stream_id, exc)
            continue
        found.extend(dict(prop, dataSensitivity=level) for prop in results if isinstance(prop, dict))
    return found


def discover(crm):
    streams = []
    for stream_id, object_type_id in STANDARD_OBJECTS:
        try:
            properties = _properties(crm, object_type_id)
        except CrmAccessError as exc:
            LOGGER.warning("Leaving %s out of the catalog: its properties can't be read: %s", stream_id, exc)
            continue
        streams.append(object_stream_entry(stream_id, object_type_id,
                                           properties + _sensitive_properties(crm, stream_id, object_type_id)))

    standard_ids = {stream_id for stream_id, _ in STANDARD_OBJECTS} | set(REST_STREAM_IDS) | {
        ASSOCIATIONS_STREAM, LIST_MEMBERSHIPS_STREAM}
    try:
        schemas = crm.get("/crm/v3/schemas").get("results") or []
    except CrmAccessError as exc:
        LOGGER.warning("Leaving custom objects out of the catalog: their schemas can't be read: %s", exc)
        schemas = []
    for custom in schemas:
        name, object_type_id = custom.get("name"), custom.get("objectTypeId")
        if not isinstance(name, str) or not isinstance(object_type_id, str):
            continue
        stream_id = "custom_object_{}".format(name) if name in standard_ids else name
        properties = list(custom.get("properties") or [])
        streams.append(object_stream_entry(stream_id, object_type_id,
                                           properties + _sensitive_properties(crm, stream_id, object_type_id)))

    streams.append(associations_entry())
    streams.append(list_memberships_entry())
    streams.extend(rest_entries())
    return {"streams": streams}
