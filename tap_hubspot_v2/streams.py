"""The selected streams of a catalog, with what each emits."""
import copy
from typing import Mapping, NamedTuple, Optional, Tuple

from singer import metadata

from tap_hubspot_v2 import discovery

VALUE_DATETIME = "datetime"
VALUE_NUMBER = "number"
VALUE_BOOLEAN = "boolean"
VALUE_STRING = "string"


class StreamSpec(NamedTuple):
    stream_id: str
    kind: str
    # The schema with only the emitted columns.
    schema: dict
    key_properties: Tuple[str, ...]
    object_type_id: Optional[str]
    # CRM property column -> how its journal strings convert. Only emitted columns, without sensitive ones.
    value_kinds: Mapping[str, str]
    # The same for the emitted sensitive columns, whose values only a CRM v3 read returns.
    sensitive_kinds: Mapping[str, str] = {}


def value_kind(column_schema):
    types = column_schema.get("type") or []
    if isinstance(types, str):
        types = [types]
    if column_schema.get("format") == "date-time":
        return VALUE_DATETIME
    if "number" in types or "integer" in types:
        return VALUE_NUMBER
    if "boolean" in types:
        return VALUE_BOOLEAN
    return VALUE_STRING


def _is_emitted(mdata, field):
    """
    Like singer's Transformer, a field is emitted unless deselected or
    unsupported, except that one left unset follows its selected-by-default,
    so a sensitive column is emitted only when selected.
    """
    field_mdata = mdata.get(("properties", field), {})
    if field_mdata.get("inclusion") == "automatic":
        return True
    selected = field_mdata.get("selected")
    if selected is None:
        selected = field_mdata.get("selected-by-default") is not False
    return selected is not False and field_mdata.get("inclusion") != "unsupported"


def stream_spec(entry):
    mdata = metadata.to_map(entry.get("metadata") or [])
    root = mdata.get((), {})
    kind = root.get(discovery.MD_KIND)
    schema = copy.deepcopy(entry["schema"])
    schema["properties"] = {field: column for field, column in schema.get("properties", {}).items()
                            if _is_emitted(mdata, field)}
    key_properties = tuple(root.get("table-key-properties") or entry.get("key_properties") or ())
    value_kinds, sensitive_kinds = {}, {}
    if kind == discovery.KIND_CRM_OBJECT:
        for field, column in schema["properties"].items():
            if field in discovery.RESERVED_COLUMNS:
                continue
            if mdata.get(("properties", field), {}).get(discovery.MD_DATA_SENSITIVITY) is not None:
                sensitive_kinds[field] = value_kind(column)
            else:
                value_kinds[field] = value_kind(column)
    return StreamSpec(entry["tap_stream_id"], kind, schema, key_properties, root.get(discovery.MD_OBJECT_TYPE_ID),
                      value_kinds, sensitive_kinds)


def is_selected(entry):
    mdata = metadata.to_map(entry.get("metadata") or [])
    return mdata.get((), {}).get("selected") is True


def selected_streams(catalog):
    return [stream_spec(entry) for entry in catalog.get("streams", []) if is_selected(entry)]
