"""Convert observed PyArrow schemas and spicy-regs descriptions into ODCS v3.2.0 contracts."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pyarrow as pa

from .tables import TableSpec

_UNIT_NAMES = {
    "s": "second",
    "ms": "millisecond",
    "us": "microsecond",
    "ns": "nanosecond",
}

_INT_FORMATS: list[tuple[Any, str, str, str]] = [
    (pa.types.is_int8, "int8", "Int8", "i8"),
    (pa.types.is_int16, "int16", "Int16", "i16"),
    (pa.types.is_int32, "int32", "Int32", "i32"),
    (pa.types.is_int64, "int64", "Int64", "i64"),
    (pa.types.is_uint8, "uint8", "UInt8", "u8"),
    (pa.types.is_uint16, "uint16", "UInt16", "u16"),
    (pa.types.is_uint32, "uint32", "UInt32", "u32"),
    (pa.types.is_uint64, "uint64", "UInt64", "u64"),
]

_V3_UTC_ZONES = {"UTC", "Etc/UTC", "+00:00"}


def _unwrap_dictionary(dtype: pa.DataType) -> pa.DataType:
    while pa.types.is_dictionary(dtype):
        dtype = dtype.value_type
    return dtype


def _schema_requires_v3_profile(schema: pa.Schema) -> bool:
    """Return True when exact Arrow types (decimal, tz-naive timestamp, time) need MANAGED_SCHEMA_V3."""

    def _walk_type(dtype: pa.DataType) -> bool:
        dt = _unwrap_dictionary(dtype)
        if pa.types.is_decimal(dt) or pa.types.is_time(dt):
            return True
        if pa.types.is_timestamp(dt) and dt.tz is None:
            return True
        if pa.types.is_list(dt) or pa.types.is_large_list(dt) or pa.types.is_fixed_size_list(dt):
            return _walk_type(dt.value_type)
        if pa.types.is_struct(dt):
            return any(_walk_type(dt.field(i).type) for i in range(dt.num_fields))
        if pa.types.is_map(dt):
            return _walk_type(dt.key_type) or _walk_type(dt.item_type)
        return False

    return any(_walk_type(field.type) for field in schema)


def _arrow_type_to_odcs_props(dtype: pa.DataType, *, use_v3: bool) -> dict[str, Any]:
    """Map one PyArrow DataType to ODCS v3.2.0 property type fields."""
    dt = _unwrap_dictionary(dtype)

    if pa.types.is_boolean(dt):
        return {
            "logicalType": "boolean",
            "physicalType": "Boolean" if use_v3 else "bool",
        }

    for pred, v2_phys, v3_phys, v3_fmt in _INT_FORMATS:
        if pred(dt):
            if use_v3:
                return {
                    "logicalType": "integer",
                    "physicalType": v3_phys,
                    "logicalTypeOptions": {"format": v3_fmt},
                }
            return {
                "logicalType": "integer",
                "physicalType": v2_phys,
            }

    if pa.types.is_float16(dt) or pa.types.is_float32(dt):
        if use_v3:
            return {
                "logicalType": "number",
                "physicalType": "Float32",
                "logicalTypeOptions": {"format": "f32"},
            }
        return {"logicalType": "number", "physicalType": "float32"}

    if pa.types.is_float64(dt):
        if use_v3:
            return {
                "logicalType": "number",
                "physicalType": "Float64",
                "logicalTypeOptions": {"format": "f64"},
            }
        return {"logicalType": "number", "physicalType": "float64"}

    if pa.types.is_decimal128(dt):
        return {
            "logicalType": "number",
            "physicalType": f"decimal128({dt.precision},{dt.scale})",
        }

    if pa.types.is_decimal256(dt):
        return {
            "logicalType": "number",
            "physicalType": f"decimal256({dt.precision},{dt.scale})",
        }

    if pa.types.is_string(dt) or (hasattr(pa.types, "is_string_view") and pa.types.is_string_view(dt)):
        return {
            "logicalType": "string",
            "physicalType": "Utf8" if use_v3 else "string",
        }

    if pa.types.is_large_string(dt):
        return {
            "logicalType": "string",
            "physicalType": "Utf8" if use_v3 else "large_string",
        }

    if pa.types.is_binary(dt) or (hasattr(pa.types, "is_binary_view") and pa.types.is_binary_view(dt)):
        if use_v3:
            return {
                "logicalType": "string",
                "physicalType": "binary",
                "logicalTypeOptions": {"format": "binary"},
            }
        return {"logicalType": "string", "physicalType": "binary"}

    if pa.types.is_large_binary(dt):
        if use_v3:
            return {
                "logicalType": "string",
                "physicalType": "large_binary",
                "logicalTypeOptions": {"format": "binary"},
            }
        return {"logicalType": "string", "physicalType": "large_binary"}

    if pa.types.is_fixed_size_binary(dt):
        phys = f"fixed[{dt.byte_width}]"
        if use_v3:
            return {
                "logicalType": "string",
                "physicalType": phys,
                "logicalTypeOptions": {"format": "binary"},
            }
        return {"logicalType": "string", "physicalType": phys}

    if pa.types.is_date(dt):
        if use_v3:
            return {
                "logicalType": "date",
                "physicalType": "Date32",
                "logicalTypeOptions": {"format": "yyyy-MM-dd"},
            }
        return {
            "logicalType": "date",
            "physicalType": "date64" if pa.types.is_date64(dt) else "date32",
        }

    if pa.types.is_time(dt):
        is_ns = getattr(dt, "unit", "us") == "ns"
        return {
            "logicalType": "time",
            "logicalTypeOptions": {
                "format": "HH:mm:ss.SSSSSSSSS" if is_ns else "HH:mm:ss.SSSSSS",
                "timezone": False,
            },
        }

    if pa.types.is_timestamp(dt):
        unit = getattr(dt, "unit", "us")
        tz = getattr(dt, "tz", None)
        if use_v3:
            frac = "SSSSSSSSS" if unit == "ns" else "SSSSSS"
            if tz is None:
                return {
                    "logicalType": "timestamp",
                    "logicalTypeOptions": {
                        "format": f"yyyy-MM-dd'T'HH:mm:ss.{frac}",
                        "timezone": False,
                    },
                }
            norm_tz = "UTC" if tz in _V3_UTC_ZONES else str(tz)
            return {
                "logicalType": "timestamp",
                "logicalTypeOptions": {
                    "format": f"yyyy-MM-dd'T'HH:mm:ss.{frac}XXX",
                    "timezone": True,
                    "defaultTimezone": norm_tz,
                },
            }
        unit_name = _UNIT_NAMES.get(unit, "microsecond")
        eff_tz = str(tz) if tz else "UTC"
        return {
            "logicalType": "timestamp",
            "physicalType": f"timestamp<{unit_name},{eff_tz}>",
        }

    if pa.types.is_list(dt) or pa.types.is_large_list(dt) or pa.types.is_fixed_size_list(dt):
        vf = dt.value_field
        item_spec = _arrow_type_to_odcs_props(vf.type, use_v3=use_v3)
        item_spec["required"] = not bool(vf.nullable)
        return {
            "logicalType": "array",
            "items": item_spec,
        }

    if pa.types.is_struct(dt):
        children = []
        for idx in range(dt.num_fields):
            child = dt.field(idx)
            child_spec = _arrow_type_to_odcs_props(child.type, use_v3=use_v3)
            children.append({
                "name": child.name,
                **child_spec,
                "required": not bool(child.nullable),
            })
        return {
            "logicalType": "object",
            "properties": children,
        }

    if pa.types.is_map(dt):
        key_spec = _arrow_type_to_odcs_props(dt.key_type, use_v3=use_v3)
        key_spec["required"] = True
        val_spec = _arrow_type_to_odcs_props(dt.item_type, use_v3=use_v3)
        val_spec["required"] = not bool(dt.item_field.nullable)
        return {
            "logicalType": "map",
            "map": {
                "key": key_spec,
                "value": val_spec,
            },
        }

    raise TypeError(f"Unsupported PyArrow data type for ODCS contract: {dtype!r}")


def build_odcs_contract(
    table_spec: TableSpec,
    arrow_schema: pa.Schema,
    *,
    table_doc: Mapping[str, Any] | None = None,
    version: str = "1.0.0",
    contract_id: str | None = None,
) -> dict[str, Any]:
    """Build an ODCS v3.2.0 DataContract matching the physical Parquet Arrow schema and curated docs."""
    doc = dict(table_doc or {})
    summary = str(doc.get("summary") or "").strip()
    col_docs = doc.get("columns") if isinstance(doc.get("columns"), Mapping) else {}
    use_v3 = _schema_requires_v3_profile(arrow_schema)

    properties: list[dict[str, Any]] = []
    for field in arrow_schema:
        prop: dict[str, Any] = {
            "name": field.name,
            **_arrow_type_to_odcs_props(field.type, use_v3=use_v3),
            "required": not bool(field.nullable),
        }
        col_desc = col_docs.get(field.name)
        if isinstance(col_desc, str) and col_desc.strip():
            prop["description"] = col_desc.strip()
        properties.append(prop)

    declared_names = {prop["name"] for prop in properties}
    if table_spec.is_partitioned and table_spec.partition_keys:
        for pk in table_spec.partition_keys:
            if pk in declared_names:
                continue
            pk_prop: dict[str, Any] = {
                "name": pk,
                "logicalType": "string",
                "physicalType": "Utf8" if use_v3 else "string",
                "required": True,
            }
            pk_desc = col_docs.get(pk)
            if isinstance(pk_desc, str) and pk_desc.strip():
                pk_prop["description"] = pk_desc.strip()
            properties.append(pk_prop)
            declared_names.add(pk)

    schema_obj: dict[str, Any] = {
        "name": table_spec.name,
        "physicalType": "table",
        "logicalType": "object",
        "properties": properties,
    }

    schema_desc_parts: list[str] = []
    if summary:
        schema_desc_parts.append(summary)
    if table_spec.is_partitioned and table_spec.partition_keys:
        part_notes: list[str] = []
        for pk in table_spec.partition_keys:
            pk_desc = col_docs.get(pk)
            if isinstance(pk_desc, str) and pk_desc.strip():
                part_notes.append(f"`{pk}`: {pk_desc.strip()}")
            else:
                part_notes.append(f"`{pk}`")
        schema_desc_parts.append(
            "Hive-partitioned external layout (partition key(s) omitted from physical Parquet files): "
            + "; ".join(part_notes)
        )
        schema_obj["customProperties"] = [
            {
                "property": "hive_partition_keys",
                "value": [
                    {
                        "name": pk,
                        **(
                            {"description": col_docs[pk].strip()}
                            if isinstance(col_docs.get(pk), str) and col_docs[pk].strip()
                            else {}
                        ),
                    }
                    for pk in table_spec.partition_keys
                ],
            }
        ]

    if schema_desc_parts:
        schema_obj["description"] = "\n\n".join(schema_desc_parts)

    eff_id = contract_id or f"urn:ddk:contract:civictechdc-spicy-regs:{table_spec.name}"
    contract: dict[str, Any] = {
        "apiVersion": "v3.2.0",
        "kind": "DataContract",
        "id": eff_id,
        "version": version,
        "status": "active",
        "name": table_spec.name,
        "schema": [schema_obj],
    }
    if summary:
        contract["description"] = {"purpose": summary}
    return contract
