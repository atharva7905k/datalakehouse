"""Typed construction images and lossless references to each registered Bronze event."""
import base64
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json

import pyarrow as pa

UTC = pa.timestamp("us", tz="UTC")
I64, I32, TEXT = pa.int64(), pa.int32(), pa.string()
FIELDS = {
    "projects": dict(project_id=I64, project_name=TEXT, city=TEXT, created_at=UTC),
    "floors": dict(floor_id=I64, project_id=I64, floor_number=I32, area_sqft=pa.decimal128(12, 2),
                   status=TEXT, created_at=UTC, construction_started_at=UTC, completed_at=UTC,
                   sold_at=UTC, booked_rate_id=I64, booked_inr=pa.decimal128(26, 2)),
    "rate_cards": dict(rate_id=I64, city=TEXT, inr_per_sqft=pa.decimal128(14, 2), effective_from=UTC),
}
PK = {"projects": "project_id", "floors": "floor_id", "rate_cards": "rate_id"}
NULLABLE = {"construction_started_at", "completed_at", "sold_at", "booked_rate_id", "booked_inr"}
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def instant(value):
    dt = datetime.fromisoformat(value)
    require(dt.utcoffset() is not None, "Timestamp needs an explicit UTC offset")
    return dt.astimezone(timezone.utc)


def history_schema(table):
    image = pa.struct(list(FIELDS[table].items()))
    return pa.schema(dict(entity_id=I64, op=TEXT, before_image=image, after_image=image,
                          topic=TEXT, partition_id=I32, kafka_offset=I64, kafka_time=UTC,
                          source_time=UTC, capture_time=UTC, source_lsn=I64, tx_id=I64,
                          snapshot=TEXT, envelope_metadata=TEXT, bronze_key=TEXT, bronze_sha256=TEXT))


def validate_schema(fields, types):
    require(len(fields) == len(types) and {f["field"] for f in fields} == set(types), "Unknown row schema")
    for f in fields:
        name = f["field"]
        typ = types[name]
        wire = {I64: "int64", I32: "int32"}.get(typ, "string")
        logical = ("io.debezium.time.ZonedTimestamp" if typ == UTC else
                   "io.debezium.data.Enum" if name in ("city", "status") else None)
        require((f["type"], f.get("name"), f["optional"]) == (wire, logical, name in NULLABLE),
                f"Incompatible schema for {name}")


def image(table, raw, key):
    if raw is None:
        return None
    require(set(raw) == set(FIELDS[table]) and raw[PK[table]] == key, "Row schema or identity mismatch")
    result = raw.copy()
    for name, typ in FIELDS[table].items():
        val = raw[name]
        if val is None:
            require(name in NULLABLE, f"Missing {name}")
        elif typ == UTC:
            result[name] = instant(val)
        elif pa.types.is_decimal(typ):
            require(isinstance(val, str), "Expected exact decimal string")
            d = Decimal(val)
            require(d.is_finite() and d == d.quantize(Decimal(".01")), "Invalid monetary/area precision")
            result[name] = d
        else:
            require(type(val) is (str if typ == TEXT else int), f"Invalid type for {name}")
    return result


def decode(raw, topic, offset, key, digest, cluster, topic_id):
    table = topic.rsplit(".", 1)[1]
    b = json.loads(raw)
    require((b["version"], b["cluster_id"], b["topic_id"], b["topic"], b["partition"], b["offset"])
            == (1, cluster, topic_id, topic, 0, offset), "Bronze record identity mismatch")
    k = json.loads(base64.b64decode(b["key_b64"], validate=True))
    pk = PK[table]
    require(k["schema"]["name"] == topic + ".Key" and set(k["payload"]) == {pk}, "Invalid CDC key")
    validate_schema(k["schema"]["fields"], {pk: I64})
    entity = k["payload"][pk]
    require(type(entity) is int, "Invalid primary key")
    row = dict(entity_id=entity, op="tombstone", before_image=None, after_image=None,
               topic=topic, partition_id=0, kafka_offset=offset,
               kafka_time=EPOCH + timedelta(milliseconds=b["timestamp_ms"]),
               source_time=None, capture_time=None, source_lsn=None, tx_id=None, snapshot=None,
               envelope_metadata=None, bronze_key=key, bronze_sha256=digest)
    if b["value_b64"] is None:
        return row
    value = json.loads(base64.b64decode(b["value_b64"], validate=True))
    require(value["schema"]["name"] == topic + ".Envelope", "Unexpected Debezium envelope")
    fields = {f["field"]: f for f in value["schema"]["fields"]}
    for side in ("before", "after"):
        validate_schema(fields[side]["fields"], FIELDS[table])
    payload = value["payload"]
    op, src = payload["op"], payload["source"]
    require((src["name"], src["db"], src["schema"], src["table"], src["connector"]) ==
            ("buildco", "construction", "construction", table, "postgresql"), "Unexpected event source")
    shape = (payload["before"] is not None, payload["after"] is not None)
    require({"r": (False, True), "c": (False, True), "u": (True, True), "d": (True, False)}.get(op) == shape,
            "Invalid operation or before/after image")
    require((op == "r") == (src["snapshot"] != "false"), "Unexpected snapshot flag")
    row.update(op=op, before_image=image(table, payload["before"], entity),
               after_image=image(table, payload["after"], entity), source_lsn=src["lsn"],
               source_time=EPOCH + timedelta(microseconds=src["ts_us"]),
               capture_time=EPOCH + timedelta(microseconds=payload["ts_us"]),
               tx_id=src["txId"], snapshot=src["snapshot"],
               envelope_metadata=json.dumps({k:v for k,v in payload.items() if k not in ("before", "after")},
                                            sort_keys=True, separators=(",", ":")))
    return row
