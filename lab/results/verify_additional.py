"""Additional behavioral checks, separate from the instructor test suite.

Run from the repository root: python lab/results/verify_additional.py
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import traceback


sys.dont_write_bytecode = True
REPO = Path(__file__).resolve().parents[2]
WORK_DIR = Path(tempfile.gettempdir())
sys.path.insert(0, str(REPO / "lab" / "src"))

import pipeline_engine as engine
import template as lab


def shipment(shipment_id, amount=100, status="CREATED"):
    return {
        "shipment_id": shipment_id,
        "depot_id": "CUSTOM-DEPOT",
        "cod_amount_vnd": amount,
        "status": status,
    }


def envelope(op, lsn, after=None, before=None):
    return {"op": op, "lsn": lsn, "after": after, "before": before}


def broker_for(records, partitions=6, topic="independent.validation"):
    broker = engine.LocalKafkaBroker()
    broker.create_topic(topic, num_partitions=partitions)
    for record in records:
        broker.produce(topic, key=record["key"], value=record["value"])
    return broker, topic


def assert_raises(expected_exception, action):
    try:
        action()
    except expected_exception:
        return
    raise AssertionError("Expected " + expected_exception.__name__)


def checksum(rows):
    canonical = json.dumps(rows, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def check_max_partition_offsets_and_drain():
    event_path = REPO / "lab" / "raw-data" / "logix_cod_events.jsonl"
    records = [json.loads(line) for line in event_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    broker, topic = broker_for(records)
    group = "max-offset-validation"
    ordered = broker.poll_ordered_by_lsn(topic, group)
    offsets_by_partition = {}
    for message in ordered:
        offsets_by_partition.setdefault(message.partition, []).append(message.offset)
    assert any(offsets != sorted(offsets) for offsets in offsets_by_partition.values()), "Fixture must expose reordered offsets"
    sink = engine.CodSinkTable(mode="merge")
    assert lab.consume_batch_with_sink(broker, topic, group, sink) == len(records)
    for partition, offsets in offsets_by_partition.items():
        assert broker.get_committed_offset(topic, group, partition) == max(offsets) + 1, (partition, offsets)
    assert broker.poll_all_uncommitted(topic, group) == []
    assert lab.consume_batch_with_sink(broker, topic, group, sink) == 0


def check_tombstone_crash_preserves_all_offsets():
    records = [
        {"key": "A", "value": envelope("c", 10, after=shipment("A"))},
        {"key": "A", "value": None},
    ]
    broker, topic = broker_for(records, partitions=1)
    group = "tombstone-crash-validation"
    sink = engine.CodSinkTable(mode="merge")
    assert_raises(engine.SimulatedCrashError, lambda: lab.consume_batch_with_sink(broker, topic, group, sink, crash_after_n=2))
    assert sink.row_count() == 1, "First sink write must survive simulated consumer crash"
    assert broker.get_committed_offset(topic, group, 0) == 0
    assert len(broker.poll_all_uncommitted(topic, group)) == 2
    assert lab.consume_batch_with_sink(broker, topic, group, sink) == 2
    assert sink.row_count() == 1
    assert broker.get_committed_offset(topic, group, 0) == 2

    # Also preserve a preexisting, nonzero checkpoint when a later batch crashes.
    broker.produce(topic, key="A", value=envelope("u", 11, after=shipment("A", 120, "UPDATED")))
    broker.produce(topic, key="A", value=None)
    assert_raises(engine.SimulatedCrashError, lambda: lab.consume_batch_with_sink(broker, topic, group, sink, crash_after_n=2))
    assert broker.get_committed_offset(topic, group, 0) == 2
    assert sink.total_cod_vnd() == 120
    assert lab.consume_batch_with_sink(broker, topic, group, sink) == 2
    assert broker.get_committed_offset(topic, group, 0) == 4


def check_append_delete_and_tombstone_accounting():
    row = shipment("APPEND", 321)
    broker, topic = broker_for([
        {"key": "APPEND", "value": envelope("c", 1, after=row)},
        {"key": "APPEND", "value": envelope("d", 2, before=row)},
        {"key": "APPEND", "value": None},
    ], partitions=1)
    sink = engine.CodSinkTable(mode="append")
    assert lab.consume_batch_with_sink(broker, topic, "append-delete-validation", sink) == 3
    assert sink.row_count() == 1
    assert sink.total_cod_vnd() == 321
    assert broker.get_committed_offset(topic, "append-delete-validation", 0) == 3


def check_snapshot_and_delete_key_fallback():
    row = shipment("SNAPSHOT", 123)
    broker, topic = broker_for([{"key": "SNAPSHOT", "value": envelope("r", 10, after=row)}], partitions=1)
    sink = engine.CodSinkTable(mode="merge")
    group = "snapshot-delete-validation"
    assert lab.consume_batch_with_sink(broker, topic, group, sink) == 1
    assert sink.snapshot_rows() == [dict(row, last_lsn=10)]
    broker.produce(topic, key="SNAPSHOT", value=envelope("d", 11, before=None))
    assert lab.consume_batch_with_sink(broker, topic, group, sink) == 1
    assert sink.row_count() == 0, "Delete with no before image must fall back to message key"


def check_empty_batches():
    broker = engine.LocalKafkaBroker()
    sink = engine.CodSinkTable(mode="merge")
    assert lab.consume_batch_with_sink(broker, "missing-topic", "empty-validation", sink, crash_after_n=1) == 0
    broker.create_topic("empty-topic", num_partitions=2)
    assert lab.consume_batch_with_sink(broker, "empty-topic", "empty-validation", sink) == 0
    assert sink.snapshot_rows() == []


def check_custom_jsonl_blank_lines_and_no_crash_boundary():
    first = shipment("CUSTOM-A", 100)
    second = shipment("CUSTOM-B", 200)
    updated = shipment("CUSTOM-A", 125, "COD_COLLECTED")
    records = [
        {"key": "CUSTOM-A", "value": envelope("r", 21, after=first)},
        {"key": "CUSTOM-B", "value": envelope("c", 22, after=second)},
        {"key": "CUSTOM-A", "value": envelope("u", 23, after=updated, before=first)},
        {"key": "CUSTOM-B", "value": envelope("d", 24, before=second)},
        {"key": "CUSTOM-B", "value": None},
    ]
    with tempfile.TemporaryDirectory(prefix="lab18-events-", dir=str(WORK_DIR)) as temp_dir:
        event_path = Path(temp_dir) / "custom-events.jsonl"
        event_path.write_text("\n\n" + "\n \n".join(json.dumps(record) for record in records) + "\n\n", encoding="utf-8")
        result = lab.run_crash_and_replay_proof(events_path=event_path, crash_after_n=2)
        expected_sha = checksum([dict(updated, last_lsn=23)])
        assert result["golden_count"] == result["merge_count"] == 1
        assert result["golden_total_cod_vnd"] == result["merge_total_cod_vnd"] == 125
        assert result["golden_sha256"] == result["merge_sha256"] == expected_sha
        assert result["merge_matches_golden"] is True
        assert result["append_baseline_count"] == 3
        assert result["append_baseline_total_cod_vnd"] == 425
        assert result["append_count"] == 5
        assert result["append_total_cod_vnd"] == 725
        assert result["replay_extra_rows"] == 2
        beyond = lab.run_crash_and_replay_proof(events_path=event_path, crash_after_n=999)
        assert beyond["merge_matches_golden"] is True
        assert beyond["append_count"] == beyond["append_baseline_count"] == 3
        assert beyond["append_total_cod_vnd"] == beyond["append_baseline_total_cod_vnd"] == 425
        assert beyond["append_sha256"] == beyond["append_baseline_sha256"]
        assert beyond["replay_extra_rows"] == 0
        # append_corrupted is deliberately not assumed for a run that never crashes.


def check_schema_falsey_defaults_and_rejection_versions():
    registry = engine.LocalSchemaRegistry(compatibility="BACKWARD")
    subject = "custom-falsey-defaults"
    field_id = {"name": "shipment_id", "type": "string", "required": True}
    baseline = {"name": "CustomShipment", "fields": [field_id]}
    assert lab.check_schema_evolution_backward(registry, subject, baseline)["registered_version"] == 1
    optional_none = {"name": "CustomShipment", "fields": [field_id, {"name": "note", "type": "string", "required": False, "default": None}]}
    assert lab.check_schema_evolution_backward(registry, subject, optional_none)["registered_version"] == 2
    required_zero = {"name": "CustomShipment", "fields": optional_none["fields"] + [{"name": "fee", "type": "int", "required": True, "default": 0}]}
    accepted = lab.check_schema_evolution_backward(registry, subject, required_zero)
    assert accepted["compatible"] is True
    assert accepted["registered_version"] == 3
    rejected_schema = {"name": "CustomShipment", "fields": required_zero["fields"] + [{"name": "required_new", "type": "string", "required": True}]}
    rejected = lab.check_schema_evolution_backward(registry, subject, rejected_schema)
    assert rejected["compatible"] is False
    assert rejected["registered_version"] is None
    assert "required_new" in rejected["breaking_fields"]
    assert len(registry.get_all_versions(subject)) == 3
    assert registry.get_latest_schema(subject) == required_zero


def check_custom_seed_and_shipment_ids():
    custom_delete = "PARAM-DELETE"
    custom_hop = "PARAM-HOP"
    rows = [dict(shipment(custom_delete, 40), updated_at_ms=1000), dict(shipment(custom_hop, 50), updated_at_ms=2000), dict(shipment("PARAM-KEEP", 60), updated_at_ms=3000)]
    with tempfile.TemporaryDirectory(prefix="lab18-seed-", dir=str(WORK_DIR)) as temp_dir:
        seed_path = Path(temp_dir) / "custom-seed.json"
        seed_path.write_text(json.dumps(rows), encoding="utf-8")
        result = lab.run_delete_visibility_drill(seed_path=seed_path, delete_shipment_id=custom_delete, hop_shipment_id=custom_hop)
    assert sorted(result["batch_shipment_ids"]) == sorted([custom_hop, "PARAM-KEEP"])
    assert result["batch_saw_delete"] is False
    assert result["batch_saw_intermediate_failed"] is False
    assert result["cdc_hop_statuses"] == ["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]
    assert len(result["cdc_delete_events"]) == 1
    assert result["cdc_delete_events"][0]["key"] == custom_delete
    assert result["cdc_delete_events"][0]["value"]["before"]["shipment_id"] == custom_delete
    assert result["tombstone_events"] == [{"key": custom_delete, "value": None}]


def database_snapshot(db):
    return (
        db.get_all_orders(),
        db.get_all_outbox_events(),
        [dict(row) for row in db.conn.execute("SELECT * FROM wal_log ORDER BY lsn").fetchall()],
    )


def check_dict_payload_and_collision_rollback():
    broker = engine.LocalKafkaBroker()
    payload = {"shipment_id": "DICT-PAYLOAD", "status": "CUSTOM", "cod_amount_vnd": 7}
    message = lab.route_outbox_event(broker, {"id": "dict-event", "aggregatetype": "SpecialShipment", "aggregateid": "DICT-PAYLOAD", "type": "SpecialCreated", "payload": payload}, topic_prefix="custom")
    assert message.topic == "custom.outbox.event.SpecialShipment"
    assert message.key == "DICT-PAYLOAD"
    assert message.value == payload
    assert message.headers == {"event_id": "dict-event", "event_type": "SpecialCreated"}
    db = engine.SourceDatabase()
    original = dict(shipment("EXISTING", 17), updated_at_ms=1000)
    assert lab.write_order_and_outbox_atomic(db, original, event_id="already-used") is True
    before = database_snapshot(db)
    new_order = dict(shipment("MUST-ROLL-BACK", 99), updated_at_ms=2000)
    assert_raises(sqlite3.IntegrityError, lambda: lab.write_order_and_outbox_atomic(db, new_order, event_id="already-used"))
    assert database_snapshot(db) == before, "Outbox ID collision must roll back new order and WAL, preserving prior data"
    assert_raises(sqlite3.IntegrityError, lambda: lab.write_order_and_outbox_atomic(db, original, event_id="must-not-exist"))
    assert database_snapshot(db) == before, "Order collision must preserve prior data, outbox and WAL"


def check_slot_zero_noise_and_equal_threshold():
    zero = lab.run_slot_hygiene_drill(wal_alert_threshold_bytes=0, noise_writes=0)
    assert zero["lag_while_paused_bytes"] == 0
    assert zero["alert_triggered"] is False
    assert zero["lag_after_heartbeat_bytes"] == 0
    assert zero["retained_wal_after_drop_bytes"] == 0
    sample = lab.run_slot_hygiene_drill(wal_alert_threshold_bytes=0, noise_writes=3)
    lag = sample["lag_while_paused_bytes"]
    assert lag > 0
    equal = lab.run_slot_hygiene_drill(wal_alert_threshold_bytes=lag, noise_writes=3)
    assert equal["lag_while_paused_bytes"] == lag
    assert equal["alert_triggered"] is False, "Alert threshold comparison must be strictly greater than"
    assert equal["lag_after_heartbeat_bytes"] == equal["retained_wal_after_drop_bytes"] == 0


def main():
    checks = [
        check_max_partition_offsets_and_drain,
        check_tombstone_crash_preserves_all_offsets,
        check_append_delete_and_tombstone_accounting,
        check_snapshot_and_delete_key_fallback,
        check_empty_batches,
        check_custom_jsonl_blank_lines_and_no_crash_boundary,
        check_schema_falsey_defaults_and_rejection_versions,
        check_custom_seed_and_shipment_ids,
        check_dict_payload_and_collision_rollback,
        check_slot_zero_noise_and_equal_threshold,
    ]
    failures = 0
    for check in checks:
        try:
            check()
        except Exception as exc:
            failures += 1
            print("FAIL " + check.__name__ + ": " + type(exc).__name__ + ": " + str(exc), flush=True)
            traceback.print_exc()
        else:
            print("PASS " + check.__name__, flush=True)
    print(str(len(checks) - failures) + "/" + str(len(checks)) + " independent checks passed", flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
