"""LAB 18 — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Seven functions implement the five Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """Demonstrate that nightly batch misses hard-delete & intermediate states,
    while log-based CDC emits intermediate updates, delete event (op='d'), and tombstone (value=None).

    Expected return keys:
        - batch_shipment_ids: List[str]
        - batch_saw_delete: bool  (should be False)
        - batch_saw_intermediate_failed: bool  (should be False)
        - cdc_delete_events: List[Dict[str, Any]]  (events with op == 'd' for delete_shipment_id)
        - tombstone_events: List[Dict[str, Any]]  (events with key == delete_shipment_id and value is None)
        - cdc_hop_statuses: List[str]  (ordered statuses captured in WAL for hop_shipment_id)
    """
    path = Path(seed_path) if seed_path is not None else RAW_DATA_DIR / "logix_shipments_seed.json"
    shipments = json.loads(path.read_text(encoding="utf-8"))
    db = SourceDatabase()
    try:
        slot = "logix_m1_slot"
        db.create_replication_slot(slot, start_lsn=0)
        for shipment in shipments:
            db.insert_shipment(shipment)

        last_ts = max((int(row.get("updated_at_ms", 0)) for row in shipments), default=0)
        for step, status in enumerate(("IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"), start=1):
            db.update_shipment_status(hop_shipment_id, status, last_ts + step * 1000)
        db.hard_delete_shipment(delete_shipment_id, last_ts + 4000)

        batch = db.extract_nightly_batch(since_ts_ms=0)
        events = db.read_cdc_events(slot, include_tombstones=True, advance_slot=True)
        batch_ids = [row["shipment_id"] for row in batch]
        # A tombstone has no envelope: check its value before reading op/after.
        changes = [event for event in events if isinstance(event["value"], dict)]
        return {
            "batch_shipment_ids": batch_ids,
            "batch_saw_delete": delete_shipment_id in batch_ids,
            "batch_saw_intermediate_failed": any(
                row["shipment_id"] == hop_shipment_id and row["status"] == "DELIVERY_FAILED"
                for row in batch
            ),
            "cdc_delete_events": [
                event for event in changes
                if event["key"] == delete_shipment_id and event["value"]["op"] == "d"
            ],
            "tombstone_events": [
                event for event in events
                if event["key"] == delete_shipment_id and event["value"] is None
            ],
            "cdc_hop_statuses": [
                event["value"]["after"]["status"] for event in changes
                if event["key"] == hop_shipment_id and event["value"]["after"] is not None
            ],
        }
    finally:
        db.conn.close()


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """Insert order into `cod_shipments` and outbox record into `outbox_events`
    inside ONE atomic SQLite transaction (`with db.transaction():`).

    If `fail_after_order=True`, raise RuntimeError AFTER inserting the order and BEFORE
    inserting the outbox record so the transaction rolls back BOTH writes.
    Return True on commit.
    """
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError("Simulated mid-tx failure")
        db.insert_outbox_event({
            "id": event_id,
            "aggregatetype": "Shipment",
            "aggregateid": order["shipment_id"],
            "type": event_type,
            "payload": order,
        })
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """Simulate Debezium Outbox Event Router SMT.

    Routing rules:
        - Destination topic: f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
        - Kafka message key: outbox_record["aggregateid"] (guarantees per-shipment partition ordering)
        - Kafka message value: parsed JSON dict from outbox_record["payload"]
        - Headers: {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    """
    payload = outbox_record["payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)
    return broker.produce(
        topic=f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}",
        key=str(outbox_record["aggregateid"]),
        value=payload,
        headers={"event_id": outbox_record["id"], "event_type": outbox_record["type"]},
    )


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """Consume uncommitted messages from `broker` (in LSN order via `poll_ordered_by_lsn`)
    and apply them to `sink` using at-least-once semantics (write sink BEFORE committing offset).

    Requirements:
        1. Safely skip tombstone records (`msg.value is None`).
        2. For sink.mode == 'merge':
           - op in ('c', 'u', 'r'): call sink.upsert_shipment(...) using `after` fields + `lsn`
           - op == 'd': call sink.delete_shipment(shipment_id, lsn)
        3. For sink.mode == 'append':
           - op in ('c', 'u', 'r'): call sink.append_shipment(...) using `after` fields + `lsn`
           - op == 'd': ignore (append-only sink cannot delete existing rows)
        4. If `crash_after_n` is set and processed_count == crash_after_n:
           raise SimulatedCrashError(...) BEFORE committing offsets!
        5. After the batch completes without crashing, commit the next offset (`msg.offset + 1`)
           for every touched partition.
        6. Return number of processed messages.
    """
    processed = 0
    next_offsets: Dict[int, int] = {}
    for msg in broker.poll_ordered_by_lsn(topic, group_id):
        # LSN sorting can reorder offsets within a partition, so retain the maximum.
        next_offsets[msg.partition] = max(next_offsets.get(msg.partition, 0), msg.offset + 1)
        value = msg.value
        if value is not None:
            op = value["op"]
            lsn = int(value["lsn"])
            if op in ("c", "u", "r"):
                after = value["after"]
                fields = {
                    "shipment_id": after["shipment_id"],
                    "depot_id": after["depot_id"],
                    "cod_amount_vnd": int(after["cod_amount_vnd"]),
                    "status": after["status"],
                    "lsn": lsn,
                }
                if sink.mode == "merge":
                    sink.upsert_shipment(**fields)
                else:
                    sink.append_shipment(**fields)
            elif op == "d" and sink.mode == "merge":
                shipment_id = (value.get("before") or {}).get("shipment_id", msg.key)
                sink.delete_shipment(shipment_id, lsn)

        # Tombstones and ignored append deletes still consume Kafka offsets.
        processed += 1
        if crash_after_n is not None and processed == crash_after_n:
            raise SimulatedCrashError(f"Consumer crashed after {processed} messages before offset commit")

    # Sink writes are durable first. A failed batch leaves every offset unchanged.
    for partition, next_offset in next_offsets.items():
        broker.commit_offset(topic, group_id, partition, next_offset)
    return processed


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """Run the primary LAB 18 grading proof on `raw-data/logix_cod_events.jsonl`:
    1. Golden Run (Merge Sink, no crash) -> golden_count, golden_total_cod_vnd, golden_sha256
    2. Crash-and-Replay on Merge Sink (crash after `crash_after_n` msgs before offset commit,
       catch SimulatedCrashError, then replay from prior uncommitted offsets) -> merge_* metrics
    3. Append WITHOUT crash -> append_baseline_* control metrics
    4. Crash-and-Replay on Append Sink -> append_* metrics and replay_extra_rows

    Expected return keys:
        - golden_count: int
        - golden_total_cod_vnd: int
        - golden_sha256: str
        - merge_count: int
        - merge_total_cod_vnd: int
        - merge_sha256: str
        - merge_matches_golden: bool
        - append_count: int
        - append_total_cod_vnd: int
        - append_sha256: str
        - append_corrupted: bool
        - append_baseline_count: int (same append workload, no crash)
        - append_baseline_total_cod_vnd: int
        - append_baseline_sha256: str
        - replay_extra_rows: int (append_count - append_baseline_count)
    """
    path = Path(events_path) if events_path is not None else RAW_DATA_DIR / "logix_cod_events.jsonl"
    events = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    topic = "logix.public.cod_shipments"

    def run_control(mode: str, crash_at: Optional[int]) -> Dict[str, Any]:
        # Each control starts from an independent broker, consumer group and sink.
        broker = LocalKafkaBroker()
        broker.create_topic(topic, num_partitions=6)
        for event in events:
            broker.produce(topic, key=event["key"], value=event["value"])
        sink = CodSinkTable(mode=mode)
        try:
            try:
                consume_batch_with_sink(broker, topic, "logix-proof", sink, crash_after_n=crash_at)
            except SimulatedCrashError:
                # Reuse the sink and offsets left by the crash, with fault injection disabled.
                consume_batch_with_sink(broker, topic, "logix-proof", sink)
            return {
                "count": sink.row_count(),
                "total_cod_vnd": sink.total_cod_vnd(),
                "sha256": sink.sha256_checksum(),
            }
        finally:
            sink.conn.close()

    golden = run_control("merge", None)
    merge = run_control("merge", crash_after_n)
    append_baseline = run_control("append", None)
    append = run_control("append", crash_after_n)
    return {
        **{f"golden_{key}": value for key, value in golden.items()},
        **{f"merge_{key}": value for key, value in merge.items()},
        "merge_matches_golden": merge == golden,
        **{f"append_{key}": value for key, value in append.items()},
        # This flag compares the append materialization with the golden current state.
        "append_corrupted": append != golden,
        **{f"append_baseline_{key}": value for key, value in append_baseline.items()},
        "replay_extra_rows": append["count"] - append_baseline["count"],
    }


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """Simulate stopped connector -> WAL retention alert -> recovery via heartbeat & drop slot.

    Steps:
        1. Create SourceDatabase and replication slot "logix_cod_slot" at LSN 0.
        2. Pause connector (`pause_connector`), then generate non-CDC WAL load (`write_noise_events`).
        3. Measure `lag_while_paused_bytes` and check `alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes`.
        4. Recovery A (Heartbeat): `resume_connector` -> `emit_heartbeat` -> measure `lag_after_heartbeat_bytes`.
        5. Recovery B (Long-term stop): `drop_replication_slot` -> `reclaim_wal` -> measure `retained_wal_after_drop_bytes`.
    """
    db = SourceDatabase()
    try:
        slot = "logix_cod_slot"
        db.create_replication_slot(slot, start_lsn=0)
        db.pause_connector(slot)
        db.write_noise_events(count=noise_writes, bytes_each=4096)
        lag_paused = db.get_slot_lag_bytes(slot)

        db.resume_connector(slot)
        db.emit_heartbeat(slot)
        lag_after_heartbeat = db.get_slot_lag_bytes(slot)

        db.drop_replication_slot(slot)
        db.reclaim_wal()
        return {
            "lag_while_paused_bytes": lag_paused,
            "alert_triggered": lag_paused > wal_alert_threshold_bytes,
            "lag_after_heartbeat_bytes": lag_after_heartbeat,
            "retained_wal_after_drop_bytes": db.total_retained_wal_bytes(),
        }
    finally:
        db.conn.close()


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """Validate `candidate_schema` against the latest registered schema under BACKWARD compatibility.

    BACKWARD rules (new consumer reading old producer data):
        - If no previous schema exists for `subject`: compatible=True, register and return.
        - Adding a new field WITH a `"default"` key (or `required=False` with default): ALLOWED.
        - Adding a new field WITHOUT `"default"` when `required=True`: BREAKING (reject).
        - Changing an existing field's `"type"`: BREAKING (reject).
        - If compatible, register via `registry.register_raw(subject, candidate_schema)`.

    Expected return keys:
        - compatible: bool
        - registered_version: Optional[int]
        - breaking_fields: List[str]
        - reasons: List[str]
    """
    previous = registry.get_latest_schema(subject)
    breaking_fields: List[str] = []
    reasons: List[str] = []
    if previous is not None:
        previous_fields = {field["name"]: field for field in previous["fields"]}
        for field in candidate_schema["fields"]:
            name = field["name"]
            if name not in previous_fields:
                # Presence of the default key matters: None, zero and False are valid defaults.
                if field.get("required", False) and "default" not in field:
                    breaking_fields.append(name)
                    reasons.append(f"New required field '{name}' has no default for old records")
            elif field.get("type") != previous_fields[name].get("type"):
                breaking_fields.append(name)
                reasons.append(
                    f"Field '{name}' changes type from {previous_fields[name].get('type')!r} "
                    f"to {field.get('type')!r}"
                )

    compatible = not breaking_fields
    return {
        "compatible": compatible,
        "registered_version": registry.register_raw(subject, candidate_schema) if compatible else None,
        "breaking_fields": breaking_fields,
        "reasons": reasons,
    }


def main() -> None:
    """Run every milestone and print measured evidence, including all four M3 controls."""
    print("=== LAB 18 Smoke Run ===")
    m1 = run_delete_visibility_drill()
    print("[M1 Delete Visibility]")
    print(json.dumps(m1, ensure_ascii=False, indent=2))

    db = SourceDatabase()
    failed_db = SourceDatabase()
    try:
        order = {
            "shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG",
            "cod_amount_vnd": 100000, "status": "CREATED", "updated_at_ms": 1764665100000,
        }
        committed = write_order_and_outbox_atomic(db, order, event_id="evt-smoke-1")
        message = route_outbox_event(LocalKafkaBroker(), db.get_all_outbox_events()[0])
        failure_raised = False
        try:
            write_order_and_outbox_atomic(failed_db, order, "evt-smoke-fail", fail_after_order=True)
        except RuntimeError:
            failure_raised = True
        print("[M2 Outbox Atomic and Routing]")
        print(json.dumps({
            "committed": committed,
            "orders_after_commit": len(db.get_all_orders()),
            "outbox_after_commit": len(db.get_all_outbox_events()),
            "failure_raised": failure_raised,
            "orders_after_rollback": len(failed_db.get_all_orders()),
            "outbox_after_rollback": len(failed_db.get_all_outbox_events()),
            "routed_message": vars(message),
        }, ensure_ascii=False, indent=2))
    finally:
        db.conn.close()
        failed_db.conn.close()

    m3 = run_crash_and_replay_proof()
    print("[M3 Crash and Replay: Four Controls]")
    print(json.dumps(m3, ensure_ascii=False, indent=2))

    m4 = run_slot_hygiene_drill()
    print("[M4 Slot Hygiene]")
    print(json.dumps(m4, ensure_ascii=False, indent=2))

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    schemas = json.loads(schema_file.read_text(encoding="utf-8"))
    reg = LocalSchemaRegistry(compatibility="BACKWARD")
    print("[M5 Schema BACKWARD]")
    for name in ("v1_baseline", "v2_additive_with_default", "v3_breaking_required_no_default", "v4_breaking_type_change"):
        result = check_schema_evolution_backward(reg, schemas["subject"], schemas[name])
        print(json.dumps({"candidate": name, **result}, ensure_ascii=False))
    print(f"Accepted registry versions: {len(reg.get_all_versions(schemas['subject']))}")
    print("=== End LAB 18 Smoke Run ===")


if __name__ == "__main__":
    main()
