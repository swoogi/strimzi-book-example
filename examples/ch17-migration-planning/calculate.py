#!/usr/bin/env python3
"""Recalculate the hypothetical chapter 17 migration case using binary units."""

from __future__ import annotations

import argparse
import json
import sys
from fractions import Fraction
from pathlib import Path


def decimal(value: Fraction, places: int = 4) -> str:
    return f"{float(value):.{places}f}"


def duration(seconds: Fraction) -> str:
    sign = "-" if seconds < 0 else ""
    seconds = abs(seconds)
    if seconds.denominator != 1:
        return f"{sign}{decimal(seconds, 2)} s"
    total = seconds.numerator
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{sign}{hours:02d}:{minutes:02d}:{secs:02d}"


def gate(name: str, passed: bool, detail: str) -> bool:
    print(f"{name}={'PASS' if passed else 'HOLD'}: {detail}")
    return passed


def reject(message: str) -> int:
    print(f"INPUT=ERROR: {message}", file=sys.stderr)
    return 2


def number(data: dict[str, object], name: str) -> Fraction:
    value = data[name]
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a number")
    return Fraction(str(value))


def positive_integer(data: dict[str, object], name: str) -> int:
    value = data[name]
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input_path", nargs="?", type=Path, default=Path(__file__).with_name("case-input.json"))
    parser.add_argument("--replication-capacity", help="Override planned replication capacity in MiB/s.")
    args = parser.parse_args()
    try:
        data = json.loads(args.input_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return reject("case input must be a JSON object")
        if args.replication_capacity is not None:
            data["planned_replication_capacity_mib_per_second"] = args.replication_capacity
        data.setdefault("source_write_stability_seconds", 120)
        data.setdefault("source_write_stability_starts_after_stop_seconds", 0)
        for name in (
            "partitions",
            "source_brokers",
            "target_brokers",
            "source_replication_factor",
            "target_replication_factor",
        ):
            positive_integer(data, name)
        for name in (
            "measurement_window_minutes",
            "initial_logical_backlog_gib",
            "source_ingress_mib_per_second",
            "planned_replication_capacity_mib_per_second",
            "source_retention_bytes_per_partition_gib",
            "oldest_required_record_remaining_retention_seconds",
            "source_allocated_physical_gib",
            "target_allocated_physical_gib",
            "target_to_source_stored_byte_ratio",
            "planned_source_egress_capacity_mib_per_second",
            "planned_target_ingress_capacity_mib_per_second",
            "planned_mm2_worker_read_write_capacity_mib_per_second",
            "max_occupancy_fraction",
            "upstream_request_body_ingress_mib_per_second",
            "upstream_usable_payload_capacity_mib",
            "target_effective_request_processing_mib_per_second",
            "upstream_pending_retention_seconds",
            "upstream_drain_goal_seconds",
            "source_write_stability_seconds",
        ):
            if number(data, name) <= 0:
                raise ValueError(f"{name} must be greater than zero")
        for name in (
            "validation_seconds",
            "source_consumer_quiescence_lead_seconds",
            "maximum_consumer_unavailable_seconds",
            "source_baseline_egress_mib_per_second",
            "target_baseline_ingress_mib_per_second",
            "largest_partition_initial_gib",
            "largest_partition_ingress_mib_per_second",
            "maximum_residual_lag_mib_at_write_stop",
            "source_write_stability_starts_after_stop_seconds",
            "position_and_data_verification_seconds",
            "client_route_switch_seconds",
            "first_service_confirmation_seconds",
            "final_validation_and_route_seconds",
            "planned_write_stop_seconds",
            "maximum_write_unavailable_seconds",
            "maximum_acknowledged_record_loss",
            "maximum_duplicate_business_effects",
            "upstream_escalation_seconds",
            "upstream_initial_pending_body_mib",
        ):
            if number(data, name) < 0:
                raise ValueError(f"{name} must be zero or greater")
    except (KeyError, ValueError, ZeroDivisionError, OSError) as error:
        return reject(str(error))

    gib_to_mib = 1024
    backlog_mib = number(data, "initial_logical_backlog_gib") * gib_to_mib
    ingress = number(data, "source_ingress_mib_per_second")
    capacity = number(data, "planned_replication_capacity_mib_per_second")
    drain = capacity - ingress

    if drain <= 0:
        return reject(f"effective drain must be positive; capacity {capacity} MiB/s <= ingress {ingress} MiB/s")

    paused_copy_seconds = backlog_mib / capacity
    catch_up_seconds = backlog_mib / drain
    validation_seconds = number(data, "validation_seconds")
    consumer_quiescence_lead_seconds = number(data, "source_consumer_quiescence_lead_seconds")
    maximum_consumer_unavailable_seconds = number(data, "maximum_consumer_unavailable_seconds")
    if consumer_quiescence_lead_seconds > validation_seconds:
        return reject("source_consumer_quiescence_lead_seconds must fit within validation_seconds")
    live_parallel_seconds = catch_up_seconds + validation_seconds
    ingress_during_catchup_mib = ingress * catch_up_seconds
    logical_at_catchup_gib = (backlog_mib + ingress_during_catchup_mib) / gib_to_mib
    logical_at_gate_gib = (backlog_mib + ingress * live_parallel_seconds) / gib_to_mib

    target_rf = number(data, "target_replication_factor")
    source_rf = number(data, "source_replication_factor")
    target_byte_ratio = number(data, "target_to_source_stored_byte_ratio")
    target_physical_at_gate_gib = logical_at_gate_gib * target_byte_ratio * target_rf
    source_physical_at_gate_gib = logical_at_gate_gib * source_rf
    occupancy_limit = number(data, "max_occupancy_fraction")
    if not 0 < occupancy_limit <= 1:
        return reject("max_occupancy_fraction must be greater than zero and at most one")
    target_minimum_allocated_at_gate_gib = target_physical_at_gate_gib / occupancy_limit

    retention_per_partition_gib = number(data, "source_retention_bytes_per_partition_gib")
    retention_cap_logical_gib = retention_per_partition_gib * data["partitions"]
    largest_partition_at_gate_gib = Fraction(str(data["largest_partition_initial_gib"])) + (
        Fraction(str(data["largest_partition_ingress_mib_per_second"])) * live_parallel_seconds / gib_to_mib
    )
    residual_lag_mib = number(data, "maximum_residual_lag_mib_at_write_stop")
    position_and_data_seconds = number(data, "position_and_data_verification_seconds")
    route_switch_seconds = number(data, "client_route_switch_seconds")
    service_confirmation_seconds = number(data, "first_service_confirmation_seconds")
    final_validation_and_route_seconds = number(data, "final_validation_and_route_seconds")
    calculated_final_work = position_and_data_seconds + route_switch_seconds + service_confirmation_seconds
    if calculated_final_work != final_validation_and_route_seconds:
        return reject(
            "final work components must equal final_validation_and_route_seconds; "
            f"{calculated_final_work} != {final_validation_and_route_seconds}"
        )
    final_drain_seconds = residual_lag_mib / capacity
    stability_seconds = number(data, "source_write_stability_seconds")
    stability_start_seconds = number(data, "source_write_stability_starts_after_stop_seconds")
    stability_end_seconds = stability_start_seconds + stability_seconds
    calculated_planned_stop = max(final_drain_seconds, stability_end_seconds) + final_validation_and_route_seconds
    planned_stop = number(data, "planned_write_stop_seconds")
    maximum_stop = number(data, "maximum_write_unavailable_seconds")
    if maximum_stop <= final_validation_and_route_seconds:
        return reject(
            "maximum_write_unavailable_seconds must exceed final_validation_and_route_seconds"
        )
    planned_overlap_seconds = live_parallel_seconds + planned_stop
    maximum_overlap_seconds = live_parallel_seconds + maximum_stop
    planned_consumer_unavailable_seconds = consumer_quiescence_lead_seconds + planned_stop
    calculated_consumer_unavailable_seconds = consumer_quiescence_lead_seconds + calculated_planned_stop
    maximum_calculated_consumer_unavailable_seconds = consumer_quiescence_lead_seconds + maximum_stop
    retention_time_margin_seconds = (
        Fraction(data["oldest_required_record_remaining_retention_seconds"]) - maximum_overlap_seconds
    )

    source_allocated_gib = number(data, "source_allocated_physical_gib")
    target_allocated_gib = number(data, "target_allocated_physical_gib")
    source_cap_occupancy = retention_cap_logical_gib * source_rf / source_allocated_gib
    target_cap_occupancy = retention_cap_logical_gib * target_byte_ratio * target_rf / target_allocated_gib
    combined_allocated_gib = source_allocated_gib + target_allocated_gib
    combined_used_at_gate_gib = source_physical_at_gate_gib + target_physical_at_gate_gib

    request_body_ingress = number(data, "upstream_request_body_ingress_mib_per_second")
    initial_pending_body = number(data, "upstream_initial_pending_body_mib")
    upstream_usable_capacity = number(data, "upstream_usable_payload_capacity_mib")
    target_request_processing = number(data, "target_effective_request_processing_mib_per_second")
    pending_retention_seconds = number(data, "upstream_pending_retention_seconds")
    escalation_seconds = number(data, "upstream_escalation_seconds")
    drain_goal_seconds = number(data, "upstream_drain_goal_seconds")
    planned_pending_body_mib = initial_pending_body + request_body_ingress * planned_stop
    maximum_pending_body_mib = initial_pending_body + request_body_ingress * maximum_stop
    pending_headroom_mib = upstream_usable_capacity - maximum_pending_body_mib
    request_net_drain = target_request_processing - request_body_ingress
    pending_drain_seconds = (
        maximum_pending_body_mib / request_net_drain if request_net_drain > 0 else None
    )
    latest_drain_and_stability_end = maximum_stop - final_validation_and_route_seconds
    minimum_capacity_for_stop = residual_lag_mib / latest_drain_and_stability_end
    source_baseline_egress = number(data, "source_baseline_egress_mib_per_second")
    target_baseline_ingress = number(data, "target_baseline_ingress_mib_per_second")
    required_source_egress = source_baseline_egress + capacity
    required_target_ingress = target_baseline_ingress + capacity
    planned_source_egress = number(data, "planned_source_egress_capacity_mib_per_second")
    planned_target_ingress = number(data, "planned_target_ingress_capacity_mib_per_second")
    planned_worker_io = number(data, "planned_mm2_worker_read_write_capacity_mib_per_second")

    print(f"case_id={data['case_id']}")
    print("unit_basis=1 GiB = 1024 MiB; rates are compressed leader-log bytes per second")
    print("timing_basis=the write-stop plan budgets until both producer and shipping confirmations; compare the actual SLA clocks separately")
    print(f"target_to_source_stored_byte_ratio={decimal(target_byte_ratio)}")
    print(f"maximum_occupancy_fraction={decimal(occupancy_limit)}")
    print(f"backlog={backlog_mib} MiB ({data['initial_logical_backlog_gib']} GiB logical)")
    print(f"net_drain={drain} MiB/s")
    print(f"paused_source_copy_lower_bound={duration(paused_copy_seconds)}")
    print(f"live_catch_up={duration(catch_up_seconds)}")
    print(f"logical_at_catch_up={decimal(logical_at_catchup_gib)} GiB")
    print(f"parallel_through_live_validation={duration(live_parallel_seconds)}")
    print(f"source_consumer_quiescence_lead_within_live_validation={duration(consumer_quiescence_lead_seconds)}")
    print(f"planned_consumer_unavailable={duration(planned_consumer_unavailable_seconds)}")
    print(f"calculated_consumer_unavailable={duration(calculated_consumer_unavailable_seconds)}")
    print(f"maximum_consumer_unavailable={duration(maximum_consumer_unavailable_seconds)}")
    print(f"planned_overlap_through_write_stop={duration(planned_overlap_seconds)}")
    print(f"maximum_overlap_through_write_stop={duration(maximum_overlap_seconds)}")
    print(f"logical_at_gate={decimal(logical_at_gate_gib)} GiB")
    print(f"target_physical_used_at_gate={decimal(target_physical_at_gate_gib)} GiB")
    print(f"target_minimum_allocated_at_gate_for_occupancy_limit={decimal(target_minimum_allocated_at_gate_gib)} GiB")
    print(f"largest_partition_at_gate={decimal(largest_partition_at_gate_gib)} GiB")
    print(f"retention_time_margin={duration(retention_time_margin_seconds)}")
    print(f"combined_physical_used_at_gate={decimal(combined_used_at_gate_gib)} GiB")
    print(f"combined_allocated_during_overlap={decimal(combined_allocated_gib)} GiB ({decimal(combined_allocated_gib / 1024)} TiB)")
    print("kafka_accepted_ingress_during_write_stop=0 MiB")
    print(f"maximum_residual_lag_at_write_stop={residual_lag_mib} MiB")
    print(f"final_drain={duration(final_drain_seconds)}")
    print(f"source_write_stability_window={duration(stability_seconds)}")
    print(f"source_write_stability_starts_after_stop={duration(stability_start_seconds)}")
    print(f"source_write_stability_ends_after_stop={duration(stability_end_seconds)}")
    print(f"position_and_data_verification={duration(position_and_data_seconds)}")
    print(f"client_route_switch={duration(route_switch_seconds)}")
    print(f"first_service_confirmation={duration(service_confirmation_seconds)}")
    print(f"final_validation_and_route={duration(final_validation_and_route_seconds)}")
    print(f"planned_write_stop_budget={duration(planned_stop)}")
    print(f"calculated_write_stop={duration(calculated_planned_stop)}")
    print(f"maximum_write_unavailable={duration(maximum_stop)}")
    print(f"latest_drain_and_stability_end={duration(latest_drain_and_stability_end)}")
    print(f"minimum_capacity_for_maximum_write_unavailable={decimal(minimum_capacity_for_stop, 7)} MiB/s")
    print(f"required_source_egress={decimal(required_source_egress)} MiB/s")
    print(f"required_target_ingress={decimal(required_target_ingress)} MiB/s")
    print(f"required_mm2_worker_read_write={decimal(capacity)} MiB/s each")
    print(f"planned_network_floors=source_egress:{decimal(planned_source_egress)},target_ingress:{decimal(planned_target_ingress)},mm2_read_write:{decimal(planned_worker_io)} MiB/s")
    print("upstream_unit_basis=uncompressed durable request-body MiB, separate from Kafka compressed log MiB")
    print(f"upstream_initial_pending_body={decimal(initial_pending_body)} MiB; admission assumes zero unresolved and uncertain requests before write stop")
    print(f"upstream_request_body_ingress={decimal(request_body_ingress)} MiB/s")
    print(f"planned_upstream_pending_body={decimal(planned_pending_body_mib)} MiB")
    print(f"maximum_window_upstream_pending_body={decimal(maximum_pending_body_mib)} MiB")
    print(f"upstream_usable_payload_capacity={decimal(upstream_usable_capacity)} MiB")
    print(f"upstream_capacity_headroom_at_maximum={decimal(pending_headroom_mib)} MiB")
    print(f"target_effective_request_processing={decimal(target_request_processing)} MiB/s")
    print(f"upstream_net_drain={decimal(request_net_drain)} MiB/s")
    print(f"upstream_maximum_backlog_drain={duration(pending_drain_seconds) if pending_drain_seconds is not None else 'unbounded'}")
    print(f"upstream_pending_retention={duration(pending_retention_seconds)}")
    print(f"upstream_escalation={duration(escalation_seconds)}")
    print(f"upstream_drain_goal={duration(drain_goal_seconds)}")

    checks = [
        gate("POSITIVE_DRAIN", drain > 0, f"{capacity} - {ingress} = {drain} MiB/s"),
        gate(
            "RETENTION_TIME",
            retention_time_margin_seconds > 0,
            f"remaining margin {duration(retention_time_margin_seconds)}",
        ),
        gate(
            "RETENTION_BYTES_WORST_PARTITION",
            largest_partition_at_gate_gib < retention_per_partition_gib,
            f"{decimal(largest_partition_at_gate_gib)} < {retention_per_partition_gib} GiB",
        ),
        gate(
            "SOURCE_CAPACITY_AT_RETENTION_CAP",
            source_cap_occupancy <= occupancy_limit,
            f"occupancy {decimal(source_cap_occupancy * 100, 2)}% <= {decimal(occupancy_limit * 100, 2)}%",
        ),
        gate(
            "TARGET_CAPACITY_AT_RETENTION_CAP",
            target_cap_occupancy <= occupancy_limit,
            f"occupancy {decimal(target_cap_occupancy * 100, 2)}% <= {decimal(occupancy_limit * 100, 2)}%",
        ),
        gate(
            "WRITE_STOP",
            calculated_planned_stop == planned_stop and planned_stop <= maximum_stop,
            f"max(drain {duration(final_drain_seconds)}, stability ends at {duration(stability_end_seconds)}) "
            f"+ final work {duration(final_validation_and_route_seconds)} "
            f"= calculated {duration(calculated_planned_stop)}; "
            f"plan budget {duration(planned_stop)}; allowed {duration(maximum_stop)}",
        ),
        gate(
            "NETWORK_CAPACITY",
            planned_source_egress >= required_source_egress
            and planned_target_ingress >= required_target_ingress
            and planned_worker_io >= capacity,
            f"source {decimal(planned_source_egress)} >= {decimal(required_source_egress)}, "
            f"target {decimal(planned_target_ingress)} >= {decimal(required_target_ingress)}, "
            f"worker {decimal(planned_worker_io)} >= {decimal(capacity)} MiB/s",
        ),
        gate(
            "CONSUMER_UNAVAILABLE",
            planned_consumer_unavailable_seconds <= maximum_consumer_unavailable_seconds
            and calculated_consumer_unavailable_seconds <= maximum_consumer_unavailable_seconds
            and maximum_calculated_consumer_unavailable_seconds == maximum_consumer_unavailable_seconds,
            f"planned {duration(consumer_quiescence_lead_seconds)} + {duration(planned_stop)} "
            f"= {duration(planned_consumer_unavailable_seconds)}; calculated "
            f"{duration(calculated_consumer_unavailable_seconds)}; maximum "
            f"{duration(consumer_quiescence_lead_seconds)} + {duration(maximum_stop)} "
            f"= allowed {duration(maximum_consumer_unavailable_seconds)}",
        ),
        gate(
            "UPSTREAM_INITIAL_STATE",
            initial_pending_body == 0,
            f"initial pending body {decimal(initial_pending_body)} MiB = 0; unresolved and uncertain IDs must also be zero",
        ),
        gate(
            "UPSTREAM_CAPACITY",
            upstream_usable_capacity >= maximum_pending_body_mib,
            f"usable {decimal(upstream_usable_capacity)} >= maximum pending {decimal(maximum_pending_body_mib)} MiB",
        ),
        gate(
            "UPSTREAM_DRAIN",
            request_net_drain > 0 and pending_drain_seconds is not None and pending_drain_seconds <= drain_goal_seconds,
            f"effective {decimal(target_request_processing)} - new requests {decimal(request_body_ingress)} "
            f"= net {decimal(request_net_drain)} MiB/s; maximum backlog drains in "
            f"{duration(pending_drain_seconds) if pending_drain_seconds is not None else 'unbounded'} <= {duration(drain_goal_seconds)}",
        ),
        gate(
            "UPSTREAM_RETENTION",
            pending_drain_seconds is not None
            and pending_retention_seconds >= maximum_stop + pending_drain_seconds
            and 0 < escalation_seconds < pending_retention_seconds,
            f"retention {duration(pending_retention_seconds)} >= stop + drain "
            f"{duration(maximum_stop + pending_drain_seconds) if pending_drain_seconds is not None else 'unbounded'}; "
            f"escalation {duration(escalation_seconds)} before retention",
        ),
    ]
    print(f"ARITHMETIC={'PASS' if all(checks) else 'HOLD'}")
    print("MIGRATION_DECISION=HOLD_UNTIL_REHEARSAL")
    print("reason=source write fence and stability, network, authentication, sustained replication and request-processing capacity, durable pending requests, uncertain-ACK ledger reconciliation, record equality, inactive-group offset, first expected event and durable idempotent business effect remain runtime gates")
    return 0 if all(checks) else 1


if __name__ == "__main__":
    raise SystemExit(main())
