from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

UTC = timezone.utc
IST = ZoneInfo("Asia/Kolkata")

# Oracle's Always Free outbound transfer allowance is 10 TB/month,
# represented by the OCI usage meter in gigabytes transferred per month.
OUTBOUND_GB_LIMIT = 10_000.0
BLOCK_VOLUME_GB_LIMIT = 200.0

_CACHE: dict[str, Any] | None = None
_CACHE_AT = 0.0
_CACHE_TTL_SECONDS = 300


def _next_month_start(now: datetime) -> datetime:
    now = now.astimezone(UTC)
    if now.month == 12:
        return datetime(now.year + 1, 1, 1, tzinfo=UTC)
    return datetime(now.year, now.month + 1, 1, tzinfo=UTC)


def _is_hour_unit(unit: str) -> bool:
    value = unit.lower().replace("-", " ").replace("_", " ")
    return "hour" in value or " hr" in f" {value}" or value.endswith("hrs")


def _usage_row_text(row: Any) -> str:
    values = (
        getattr(row, "sku_name", None),
        getattr(row, "sku_part_number", None),
        getattr(row, "shape", None),
        getattr(row, "service", None),
        getattr(row, "platform", None),
    )
    return " ".join(str(value or "") for value in values).lower()


def _is_e2_micro(row: Any) -> bool:
    """Match the exact E2 Micro SKU returned by OCI for this tenancy."""
    return "virtual machine standard - e2 micro" in str(
        getattr(row, "sku_name", None) or ""
    ).lower()


def _row_unit(row: Any) -> str:
    return str(getattr(row, "unit", None) or "")


def _to_gb(quantity: float, unit: str) -> float | None:
    normalized = unit.lower().replace(" ", "").replace("-", "")
    if normalized in {"gb", "gigabyte", "gigabytes", "gbmonth", "gbmonths"}:
        # OCI labels outbound transfer as "GB Months"; its pricing metric is
        # gigabytes of outbound data transfer per month.
        return quantity
    if normalized in {"tb", "terabyte", "terabytes"}:
        return quantity * 1000.0
    if normalized in {"mb", "megabyte", "megabytes"}:
        return quantity / 1000.0
    if normalized in {"byte", "bytes", "b"}:
        return quantity / 1_000_000_000.0
    return None


def _metric(rows: list[Any], predicate, limit: float, unit: str, convert=None) -> dict[str, float | str] | None:
    matched = []
    for row in rows:
        if not predicate(row):
            continue
        try:
            quantity = float(getattr(row, "computed_quantity"))
        except (TypeError, ValueError, AttributeError):
            continue
        source_unit = _row_unit(row)
        converted = convert(quantity, source_unit) if convert else quantity
        if converted is not None:
            matched.append(float(converted))

    if not matched:
        return None

    used = sum(matched)
    return {
        "used": used,
        "limit": limit,
        "remaining": max(0.0, limit - used),
        "percent": (used / limit * 100.0) if limit else 0.0,
        "unit": unit,
    }


def _load_oci_client():
    try:
        import oci
    except ImportError as exc:
        raise RuntimeError("OCI Python SDK is not installed") from exc

    auth_type = os.getenv("OCI_AUTH_TYPE", "config_file").strip().lower()
    tenancy_id = os.getenv("OCI_TENANCY_OCID", "").strip()
    region_override = os.getenv("OCI_REGION", "").strip()

    if not tenancy_id:
        raise RuntimeError("OCI_TENANCY_OCID is not configured")

    if auth_type == "instance_principal":
        if not region_override:
            raise RuntimeError("OCI_REGION is required for instance-principal authentication")
        signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
        config = {"region": region_override}
        return oci, config, signer, tenancy_id

    if auth_type != "config_file":
        raise RuntimeError("OCI_AUTH_TYPE must be config_file or instance_principal")

    config_path = str(Path(os.getenv("OCI_CONFIG_FILE", "~/.oci/config")).expanduser())
    profile = os.getenv("OCI_CONFIG_PROFILE", "DEFAULT").strip() or "DEFAULT"
    config = oci.config.from_file(file_location=config_path, profile_name=profile)
    if region_override:
        config["region"] = region_override

    return oci, config, None, tenancy_id


def _fetch_block_volume_usage(oci, config: dict[str, Any], signer, tenancy_id: str) -> dict[str, float | str]:
    """Sum provisioned boot + block volume sizes in the configured home region."""
    make_client = lambda client_type: (
        client_type(config, signer=signer) if signer is not None else client_type(config)
    )
    block_client = None
    identity_client = None
    try:
        block_client = make_client(oci.core.BlockstorageClient)
        identity_client = make_client(oci.identity.IdentityClient)
        compartment_ids = {tenancy_id}
        compartments = oci.pagination.list_call_get_all_results(
            identity_client.list_compartments,
            compartment_id=tenancy_id,
            compartment_id_in_subtree=True,
            access_level="ACCESSIBLE",
        ).data
        compartment_ids.update(
            item.id for item in compartments
            if getattr(item, "lifecycle_state", None) == "ACTIVE"
        )

        seen_volume_ids: set[str] = set()
        used_gb = 0.0
        for compartment_id in sorted(compartment_ids):
            response_volumes = oci.pagination.list_call_get_all_results(
                block_client.list_volumes,
                compartment_id=compartment_id,
            ).data
            response_boot_volumes = oci.pagination.list_call_get_all_results(
                block_client.list_boot_volumes,
                compartment_id=compartment_id,
            ).data

            for volume in [*response_volumes, *response_boot_volumes]:
                volume_id = getattr(volume, "id", None)
                if volume_id and volume_id in seen_volume_ids:
                    continue
                if volume_id:
                    seen_volume_ids.add(volume_id)
                if getattr(volume, "lifecycle_state", None) == "TERMINATED":
                    continue
                size_gb = getattr(volume, "size_in_gbs", None)
                if size_gb is not None:
                    used_gb += float(size_gb)

        return {
            "used": used_gb,
            "limit": BLOCK_VOLUME_GB_LIMIT,
            "remaining": max(0.0, BLOCK_VOLUME_GB_LIMIT - used_gb),
            "percent": (used_gb / BLOCK_VOLUME_GB_LIMIT * 100.0),
            "unit": "GB",
        }
    finally:
        for client in (block_client, identity_client):
            close = getattr(client, "close", None) if client is not None else None
            if callable(close):
                close()


def _fetch_e2_inventory(oci, config: dict[str, Any], signer, tenancy_id: str) -> dict[str, int]:
    """Count visible, provisioned E2 Micro VMs in the configured OCI region."""
    def make_client(client_type):
        return client_type(config, signer=signer) if signer is not None else client_type(config)

    compute = identity = None
    try:
        compute = make_client(oci.core.ComputeClient)
        identity = make_client(oci.identity.IdentityClient)
        compartments = oci.pagination.list_call_get_all_results(
            identity.list_compartments, compartment_id=tenancy_id,
            compartment_id_in_subtree=True, access_level="ACCESSIBLE",
        ).data
        ids = {tenancy_id}
        ids.update(item.id for item in compartments if item.lifecycle_state == "ACTIVE")
        seen = set()
        count = running = 0
        for compartment_id in sorted(ids):
            instances = oci.pagination.list_call_get_all_results(
                compute.list_instances, compartment_id=compartment_id,
            ).data
            for instance in instances:
                if instance.shape != "VM.Standard.E2.1.Micro" or instance.lifecycle_state == "TERMINATED":
                    continue
                if instance.id in seen:
                    continue
                seen.add(instance.id)
                count += 1
                running += instance.lifecycle_state == "RUNNING"
        return {"count": count, "running": running}
    finally:
        for client in (compute, identity):
            close = getattr(client, "close", None)
            if callable(close):
                close()


def fetch_oci_usage_snapshot(now: datetime | None = None) -> dict[str, Any]:
    """Fetch current calendar-month OCI usage. Never fabricate missing meters."""
    global _CACHE, _CACHE_AT

    import time

    now = now or datetime.now(UTC)
    if now.tzinfo is None:
        now = now.replace(tzinfo=UTC)
    now = now.astimezone(UTC)

    if _CACHE is not None and time.monotonic() - _CACHE_AT < _CACHE_TTL_SECONDS:
        return _CACHE

    next_reset = _next_month_start(now)
    month_start = datetime(now.year, now.month, 1, tzinfo=UTC)
    # DAILY queries require day boundaries; the end is exclusive.
    query_end = datetime.combine(now.date() + timedelta(days=1), datetime.min.time(), tzinfo=UTC)

    try:
        oci, config, signer, tenancy_id = _load_oci_client()
        client = (
            oci.usage_api.UsageapiClient(config, signer=signer)
            if signer is not None
            else oci.usage_api.UsageapiClient(config)
        )
    except Exception as exc:
        return {
            "status": "not_configured",
            "reason": str(exc),
            "checked_at": now,
            "next_reset": next_reset,
        }

    rows: list[Any] = []
    latest_data_end: datetime | None = None
    try:
        details = oci.usage_api.models.RequestSummarizedUsagesDetails(
            tenant_id=tenancy_id,
            time_usage_started=month_start,
            time_usage_ended=query_end,
            granularity="DAILY",
            is_aggregate_by_time=True,
            query_type="USAGE",
            group_by=["service", "skuName", "unit", "platform"],
        )

        page_token = None
        while True:
            response = client.request_summarized_usages(details, page=page_token)
            data = response.data
            page_rows = list(getattr(data, "items", None) or [])
            rows.extend(page_rows)
            for row in page_rows:
                row_end = getattr(row, "time_usage_ended", None)
                if isinstance(row_end, datetime):
                    if row_end.tzinfo is None:
                        row_end = row_end.replace(tzinfo=UTC)
                    row_end = row_end.astimezone(UTC)
                    if latest_data_end is None or row_end > latest_data_end:
                        latest_data_end = row_end

            # OCI pagination tokens are returned in the opc-next-page
            # response header, not on the UsageAggregation model.
            page_token = (
                response.headers.get("opc-next-page")
                or response.headers.get("OPC-NEXT-PAGE")
            )
            if not page_token:
                break
    except Exception as exc:
        # Do not log SDK payloads or credentials. The exception class is enough
        # to distinguish permission, configuration, and service errors for the UI.
        return {
            "status": "error",
            "reason": type(exc).__name__,
            "checked_at": now,
            "next_reset": next_reset,
        }
    finally:
        close = getattr(client, "close", None)
        if callable(close):
            close()

    # The tenancy's active VM is VM.Standard.E2.1.Micro. Do not apply
    # Ampere A1 quotas to this different compute SKU; report OCI's raw
    # OCPU-hours without inventing an E2 Micro allowance.
    cpu = _metric(
        rows,
        lambda row: _is_e2_micro(row)
        and "ocpu" in _row_unit(row).lower()
        and _is_hour_unit(_row_unit(row)),
        0.0,
        "OCPU-hours",
    )
    memory = _metric(
        rows,
        lambda row: _is_e2_micro(row)
        and "gb" in _row_unit(row).lower()
        and _is_hour_unit(_row_unit(row)),
        0.0,
        "GB-hours",
    )
    outbound = _metric(
        rows,
        lambda row: any(
            token in (_usage_row_text(row) + " " + _row_unit(row)).lower()
            for token in ("outbound data", "data transfer out", "internet egress", "egress")
        ),
        OUTBOUND_GB_LIMIT,
        "GB",
        convert=_to_gb,
    )

    block_volume = None
    block_volume_error = None
    try:
        block_volume = _fetch_block_volume_usage(oci, config, signer, tenancy_id)
    except Exception as exc:
        block_volume_error = type(exc).__name__

    inventory = None
    try:
        inventory = _fetch_e2_inventory(oci, config, signer, tenancy_id)
    except Exception:
        # Inventory is optional; missing compute permissions do not hide other meters.
        pass

    snapshot = {
        "e2_inventory": inventory,
        "inventory_region": config.get("region"),
        "status": "ok",
        "checked_at": now,
        "data_through": latest_data_end,
        "next_reset": next_reset,
        "metrics": {
            "e2_micro_ocpu": cpu,
            "e2_micro_memory": memory,
            "outbound": outbound,
            "block_volume": block_volume,
        },
        "block_volume_error": block_volume_error,
        "usage_rows": len(rows),
    }
    _CACHE = snapshot
    _CACHE_AT = time.monotonic()
    return snapshot


def _format_ist(value: datetime | None) -> str:
    if value is None:
        return "Unavailable"
    return value.astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")


def _format_metric(title: str, metric: dict[str, float | str] | None, reset: datetime | None) -> list[str]:
    if metric is None:
        reset_line = (
            f"• Next monthly reset: <code>{_format_ist(reset)}</code>"
            if reset is not None
            else "• Reset: <b>No monthly reset</b> — total provisioned capacity."
        )
        return [
            f"<b>{title}</b>",
            "• Used / remaining: <i>Unavailable — Oracle did not return a complete usage figure.</i>",
            reset_line,
        ]

    used = float(metric["used"])
    limit = float(metric["limit"])
    remaining = float(metric["remaining"])
    percent = float(metric["percent"])
    unit = str(metric["unit"])
    reset_line = (
        f"• Next monthly reset: <code>{_format_ist(reset)}</code>"
        if reset is not None
        else "• Reset: <b>No monthly reset</b> — total provisioned capacity."
    )

    if limit <= 0:
        return [
            f"<b>{title}</b>",
            f"• Used: <code>{used:,.2f} {unit}</code>",
            "• Allowance: <i>Not configured for this meter.</i>",
            reset_line,
        ]

    if percent >= 90:
        status = "🔴 Critical — limit almost reached"
    elif percent >= 80:
        status = "🟠 Warning — usage is getting high"
    else:
        status = "🟢 Normal"

    return [
        f"<b>{title}</b>",
        f"• Used: <code>{used:,.2f} / {limit:,.0f} {unit}</code> ({percent:.2f}%)",
        f"• Remaining: <code>{remaining:,.2f} {unit}</code>",
        f"• Status: {status}",
        reset_line,
    ]


def format_oci_usage_section(snapshot: dict[str, Any]) -> list[str]:
    lines = ["<b>☁️ Oracle account usage (OCI API)</b>"]
    status = snapshot.get("status")
    if status == "not_configured":
        lines.extend([
            "• Used / remaining: <i>Not connected</i>",
            "• Configure read-only OCI access to enable account-level usage.",
            "• Required: OCI_TENANCY_OCID, OCI_REGION and OCI authentication.",
        ])
        return lines

    if status != "ok":
        reason = str(snapshot.get("reason") or "UnknownError")
        lines.extend([
            "• Used / remaining: <i>Unavailable</i>",
            f"• Oracle API request failed: <code>{reason}</code>",
            "• Check OCI credentials, region and read-only IAM permission.",
        ])
        return lines

    reset = snapshot["next_reset"]
    checked_at = snapshot.get("checked_at")
    lines.append(f"• Last checked: <code>{_format_ist(checked_at)}</code>")
    lines.append("")
    metrics = snapshot.get("metrics", {})
    lines.append("<b>AMD E2 Micro — Always Free</b>")
    lines.append("• Allowance: up to 2 eligible instances; 1 GB RAM per instance.")
    inventory = snapshot.get("e2_inventory")
    if inventory is not None:
        count = inventory["count"]
        lines.append(f"• Provisioned (visible in configured region): <code>{count} / 2 VMs</code>")
        lines.append(f"• Running: <code>{inventory['running']}</code>")
        lines.append(f"• Allocated RAM: <code>{count} GB</code> (not live memory utilization)")
    else:
        lines.append("• Instance inventory: <i>Unavailable — check read-only compute access.</i>")
    lines.append("")
    lines.append("<b>E2 Micro CPU-hours</b>")
    cpu = metrics.get("e2_micro_ocpu")
    if cpu is not None:
        lines.append(f"• Reported this month: <code>{float(cpu['used']):,.2f} OCPU-hours</code>")
    else:
        lines.append("• Reported this month: <i>Unavailable</i>")
    lines.append("• Free entitlement is instance-based, not a monthly OCPU-hour cap.")
    lines.append(f"• Next reporting period: <code>{_format_ist(reset)}</code>")
    memory = metrics.get("e2_micro_memory")
    if memory is not None:
        lines.append(f"• OCI memory meter: <code>{float(memory['used']):,.2f} GB-hours</code>")
    else:
        lines.append("• No separate E2 Micro memory-hours figure returned by OCI; RAM is included in the fixed shape.")
    lines.append("")
    lines.extend(_format_metric("Outbound data transfer", metrics.get("outbound"), reset))
    lines.append("")
    storage = metrics.get("block_volume")
    lines.extend(_format_metric("Block Volume (boot + block volumes)", storage, None))
    if storage is None:
        lines.append(
            f"• Inventory query: <code>{snapshot.get('block_volume_error') or 'not available'}</code>"
        )
    lines.extend([
        "",
        "⚠️ Oracle usage data can be delayed by up to 48 hours. Treat monthly meters as advisory, not live usage.",
        "🛑 The bot does not automatically stop downloads when a warning appears.",
    ])
    return lines
