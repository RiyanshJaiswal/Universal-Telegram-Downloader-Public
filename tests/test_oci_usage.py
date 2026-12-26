from datetime import datetime, timezone
from types import SimpleNamespace
import unittest

from oci_usage import (
    _fetch_e2_inventory,
    _is_e2_micro,
    _metric,
    _next_month_start,
    _to_gb,
    format_oci_usage_section,
)


class OCIUsageHelperTests(unittest.TestCase):
    def test_inventory_counts_unique_nonterminated_micro_instances(self):
        def instance(id, state, shape="VM.Standard.E2.1.Micro"):
            return SimpleNamespace(id=id, lifecycle_state=state, shape=shape)
        rows = {
            "root": [instance("one", "RUNNING"), instance("old", "TERMINATED")],
            "child": [instance("one", "RUNNING"), instance("two", "STOPPED"),
                      instance("arm", "RUNNING", "VM.Standard.A1.Flex")],
        }
        compute = SimpleNamespace(list_instances=lambda compartment_id: rows[compartment_id])
        identity = SimpleNamespace(list_compartments=lambda **kwargs: [
            SimpleNamespace(id="child", lifecycle_state="ACTIVE")
        ])
        oci = SimpleNamespace(
            core=SimpleNamespace(ComputeClient=lambda config: compute),
            identity=SimpleNamespace(IdentityClient=lambda config: identity),
            pagination=SimpleNamespace(list_call_get_all_results=lambda call, **kwargs: SimpleNamespace(data=call(**kwargs))),
        )
        self.assertEqual(_fetch_e2_inventory(oci, {}, None, "root"), {"count": 2, "running": 1})

    def test_next_month_reset_is_first_day_utc(self):
        now = datetime(2026, 11, 9, 18, 30, tzinfo=timezone.utc)
        self.assertEqual(
            _next_month_start(now),
            datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc),
        )

    def test_e2_micro_sku_is_detected_without_matching_a1(self):
        e2_micro = SimpleNamespace(
            sku_name="Virtual Machine Standard - E2 Micro - Free"
        )
        ampere = SimpleNamespace(sku_name="Virtual Machine Standard - A1 Flex")

        self.assertTrue(_is_e2_micro(e2_micro))
        self.assertFalse(_is_e2_micro(ampere))

    def test_outbound_units_convert_to_gigabytes(self):
        self.assertEqual(_to_gb(2500, "GB"), 2500)
        self.assertEqual(_to_gb(1.25, "TB"), 1250)
        self.assertAlmostEqual(
            _to_gb(3.867882230046, "GB Months"),
            3.867882230046,
        )
        self.assertIsNone(_to_gb(100, "GB-hours"))

    def test_metric_returns_used_remaining_and_percentage(self):
        row = SimpleNamespace(computed_quantity=375, unit="OCPU-hours")
        result = _metric(
            [row],
            lambda item: True,
            limit=1500,
            unit="OCPU-hours",
        )
        self.assertIsNotNone(result)
        self.assertEqual(result["used"], 375)
        self.assertEqual(result["remaining"], 1125)
        self.assertEqual(result["percent"], 25)

    def test_metric_does_not_fabricate_zero_when_no_meter_matches(self):
        result = _metric([], lambda item: True, limit=1500, unit="OCPU-hours")
        self.assertIsNone(result)

    def test_format_reports_e2_usage_without_applying_a1_allowance(self):
        reset = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
        snapshot = {
            "status": "ok",
            "checked_at": datetime(2026, 11, 9, 18, 30, tzinfo=timezone.utc),
            "data_through": None,
            "next_reset": reset,
            "metrics": {
                "e2_micro_ocpu": {
                    "used": 220,
                    "limit": 0,
                    "remaining": 0,
                    "percent": 0,
                    "unit": "OCPU-hours",
                },
                "e2_micro_memory": None,
                "outbound": None,
            },
            "usage_rows": 1,
        }
        text = "\n".join(format_oci_usage_section(snapshot))
        self.assertIn("E2 Micro CPU-hours", text)
        self.assertIn("220.00 OCPU-hours", text)
        self.assertIn("Allowance: up to 2 eligible instances", text)
        self.assertIn("No separate E2 Micro memory-hours figure returned", text)
        self.assertIn("Instance inventory: <i>Unavailable", text)
        snapshot['e2_inventory'] = {'count': 1, 'running': 1}
        updated = '\n'.join(format_oci_usage_section(snapshot))
        self.assertIn('1 / 2 VMs', updated)
        self.assertIn('1 GB</code> (not live memory utilization)', updated)
        self.assertNotIn("Ampere A1", text)
        self.assertIn("01 Dec 2026, 05:30 AM IST", text)
        self.assertIn("Unavailable", text)


if __name__ == "__main__":
    unittest.main()
