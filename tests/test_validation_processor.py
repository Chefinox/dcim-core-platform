import unittest
from connectors.validation.rules import RangeRule, FormatRule, FreshnessRule, SourceAllowlistRule, ValidationFailure
from connectors.validation.adapter import ValidationProcessorAdapter

class TestValidationProcessor(unittest.TestCase):
    def setUp(self):
        self.rules = [
            RangeRule({"temperature": {"min": 10, "max": 40}}),
            FormatRule({"ip_address": r"^\d{1,3}(\.\d{1,3}){3}$"}),
            FreshnessRule(300, clock_iso="2026-07-16T00:05:00Z"),
            SourceAllowlistRule({"synthetic-lab"})
        ]
        self.adapter = ValidationProcessorAdapter(self.rules)
        
        self.base_event = {
            "schema_version": "0.1.0",
            "event_id": "11111111-1111-4111-8111-111111111111",
            "occurred_at": "2026-07-16T00:04:00Z",
            "observed_at": "2026-07-16T00:05:00Z",
            "source": {
                "system": "synthetic-lab",
                "instance": "bmc-001.example.invalid",
                "connector": "redfish-fixture",
                "transport": "fixture"
            },
            "event_type": "server.health.degraded",
            "payload": {
                "temperature": 25,
                "ip_address": "198.51.100.10"
            }
        }

    def test_valid_event_is_accepted(self):
        results = list(self.adapter.process([self.base_event]))
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["enrichment"]["validation_status"], "accepted")
        self.assertEqual(results[0]["enrichment"]["lineage"][-1]["result"], "accepted")

    def test_range_rule_failure_quarantines_event(self):
        event = self.base_event.copy()
        event["payload"] = {"temperature": 45}
        
        results = list(self.adapter.process([event]))
        self.assertEqual(results[0]["enrichment"]["validation_status"], "quarantined")
        self.assertIn("value_out_of_range", results[0]["enrichment"]["lineage"][-1]["result"])

    def test_format_rule_failure_quarantines_event(self):
        event = self.base_event.copy()
        event["payload"] = {"temperature": 25, "ip_address": "invalid-ip"}
        
        results = list(self.adapter.process([event]))
        self.assertEqual(results[0]["enrichment"]["validation_status"], "quarantined")
        self.assertIn("format_invalid", results[0]["enrichment"]["lineage"][-1]["result"])

    def test_stale_event_is_quarantined(self):
        event = self.base_event.copy()
        event["occurred_at"] = "2026-07-15T00:00:00Z" # 1 day old
        
        results = list(self.adapter.process([event]))
        self.assertEqual(results[0]["enrichment"]["validation_status"], "quarantined")
        self.assertIn("stale_event", results[0]["enrichment"]["lineage"][-1]["result"])

    def test_unauthorized_source_is_quarantined(self):
        event = self.base_event.copy()
        event["source"] = {"system": "unknown-source"}
        
        results = list(self.adapter.process([event]))
        self.assertEqual(results[0]["enrichment"]["validation_status"], "quarantined")
        self.assertIn("source_rejected", results[0]["enrichment"]["lineage"][-1]["result"])

if __name__ == "__main__":
    unittest.main()
