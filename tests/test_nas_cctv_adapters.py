import unittest
from pathlib import Path
from connectors.nas.adapter import NasFixtureAdapter
from connectors.cctv.adapter import CctvFixtureAdapter

class TestNasCctvAdapters(unittest.TestCase):
    def setUp(self):
        self.fixtures_dir = Path(__file__).resolve().parent.parent / "fixtures" / "synthetic" / "events"
        self.nas_fixture = self.fixtures_dir / "p2-nas-capacity-test.json"
        self.cctv_fixture = self.fixtures_dir / "p2-cctv-health-test.json"
        
        self.clock = "2026-08-11T00:00:05Z"
        self.kill_flag = lambda: False
        self.stop_file = None

    def test_nas_adapter_yields_valid_envelope(self):
        adapter = NasFixtureAdapter([self.nas_fixture], self.clock, self.kill_flag, self.stop_file)
        results = list(adapter)
        
        self.assertEqual(len(results), 1)
        envelope = results[0]
        
        self.assertEqual(envelope["source"]["system"], "nas-synthetic")
        self.assertEqual(envelope["source"]["transport"], "rest")
        self.assertEqual(envelope["observed_at"], self.clock)
        self.assertEqual(envelope["payload"]["utilizationPercent"], 95.0)

    def test_cctv_adapter_yields_valid_envelope(self):
        adapter = CctvFixtureAdapter([self.cctv_fixture], self.clock, self.kill_flag, self.stop_file)
        results = list(adapter)
        
        self.assertEqual(len(results), 1)
        envelope = results[0]
        
        self.assertEqual(envelope["source"]["system"], "cctv-synthetic")
        self.assertEqual(envelope["source"]["transport"], "fixture")
        self.assertEqual(envelope["observed_at"], self.clock)
        self.assertTrue(envelope["payload"]["videoLoss"])

if __name__ == "__main__":
    unittest.main()
