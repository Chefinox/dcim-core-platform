import unittest
from services.analytics.src.dcim_analytics.scoring.impact import ImpactScorer
from services.analytics.src.dcim_analytics.scoring.quality import DataQualityScorecard

class TestImpactScoring(unittest.TestCase):
    def setUp(self):
        self.scorer = ImpactScorer()

    def test_p1_impact(self):
        # critical (5) * critical (5) = 25 (>= 15 -> P1)
        result = self.scorer.calculate("critical", "critical")
        self.assertEqual(result["impact_priority"], "P1")
        self.assertEqual(result["impact_score"], 25)

    def test_p2_impact(self):
        # medium (3) * warning (3) = 9 (>= 6 -> P2)
        result = self.scorer.calculate("medium", "warning")
        self.assertEqual(result["impact_priority"], "P2")
        self.assertEqual(result["impact_score"], 9)

    def test_p3_impact(self):
        # low (2) * info (1) = 2 (< 6 -> P3)
        result = self.scorer.calculate("low", "info")
        self.assertEqual(result["impact_priority"], "P3")
        self.assertEqual(result["impact_score"], 2)

    def test_unknown_values_fallback_to_p3(self):
        # unknown fallback to 1 * 1 = 1 -> P3
        result = self.scorer.calculate("unknown_crit", "unknown_sev")
        self.assertEqual(result["impact_priority"], "P3")
        self.assertEqual(result["impact_score"], 1)

class TestDataQualityScorecard(unittest.TestCase):
    def setUp(self):
        self.scorecard = DataQualityScorecard()

    def test_perfect_score_on_accepted_events(self):
        self.scorecard.record_validation("accepted", [])
        
        scores = self.scorecard.calculate_scores()
        for key in ["completeness", "timeliness", "accuracy", "consistency", "validity", "uniqueness", "overall"]:
            self.assertEqual(scores[key], 1.0)

    def test_duplicate_affects_only_uniqueness(self):
        self.scorecard.record_validation("duplicate", [])
        
        scores = self.scorecard.calculate_scores()
        self.assertEqual(scores["uniqueness"], 0.0)
        self.assertEqual(scores["completeness"], 1.0)
        
    def test_stale_event_affects_timeliness(self):
        self.scorecard.record_validation("quarantined", ["stale_event: too old"])
        
        scores = self.scorecard.calculate_scores()
        self.assertEqual(scores["timeliness"], 0.0)
        self.assertEqual(scores["accuracy"], 1.0)

    def test_mixed_events_aggregate_correctly(self):
        self.scorecard.record_validation("accepted", [])
        self.scorecard.record_validation("quarantined", ["value_out_of_range", "format_invalid"])
        
        scores = self.scorecard.calculate_scores()
        # 2 events total. 1 out of range -> accuracy = 1 - (1/2) = 0.5
        self.assertEqual(scores["accuracy"], 0.5)
        self.assertEqual(scores["consistency"], 0.5)
        self.assertEqual(scores["completeness"], 1.0) # No mandatory field missing

if __name__ == '__main__':
    unittest.main()
