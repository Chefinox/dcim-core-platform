"""Data quality scorecard evaluating pipeline event dimensions."""

from __future__ import annotations


class DataQualityScorecard:
    """Calculates 6-dimension data quality scores from validation results."""
    
    def __init__(self) -> None:
        self.reset()
        
    def reset(self) -> None:
        """Reset internal counters for a new observation window."""
        self.total_events = 0
        
        # Dimensions
        self.missing_mandatory_fields = 0   # Completeness
        self.stale_events = 0               # Timeliness
        self.out_of_range_events = 0        # Accuracy
        self.format_invalid_events = 0      # Consistency
        self.schema_invalid_events = 0      # Validity
        self.duplicate_events = 0           # Uniqueness

    def record_validation(self, status: str, failed_rules: list[str]) -> None:
        """
        Record a validation event outcome.
        
        :param status: Event validation status ('accepted', 'quarantined', 'duplicate').
        :param failed_rules: List of failure reason codes from the validation engine.
        """
        self.total_events += 1
        
        if status == "duplicate":
            self.duplicate_events += 1
            return
            
        for reason in failed_rules:
            if "mandatory_field_missing" in reason:
                self.missing_mandatory_fields += 1
            elif "stale_event" in reason:
                self.stale_events += 1
            elif "value_out_of_range" in reason:
                self.out_of_range_events += 1
            elif "format_invalid" in reason:
                self.format_invalid_events += 1
            elif "schema_invalid" in reason:
                self.schema_invalid_events += 1

    def calculate_scores(self) -> dict[str, float]:
        """
        Calculate dimensional quality scores normalized to a 0.0 - 1.0 range.
        
        :return: Dictionary of the 6 dimensions plus an overall average score.
        """
        if self.total_events == 0:
            return {
                "completeness": 1.0,
                "timeliness": 1.0,
                "accuracy": 1.0,
                "consistency": 1.0,
                "validity": 1.0,
                "uniqueness": 1.0,
                "overall": 1.0,
            }
            
        scores = {
            "completeness": max(0.0, 1.0 - (self.missing_mandatory_fields / self.total_events)),
            "timeliness": max(0.0, 1.0 - (self.stale_events / self.total_events)),
            "accuracy": max(0.0, 1.0 - (self.out_of_range_events / self.total_events)),
            "consistency": max(0.0, 1.0 - (self.format_invalid_events / self.total_events)),
            "validity": max(0.0, 1.0 - (self.schema_invalid_events / self.total_events)),
            "uniqueness": max(0.0, 1.0 - (self.duplicate_events / self.total_events)),
        }
        
        scores["overall"] = sum(scores.values()) / 6.0
        return scores
