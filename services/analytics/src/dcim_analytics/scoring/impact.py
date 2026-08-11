"""Impact scoring engine calculating criticality × severity."""

from __future__ import annotations

from typing import Any


class ImpactScorer:
    """Calculates impact score and priority based on CMDB criticality and event severity."""
    
    def __init__(
        self,
        criticality_weights: dict[str, int] | None = None,
        severity_weights: dict[str, int] | None = None,
        thresholds: dict[str, int] | None = None,
    ):
        self.criticality_weights = criticality_weights or {
            "critical": 5,
            "high": 4,
            "medium": 3,
            "low": 2,
            "minimal": 1,
        }
        
        self.severity_weights = severity_weights or {
            "critical": 5,
            "error": 4,
            "warning": 3,
            "info": 1,
        }
        
        self.thresholds = thresholds or {
            "P1": 15,
            "P2": 6,
            "P3": 1,
        }

    def calculate(self, criticality: str, severity: str) -> dict[str, Any]:
        """
        Calculate impact score and determine priority.
        
        :param criticality: CMDB-sourced criticality (e.g., 'high', 'medium').
        :param severity: Event-sourced severity (e.g., 'warning', 'critical').
        :return: Dictionary containing the score, priority, and weights used.
        """
        c_weight = self.criticality_weights.get(str(criticality).lower(), 1)
        s_weight = self.severity_weights.get(str(severity).lower(), 1)
        
        score = c_weight * s_weight
        
        priority = "P3"
        if score >= self.thresholds.get("P1", 15):
            priority = "P1"
        elif score >= self.thresholds.get("P2", 6):
            priority = "P2"
            
        return {
            "impact_score": score,
            "impact_priority": priority,
            "criticality_weight": c_weight,
            "severity_weight": s_weight,
        }
