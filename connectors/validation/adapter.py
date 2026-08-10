"""Validation processor adapter."""

from __future__ import annotations

from typing import Iterable, Iterator, Dict, Any

JsonObject = Dict[str, Any]
from .rules import ValidationRule, ValidationFailure


class ValidationProcessorAdapter:
    """Processes canonical envelopes through a validation rule chain."""
    
    def __init__(self, rules: list[ValidationRule]):
        self.rules = rules
        
    def process(self, events: Iterable[JsonObject]) -> Iterator[JsonObject]:
        """Process events and yield enriched envelopes with validation status."""
        for event in events:
            enrichment = event.get("enrichment")
            if not isinstance(enrichment, dict):
                enrichment = {}
                
            lineage = enrichment.get("lineage")
            if not isinstance(lineage, list):
                lineage = []
                
            try:
                # 1. Run rule chain
                for rule in self.rules:
                    rule.validate(event)
                    
                # 2. Mark accepted
                enrichment["validation_status"] = "accepted"
                lineage.append({
                    "step": "validate",
                    "at": event.get("observed_at", ""),
                    "result": "accepted"
                })
                
            except ValidationFailure as e:
                # 3. Mark quarantined
                enrichment["validation_status"] = "quarantined"
                lineage.append({
                    "step": "validate",
                    "at": event.get("observed_at", ""),
                    "result": e.reason
                })
                
            # Update envelope
            enrichment["lineage"] = lineage
            event["enrichment"] = enrichment
            
            yield event
