"""Validation rules definitions."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Protocol, Dict

JsonObject = Dict[str, Any]


class ValidationFailure(Exception):
    """Raised when a validation rule fails."""
    
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class ValidationRule(Protocol):
    """Protocol for all validation rules."""
    
    def validate(self, envelope: JsonObject) -> None:
        """Evaluate the rule. Raises ValidationFailure if invalid."""
        ...


class RangeRule:
    """Validates numeric payload fields against min/max bounds."""
    
    def __init__(self, metric_bounds: dict[str, dict[str, float]]):
        self.metric_bounds = metric_bounds
        
    def validate(self, envelope: JsonObject) -> None:
        payload = envelope.get("payload")
        if not isinstance(payload, dict):
            return
            
        for key, bounds in self.metric_bounds.items():
            if key in payload:
                val = payload[key]
                if not isinstance(val, (int, float)):
                    raise ValidationFailure(f"type_mismatch: {key} must be numeric")
                    
                if "min" in bounds and val < bounds["min"]:
                    raise ValidationFailure(f"value_out_of_range: {key} < {bounds['min']}")
                if "max" in bounds and val > bounds["max"]:
                    raise ValidationFailure(f"value_out_of_range: {key} > {bounds['max']}")


class FormatRule:
    """Validates string payload fields against regex patterns."""
    
    def __init__(self, patterns: dict[str, str]):
        self.patterns = {k: re.compile(v) for k, v in patterns.items()}
        
    def validate(self, envelope: JsonObject) -> None:
        payload = envelope.get("payload")
        if not isinstance(payload, dict):
            return
            
        for key, pattern in self.patterns.items():
            if key in payload:
                val = str(payload[key])
                if not pattern.match(val):
                    raise ValidationFailure(f"format_invalid: {key}")


class FreshnessRule:
    """Validates that occurred_at is within the staleness window."""
    
    def __init__(self, max_staleness_seconds: int, clock_iso: str | None = None):
        self.max_staleness = max_staleness_seconds
        self.clock_iso = clock_iso
        
    def validate(self, envelope: JsonObject) -> None:
        occurred_str = envelope.get("occurred_at")
        if not isinstance(occurred_str, str):
            return
            
        try:
            occurred_dt = datetime.fromisoformat(occurred_str.replace("Z", "+00:00"))
            if self.clock_iso:
                now_dt = datetime.fromisoformat(self.clock_iso.replace("Z", "+00:00"))
            else:
                now_dt = datetime.now(timezone.utc)
                
            diff = (now_dt - occurred_dt).total_seconds()
            if diff > self.max_staleness:
                raise ValidationFailure(f"stale_event: {diff}s > {self.max_staleness}s")
        except ValueError:
            pass


class SourceAllowlistRule:
    """Validates that the source system/connector is allowed."""
    
    def __init__(self, allowed_systems: set[str]):
        self.allowed_systems = allowed_systems
        
    def validate(self, envelope: JsonObject) -> None:
        source = envelope.get("source")
        if not isinstance(source, dict):
            return
            
        system = str(source.get("system", ""))
        if system not in self.allowed_systems:
            raise ValidationFailure(f"source_rejected: {system}")
