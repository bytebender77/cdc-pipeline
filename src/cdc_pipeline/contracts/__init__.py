"""Versioned data contracts (docs/DESIGN.md §7)."""

from cdc_pipeline.contracts.loader import ContractRegistry, load_registry
from cdc_pipeline.contracts.models import Contract
from cdc_pipeline.contracts.validator import validate_event

__all__ = ["Contract", "ContractRegistry", "load_registry", "validate_event"]
