"""One finding of the evaluator (and of the read plan): severity, check, message and fix (table 3.4)."""

from dataclasses import dataclass
from typing import Iterable

SEVERITY_RANK = {"info": 0, "warn": 1, "error": 2}


@dataclass(frozen=True)
class Finding:
    severity: str  # "error" blocks loading; "warn": GeoBrix only, or information is lost; "info"
    check: str
    message: str  # names the column inside ("column g: ..."); no trailing period
    fix: str = ""


def worst(findings: Iterable[Finding]) -> str:
    return max(
        (f.severity for f in findings), key=SEVERITY_RANK.__getitem__, default="info"
    )
