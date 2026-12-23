"""Check line and branch coverage independently, without rounding."""

import sys

from pydantic import BaseModel


class Totals(BaseModel):
    covered_lines: int
    num_statements: int
    covered_branches: int
    num_branches: int


class Report(BaseModel):
    totals: Totals


counts = Report.model_validate_json(sys.stdin.read(), strict=True).totals
for name, hit, total in (
    ("line", counts.covered_lines, counts.num_statements),
    ("branch", counts.covered_branches, counts.num_branches),
):
    print(f"{name} coverage: {hit}/{total}, required >95%")
    if not 0 < hit <= total or 100 * hit <= 95 * total:
        raise SystemExit(f"{name} coverage must exceed 95%")
