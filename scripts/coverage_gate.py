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
for name, hit, total, minimum in (
    ("line", counts.covered_lines, counts.num_statements, 80),
    ("branch", counts.covered_branches, counts.num_branches, 75),
):
    print(f"{name} coverage: {hit}/{total}, required {minimum}%")
    if not total or 100 * hit < minimum * total:
        raise SystemExit(f"{name} coverage below threshold")
