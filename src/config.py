"""Paths and the month format shared by every step."""
from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LANDING = Path(os.getenv("LANDING_DIR", ROOT / "data" / "landing"))
LAKE = Path(os.getenv("LAKE_DIR", ROOT / "lake"))

BRONZE_TRIPS = LAKE / "bronze" / "yellow_trips"
SILVER_TRIPS = LAKE / "silver" / "yellow_trips"
QUARANTINE_TRIPS = LAKE / "quarantine" / "yellow_trips"
GOLD = LAKE / "gold"
DQ_RESULTS = LAKE / "observability" / "dq_results"

CONTRACTS = ROOT / "contracts"
ZONES_FILE = "taxi_zone_lookup.csv"

# The possible outcomes of a data quality check.
PASSED, FAILED, NO_HISTORY = "passed", "failed", "not enough history"


@dataclass(frozen=True, order=True)
class Month:
    """One monthly batch, written as 2024-01."""

    year: int
    month: int

    @classmethod
    def parse(cls, text: str) -> Month:
        match = re.fullmatch(r"(\d{4})-(0[1-9]|1[0-2])", text)
        if not match:
            raise ValueError(f"expected a month like 2024-01, got {text!r}")
        return cls(int(match[1]), int(match[2]))

    def minus(self, months: int) -> Month:
        """The month that lies this many months earlier."""
        index = self.year * 12 + (self.month - 1) - months
        return Month(index // 12, index % 12 + 1)

    def __str__(self) -> str:
        return f"{self.year}-{self.month:02d}"

    @property
    def file_name(self) -> str:
        return f"yellow_tripdata_{self}.parquet"

    @property
    def partition_filter(self) -> str:
        """SQL condition that selects exactly this month's partition."""
        return f"year = {self.year} AND month = {self.month}"
