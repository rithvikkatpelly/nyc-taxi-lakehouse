"""Read a data contract: a YAML file that says what a table must look like."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml

from config import CONTRACTS


@dataclass(frozen=True)
class Column:
    type: str
    required: bool = False
    min: float | None = None
    max: float | None = None
    allowed: list | None = None


@dataclass(frozen=True)
class Contract:
    table: str
    min_rows: int
    columns: dict[str, Column]
    unique: list[str]


def load_contract(layer: str, folder: Path = CONTRACTS) -> Contract:
    content = yaml.safe_load((folder / f"{layer}_yellow_trips.yaml").read_text())
    # Column(**rules) rejects a misspelled rule, which would otherwise be ignored.
    columns = {name: Column(**rules) for name, rules in content["columns"].items()}
    contract = Contract(content["table"], content["min_rows"], columns, content.get("unique", []))
    unknown = set(contract.unique) - set(columns)
    if unknown:
        raise ValueError(f"{contract.table}: unique lists unknown columns {sorted(unknown)}")
    return contract
