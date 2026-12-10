from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from pitch_lakehouse.core.errors import ContractDefinitionError

CONTRACTS_DIR = Path(__file__).resolve().parent.parent / "contracts"
LOGICAL_TYPES = frozenset({"string", "int64", "float64", "bool", "timestamp", "date"})
DATASET_CHECK_TYPES = frozenset({"not_null", "unique", "relationship", "accepted_values", "row_count_min"})


# a failing row goes to dead-letter; the rest of the batch still loads
# una fila que falla va a dead-letter; el resto del lote se carga igual
@dataclass(frozen=True)
class RowCheck:
    name: str
    expr: str


# a failure blocks the whole batch
# una falla bloquea el lote entero
@dataclass(frozen=True)
class DatasetCheck:
    type: str
    params: dict[str, Any] = field(default_factory=dict)

    @property
    def name(self) -> str:
        target = self.params.get("column") or ",".join(self.params.get("columns", []))
        return f"{self.type}({target})" if target else self.type


@dataclass(frozen=True)
class Contract:
    table: str
    description: str
    columns: dict[str, str]
    keys: tuple[str, ...] = ()
    source: str | None = None
    partition_by: tuple[str, ...] = ()
    zorder_by: tuple[str, ...] = ()
    # which row wins when a batch repeats a key; ties would make the winner arbitrary
    # qué fila gana cuando un lote repite una clave; con empates el ganador sería arbitrario
    order_by: str = "_ingested_at"
    row_checks: tuple[RowCheck, ...] = ()
    dataset_checks: tuple[DatasetCheck, ...] = ()
    column_docs: dict[str, str] = field(default_factory=dict)

    @property
    def layer(self) -> str:
        return self.table.split(".", 1)[0]

    @property
    def name(self) -> str:
        return self.table.split(".", 1)[1]

    @property
    def depends_on(self) -> tuple[str, ...]:
        return tuple(c.params["to"] for c in self.dataset_checks if c.type == "relationship")


def parse_contract(raw: dict[str, Any]) -> Contract:
    table = raw.get("table")
    if not table or "." not in table:
        raise ContractDefinitionError(f"'table' must look like 'layer.name', got {table!r}")

    columns: dict[str, str] = {}
    docs: dict[str, str] = {}
    for col, spec in (raw.get("columns") or {}).items():
        col_type, doc = (spec, "") if isinstance(spec, str) else (spec["type"], spec.get("doc", ""))
        if col_type not in LOGICAL_TYPES:
            raise ContractDefinitionError(f"{table}.{col}: unknown type {col_type!r}")
        columns[col] = col_type
        docs[col] = doc
    if not columns:
        raise ContractDefinitionError(f"{table}: a contract needs at least one column")

    keys = tuple(raw.get("keys") or ())
    for name in (*keys, *raw.get("partition_by", ()), *raw.get("zorder_by", ())):
        if name not in columns:
            raise ContractDefinitionError(f"{table}: {name!r} is not a declared column")
    order_by = raw.get("order_by", "_ingested_at")
    if order_by != "_ingested_at" and order_by not in columns:
        raise ContractDefinitionError(f"{table}: order_by {order_by!r} is not a declared column")

    dataset_checks = []
    for item in raw.get("dataset_checks") or ():
        item = dict(item)
        check_type = item.pop("type")
        if check_type not in DATASET_CHECK_TYPES:
            raise ContractDefinitionError(f"{table}: unknown dataset check {check_type!r}")
        dataset_checks.append(DatasetCheck(check_type, item))

    return Contract(
        table=table,
        description=raw.get("description", "").strip(),
        columns=columns,
        keys=keys,
        source=raw.get("source"),
        partition_by=tuple(raw.get("partition_by") or ()),
        zorder_by=tuple(raw.get("zorder_by") or ()),
        order_by=order_by,
        row_checks=tuple(RowCheck(c["name"], c["expr"]) for c in raw.get("row_checks") or ()),
        dataset_checks=tuple(dataset_checks),
        column_docs=docs,
    )


def load_contract(table: str, directory: Path = CONTRACTS_DIR) -> Contract:
    path = directory / f"{table}.yml"
    if not path.exists():
        raise ContractDefinitionError(f"No contract found for {table} at {path}")
    return parse_contract(yaml.safe_load(path.read_text(encoding="utf-8")))


def load_layer(layer: str, directory: Path = CONTRACTS_DIR) -> list[Contract]:
    # topological order: a relationship check needs its referenced table loaded first
    # orden topológico: un check de relationship necesita cargada la tabla que referencia
    contracts = {
        c.table: c
        for c in (load_contract(p.stem, directory) for p in sorted(directory.glob(f"{layer}.*.yml")))
    }
    ordered: list[Contract] = []
    visiting: set[str] = set()

    def visit(table: str) -> None:
        if table not in contracts or contracts[table] in ordered:
            return
        if table in visiting:
            raise ContractDefinitionError(f"Circular relationship involving {table}")
        visiting.add(table)
        for dep in contracts[table].depends_on:
            visit(dep)
        visiting.discard(table)
        ordered.append(contracts[table])

    for table in contracts:
        visit(table)
    return ordered
