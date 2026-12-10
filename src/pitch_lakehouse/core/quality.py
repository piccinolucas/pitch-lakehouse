from __future__ import annotations

from dataclasses import dataclass

from pitch_lakehouse.core.contracts import Contract, DatasetCheck
from pitch_lakehouse.core.errors import QualityGateError
from pitch_lakehouse.core.lake import Lake
from pitch_lakehouse.engines.base import Engine, Frame

REJECT_COLUMN = "_reject_reason"


@dataclass(frozen=True)
class CheckResult:
    name: str
    passed: bool
    failed_rows: int
    total_rows: int
    detail: str


# A check that evaluates to NULL counts as failed: a contract must say when NULL is
# fine (e.g. `xg IS NULL OR xg BETWEEN 0 AND 1`).
# Un check que da NULL cuenta como fallido: el contrato tiene que decir cuándo NULL
# está bien (p. ej. `xg IS NULL OR xg BETWEEN 0 AND 1`).
def reject_reason_sql(contract: Contract) -> str:
    branches = [f"WHEN {key} IS NULL THEN 'null_key:{key}'" for key in contract.keys]
    branches += [
        f"WHEN NOT COALESCE(({check.expr}), FALSE) THEN '{check.name}'" for check in contract.row_checks
    ]
    if not branches:
        return f"CAST(NULL AS STRING) AS {REJECT_COLUMN}"
    return "CASE " + " ".join(branches) + f" ELSE NULL END AS {REJECT_COLUMN}"


def split_valid_rejected(engine: Engine, df: Frame, contract: Contract) -> tuple[Frame, Frame]:
    df_tagged = engine.sql(f"SELECT *, {reject_reason_sql(contract)} FROM batch", {"batch": df})
    cols = ", ".join(c for c in engine.column_names(df_tagged) if c != REJECT_COLUMN)
    df_valid = engine.sql(f"SELECT {cols} FROM tagged WHERE {REJECT_COLUMN} IS NULL", {"tagged": df_tagged})
    df_rejected = engine.sql(f"SELECT * FROM tagged WHERE {REJECT_COLUMN} IS NOT NULL", {"tagged": df_tagged})
    return df_valid, df_rejected


def _failed_rows_sql(check: DatasetCheck) -> str:
    params = check.params
    if check.type == "not_null":
        return f"SELECT COUNT(*) AS failed FROM batch WHERE {params['column']} IS NULL"
    if check.type == "unique":
        cols = ", ".join(params["columns"])
        return (
            "SELECT COALESCE(SUM(n - 1), 0) AS failed FROM "
            f"(SELECT COUNT(*) AS n FROM batch GROUP BY {cols}) grouped WHERE n > 1"
        )
    if check.type == "accepted_values":
        values = ", ".join("'" + str(v).replace("'", "''") + "'" for v in params["values"])
        return (
            f"SELECT COUNT(*) AS failed FROM batch "
            f"WHERE {params['column']} IS NOT NULL AND {params['column']} NOT IN ({values})"
        )
    if check.type == "relationship":
        cols = params["columns"]
        on = " AND ".join(f"b.{c} = r.{c}" for c in cols)
        not_null = " AND ".join(f"b.{c} IS NOT NULL" for c in cols)
        return (
            f"SELECT COUNT(*) AS failed FROM batch b "
            f"LEFT JOIN (SELECT DISTINCT {', '.join(cols)} FROM ref) r ON {on} "
            f"WHERE {not_null} AND r.{cols[0]} IS NULL"
        )
    raise ValueError(f"No SQL for check type {check.type!r}")


def run_dataset_checks(
    engine: Engine,
    df: Frame,
    contract: Contract,
    lake: Lake,
) -> list[CheckResult]:
    total = engine.count(df)
    results: list[CheckResult] = []
    for check in contract.dataset_checks:
        if check.type == "row_count_min":
            minimum = int(check.params["value"])
            results.append(
                CheckResult(check.name, total >= minimum, 0, total, f"{total} rows, minimum {minimum}")
            )
            continue

        tables = {"batch": df}
        if check.type == "relationship":
            ref_path = lake.table_path(check.params["to"])
            if not engine.exists(ref_path):
                results.append(
                    CheckResult(check.name, False, total, total, f"{check.params['to']} does not exist")
                )
                continue
            tables["ref"] = engine.read(ref_path)

        df_failed = engine.sql(_failed_rows_sql(check), tables)
        failed = int(engine.to_records(df_failed, 1)[0]["failed"] or 0)
        max_ratio = float(check.params.get("max_ratio", 0.0))
        ratio = failed / total if total else 0.0
        results.append(
            CheckResult(
                check.name,
                ratio <= max_ratio,
                failed,
                total,
                f"{failed}/{total} rows failed ({ratio:.2%}, allowed {max_ratio:.2%})",
            )
        )
    return results


def enforce(table: str, results: list[CheckResult]) -> None:
    failures = [r for r in results if not r.passed]
    if failures:
        raise QualityGateError(table, failures)
