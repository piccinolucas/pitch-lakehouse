from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pitch_lakehouse.core.contracts import load_contract
from pitch_lakehouse.core.lake import Lake, sql_name
from pitch_lakehouse.core.observability import TableRun
from pitch_lakehouse.core.quality import enforce, run_dataset_checks
from pitch_lakehouse.core.schema import conform
from pitch_lakehouse.engines.base import Engine

MODELS_DIR = Path(__file__).resolve().parent.parent / "models"


@dataclass(frozen=True)
class Model:
    name: str
    sql: str
    depends_on: tuple[str, ...]

    @property
    def table(self) -> str:
        return f"gold.{self.name}"


# each .sql file declares its inputs in a `-- depends_on:` header
# cada archivo .sql declara sus entradas en un encabezado `-- depends_on:`
def load_models(directory: Path = MODELS_DIR) -> list[Model]:
    models = []
    for path in sorted(directory.glob("*.sql")):
        text = path.read_text(encoding="utf-8")
        header = next((ln for ln in text.splitlines() if ln.startswith("-- depends_on:")), "")
        deps = tuple(d.strip() for d in header.split(":", 1)[-1].split(",") if d.strip())
        models.append(Model(path.stem, text, deps))
    return models


def build(engine: Engine, lake: Lake, model: Model, run_id: str) -> TableRun:
    run = TableRun(run_id, model.table, "gold", engine.name)
    # skipped, not failed: e.g. the league table before the first football-data.org load
    # salteado, no fallido: p. ej. la tabla de posiciones antes de la primera carga de football-data.org
    missing = [d for d in model.depends_on if not engine.exists(lake.table_path(d))]
    if missing:
        run.status, run.message = "skipped", f"waiting for {', '.join(missing)}"
        return run.finish()

    inputs = {sql_name(d): engine.read(lake.table_path(d)) for d in model.depends_on}
    contract = load_contract(model.table)
    df = conform(engine, engine.sql(model.sql, inputs), contract)
    run.rows_in = engine.count(df)

    enforce(contract.table, run_dataset_checks(engine, df, contract, lake))
    engine.overwrite(df, lake.table_path(model.table), contract.partition_by)
    run.inserted = run.rows_in
    return run.finish()
