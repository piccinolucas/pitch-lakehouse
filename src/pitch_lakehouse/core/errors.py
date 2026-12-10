from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pitch_lakehouse.core.quality import CheckResult


class PitchLakehouseError(Exception):
    pass


class ContractDefinitionError(PitchLakehouseError):
    pass


# the data is missing a column its contract declares
# a los datos les falta una columna que declara su contrato
class SchemaContractError(PitchLakehouseError):
    pass


class QualityGateError(PitchLakehouseError):
    def __init__(self, table: str, failures: list[CheckResult]):
        self.table = table
        self.failures = failures
        details = "; ".join(f"{f.name}: {f.detail}" for f in failures)
        super().__init__(f"Quality gate blocked {table}: {details}")


# row counts between layers don't add up: rows were lost or invented
# los conteos entre capas no cierran: se perdieron o se inventaron filas
class ReconciliationError(PitchLakehouseError):
    pass
