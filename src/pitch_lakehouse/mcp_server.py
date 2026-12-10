from __future__ import annotations

import re
from typing import Any

from pitch_lakehouse.core.contracts import load_layer
from pitch_lakehouse.core.lake import Lake

MAX_ROWS = 500
FORBIDDEN = re.compile(
    r"\b(insert|update|delete|merge|drop|create|alter|truncate|copy|attach|install|load|pragma)\b",
    re.IGNORECASE,
)


class UnsafeQueryError(ValueError):
    pass


# safe but can't run: unknown table or column, syntax error
# segura pero no se puede ejecutar: tabla o columna desconocida, error de sintaxis
class QueryError(ValueError):
    pass


def validate_query(sql: str) -> str:
    statement = sql.strip().rstrip(";").strip()
    if ";" in statement:
        raise UnsafeQueryError("Only one statement per call is allowed.")
    if not re.match(r"^(select|with)\b", statement, re.IGNORECASE):
        raise UnsafeQueryError("Only SELECT or WITH queries are allowed.")
    if FORBIDDEN.search(statement):
        raise UnsafeQueryError("The query contains a statement that is not read-only.")
    return statement


# Only gold tables are registered in the SQL context, so silver, bronze and ops
# can't be reached even by a query that gets past validate_query.
# Solo las tablas gold se registran en el contexto SQL, así que silver, bronze y ops
# quedan fuera de alcance aunque una query pase validate_query.
class GoldCatalog:
    def __init__(self, lake: Lake):
        from pitch_lakehouse.engines.polars_engine import PolarsEngine

        self.lake = lake
        self.engine = PolarsEngine()
        self.contracts = {c.name: c for c in load_layer("gold")}

    def _available(self) -> dict[str, Any]:
        return {
            name: self.engine.read(self.lake.table_path(c.table))
            for name, c in self.contracts.items()
            if self.engine.exists(self.lake.table_path(c.table))
        }

    def list_tables(self) -> list[dict[str, Any]]:
        frames = self._available()
        return [
            {"table": name, "rows": frames[name].height, "description": c.description}
            for name, c in self.contracts.items()
            if name in frames
        ]

    def describe_table(self, table: str) -> dict[str, Any]:
        contract = self.contracts.get(table)
        if contract is None:
            raise ValueError(f"Unknown table {table!r}. Available: {sorted(self.contracts)}")
        return {
            "table": table,
            "description": contract.description,
            "grain": list(contract.keys),
            "columns": [
                {"name": c, "type": t, "doc": contract.column_docs.get(c, "")}
                for c, t in contract.columns.items()
            ],
        }

    def query(self, sql: str, limit: int = 100) -> dict[str, Any]:
        statement = validate_query(sql)
        tables = self._available()
        try:
            result = self.engine.sql(statement, tables)
        # any engine error -> one type the assistant can read
        # cualquier error del engine -> un solo tipo que el asistente puede leer
        except Exception as error:
            raise QueryError(f"{error}. Queryable tables: {sorted(tables)}") from error
        limit = max(1, min(limit, MAX_ROWS))
        return {
            "row_count": result.height,
            "truncated": result.height > limit,
            "rows": result.head(limit).to_dicts(),
        }


def serve(lake: Lake) -> None:
    from mcp.server.mcpserver import MCPServer as Server

    catalog = GoldCatalog(lake)
    server = Server("pitch-lakehouse")

    @server.tool()
    def list_tables() -> list[dict[str, Any]]:
        """List gold tables with row counts and what each one contains."""
        return catalog.list_tables()

    @server.tool()
    def describe_table(table: str) -> dict[str, Any]:
        """Columns, types, grain and business meaning of one gold table."""
        return catalog.describe_table(table)

    @server.tool()
    def query(sql: str, limit: int = 100) -> dict[str, Any]:
        """Run a read-only SQL SELECT over gold tables (use names from list_tables)."""
        return catalog.query(sql, limit)

    server.run()
