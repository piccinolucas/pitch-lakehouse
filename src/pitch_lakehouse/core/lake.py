from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Lake:
    root: str

    # string join, not Path: the root can be an abfss:// or s3:// URI
    # unión de strings, no Path: la raíz puede ser una URI abfss:// o s3://
    def _join(self, *parts: str) -> str:
        return "/".join([self.root.rstrip("/"), *parts])

    def table_path(self, table: str) -> str:
        layer, name = table.split(".", 1)
        return self._join(layer, name)

    def deadletter_path(self, table: str) -> str:
        return self._join("_deadletter", table.replace(".", "__"))

    @property
    def run_log_path(self) -> str:
        return self._join("_ops", "run_log")

    @property
    def _watermark_file(self) -> Path:
        return Path(self.root) / "_ops" / "watermarks.json"

    def get_watermark(self, key: str) -> str | None:
        if not self._watermark_file.exists():
            return None
        return json.loads(self._watermark_file.read_bytes()).get(key)

    def set_watermark(self, key: str, value: str) -> None:
        self._watermark_file.parent.mkdir(parents=True, exist_ok=True)
        data = json.loads(self._watermark_file.read_bytes()) if self._watermark_file.exists() else {}
        data[key] = value
        self._watermark_file.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")


# silver.shots -> silver_shots, the name a table gets inside SQL models
# silver.shots -> silver_shots, el nombre que recibe una tabla dentro de los modelos SQL
def sql_name(table: str) -> str:
    return table.replace(".", "_")
