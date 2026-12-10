import pytest

from pitch_lakehouse.core.contracts import load_layer, parse_contract
from pitch_lakehouse.core.errors import ContractDefinitionError


def test_every_shipped_contract_parses():
    assert {c.table for c in load_layer("silver")} == {
        "silver.matches",
        "silver.players",
        "silver.shots",
        "silver.fd_matches",
    }
    assert len(load_layer("gold")) == 4


def test_layer_is_ordered_by_relationships():
    order = [c.table for c in load_layer("silver")]
    assert order.index("silver.matches") < order.index("silver.shots")
    assert order.index("silver.players") < order.index("silver.shots")


@pytest.mark.parametrize(
    "raw, message",
    [
        ({"table": "nolayer", "columns": {"a": "int64"}}, "layer.name"),
        ({"table": "silver.t", "columns": {"a": "decimal"}}, "unknown type"),
        ({"table": "silver.t", "columns": {"a": "int64"}, "keys": ["b"]}, "not a declared column"),
        ({"table": "silver.t", "columns": {"a": "int64"}, "order_by": "b"}, "order_by"),
        (
            {"table": "silver.t", "columns": {"a": "int64"}, "dataset_checks": [{"type": "magic"}]},
            "unknown dataset check",
        ),
    ],
)
def test_malformed_contracts_fail_loudly(raw, message):
    with pytest.raises(ContractDefinitionError, match=message):
        parse_contract(raw)
