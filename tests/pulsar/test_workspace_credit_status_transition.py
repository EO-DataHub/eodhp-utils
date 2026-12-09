"""
Contract tests for WorkspaceCreditStatusTransition.

The contract is the "Message contract" section of accounting-service's plan
docs/plans/credit-status-transitions.md, criterion P3, checked against the class.
"""

import json
import uuid
from datetime import datetime, timedelta
from decimal import Decimal

import pytest
from pulsar.schema import JsonSchema

from eodhp_utils.pulsar.messages import WorkspaceCreditStatusTransition

CONTRACT_FIELDS = {"uuid", "workspace", "status", "previous_status", "balance", "allowance", "at"}
STATUSES = {"in_credit", "in_allowance", "overdrawn"}
FAKE_RUNS = 50


def _schema() -> JsonSchema:
    return JsonSchema(WorkspaceCreditStatusTransition)


def _schema_fields() -> dict[str, list[str]]:
    """Field name to its JSON schema types, as a list, from the schema JsonSchema publishes."""
    definition = json.loads(_schema().schema_info().schema())
    fields: dict[str, list[str]] = {}
    for field in definition["fields"]:
        types = field["type"]
        fields[field["name"]] = types if isinstance(types, list) else [types]
    return fields


def _transition(balance: str = "-1203.000000417", allowance: str | None = "100") -> WorkspaceCreditStatusTransition:
    return WorkspaceCreditStatusTransition(
        uuid="0b6f1c1e-7d4a-4f53-9d3e-2a4b5c6d7e8f",
        workspace="my-workspace",
        status="overdrawn",
        previous_status="in_allowance",
        balance=balance,
        allowance=allowance,
        at="2026-12-09T10:11:12.123456+00:00",
    )


def _round_trip(transition: WorkspaceCreditStatusTransition) -> WorkspaceCreditStatusTransition:
    schema = _schema()
    return schema.decode(schema.encode(transition))


def test_schema_has_exactly_the_contract_fields() -> None:
    assert set(_schema_fields()) == CONTRACT_FIELDS


def test_encoded_message_has_exactly_the_contract_fields() -> None:
    encoded = json.loads(_schema().encode(_transition()))

    assert set(encoded) == CONTRACT_FIELDS


def test_encoded_message_without_allowance_still_has_exactly_the_contract_fields() -> None:
    encoded = json.loads(_schema().encode(_transition(allowance=None)))

    assert set(encoded) == CONTRACT_FIELDS
    assert encoded["allowance"] is None


@pytest.mark.parametrize("field", sorted(CONTRACT_FIELDS))
def test_every_field_is_a_string_in_the_schema(field: str) -> None:
    non_null_types = [t for t in _schema_fields()[field] if t != "null"]

    assert non_null_types == ["string"]


def test_allowance_may_be_null_in_the_schema() -> None:
    assert "null" in _schema_fields()["allowance"]


def test_every_field_encodes_as_a_json_string() -> None:
    encoded = json.loads(_schema().encode(_transition()))

    for field in CONTRACT_FIELDS:
        assert isinstance(encoded[field], str), field


def test_null_allowance_survives_round_trip_as_none() -> None:
    decoded = _round_trip(_transition(allowance=None))

    assert decoded.allowance is None


def test_round_trip_restores_an_equal_object() -> None:
    transition = _transition()

    assert _round_trip(transition) == transition


def test_round_trip_with_null_allowance_restores_an_equal_object() -> None:
    transition = _transition(allowance=None)

    assert _round_trip(transition) == transition


@pytest.mark.parametrize(
    "value",
    [
        "-1203.000000417",
        "-98765432109876543210.123456789012345678901234567890",
        "0.000000000000000000000000000001",
        "100",
        "0",
    ],
)
def test_balance_keeps_every_digit(value: str) -> None:
    encoded = json.loads(_schema().encode(_transition(balance=value)))
    decoded = _round_trip(_transition(balance=value))

    assert encoded["balance"] == value
    assert decoded.balance == value


@pytest.mark.parametrize(
    "value",
    [
        "1203.000000417",
        "98765432109876543210.123456789012345678901234567890",
        "0.000000000000000000000000000001",
        "100",
        "0",
    ],
)
def test_allowance_keeps_every_digit(value: str) -> None:
    encoded = json.loads(_schema().encode(_transition(allowance=value)))
    decoded = _round_trip(_transition(allowance=value))

    assert encoded["allowance"] == value
    assert decoded.allowance == value


@pytest.mark.parametrize("run", range(FAKE_RUNS))
def test_get_fake_obeys_the_contract(run: int) -> None:
    fake = WorkspaceCreditStatusTransition.get_fake()

    assert isinstance(fake, WorkspaceCreditStatusTransition)

    uuid.UUID(str(fake.uuid))

    assert isinstance(fake.workspace, str)

    assert fake.status in STATUSES
    assert fake.previous_status in STATUSES
    assert fake.status != fake.previous_status

    balance = Decimal(str(fake.balance))
    assert balance.is_finite()

    if fake.allowance is not None:
        allowance = Decimal(str(fake.allowance))
        assert allowance.is_finite()
        assert allowance >= 0

    at = datetime.fromisoformat(str(fake.at))
    assert at.tzinfo is not None
    assert at.utcoffset() == timedelta(0)


@pytest.mark.parametrize("run", range(FAKE_RUNS))
def test_get_fake_round_trips(run: int) -> None:
    fake = WorkspaceCreditStatusTransition.get_fake()

    assert _round_trip(fake) == fake


@pytest.mark.parametrize("run", range(FAKE_RUNS))
def test_get_fake_encodes_exactly_the_contract_fields(run: int) -> None:
    encoded = json.loads(_schema().encode(WorkspaceCreditStatusTransition.get_fake()))

    assert set(encoded) == CONTRACT_FIELDS
