from __future__ import annotations

import json
import types
import typing
import uuid
from datetime import UTC
from decimal import Decimal

import jsonschema
from faker import Faker
from pulsar import Message
from pulsar.schema import Array, Double, JsonSchema, Record, Schema, String


class BillingEvent(Record):
    uuid = String()
    event_start = String()  # ISO datetime in UTC
    event_end = String()  # ISO datetime in UTC
    sku = String()
    user = String()  # UUID for the user
    workspace = String()  # workspace name
    quantity = Double()

    @staticmethod
    def get_fake() -> BillingEvent:
        """
        This returns a fake BillingEvent - useful for tests.

        This doesn't strictly belong here, but including it here (vs the tests directory),
        means that services which use eodhp_utils can also use it.
        """
        fake = Faker()

        be = BillingEvent()
        be.uuid = fake.uuid4()

        start = fake.past_datetime("-30d", tzinfo=UTC)
        be.event_start = start.isoformat()
        be.event_end = (start + fake.time_delta("+10m")).isoformat()
        be.sku = fake.pystr(4, 10)
        be.user = fake.uuid4()
        be.workspace = fake.user_name()
        be.quantity = fake.pyfloat()

        return be


def generate_billingevent_schema() -> Schema:
    return JsonSchema(BillingEvent)


class BillingResourceConsumptionRateSample(Record):
    uuid = String()
    sample_time = String()  # ISO datetime in UTC
    sku = String()
    user = String()  # UUID for the user
    workspace = String()  # workspace name
    rate = Double()

    @staticmethod
    def get_fake(
        sample_time: str | None = None, rate: float | None = None, workspace: str | None = None, sku: str | None = None
    ) -> BillingResourceConsumptionRateSample:
        fake = Faker()

        crs = BillingResourceConsumptionRateSample()
        crs.uuid = fake.uuid4()
        crs.sample_time = sample_time or fake.past_datetime("-1h", tzinfo=UTC).isoformat()
        crs.sku = sku or fake.pystr(4, 10)
        crs.user = fake.uuid4()
        crs.workspace = workspace or fake.user_name()
        crs.rate = rate or fake.pyfloat()

        return crs

    def __repr__(self) -> str:
        return (
            "BillingResourceConsumptionRateSample("
            + f"{self.uuid=}, "
            + f"{self.sample_time=}, "
            + f"{self.sku=}, "
            + f"{self.user=}, "
            + f"{self.workspace=}, "
            + f"{self.rate=})"
        )


def generate_billingresourceconsumptionratesample_schema() -> Schema:
    return JsonSchema(BillingResourceConsumptionRateSample)


class WorkspaceObjectStoreSettings(Record):
    store_id = String()  # UUID
    name = String()
    bucket = String()
    prefix = String()
    host = String()
    env_var = String()
    access_point_arn = String()
    access_url = String()

    @staticmethod
    def get_fake() -> WorkspaceObjectStoreSettings:
        fake = Faker()

        obj = WorkspaceObjectStoreSettings()
        obj.store_id = str(uuid.uuid4())
        obj.name = fake.user_name()
        obj.bucket = "eodh-workspaces"
        obj.prefix = "/workspaces/" + obj.name
        obj.host = fake.hostname()
        obj.env_var = "fake-var"
        obj.access_point_arn = "fake-arn"
        obj.access_url = fake.url()

        return obj


class WorkspaceBlockStoreSettings(Record):
    store_id = String()  # UUID
    name = String()
    access_point_id = String()
    mount_point = String()

    @staticmethod
    def get_fake() -> WorkspaceBlockStoreSettings:
        fake = Faker()

        obj = WorkspaceBlockStoreSettings()
        obj.store_id = str(uuid.uuid4())
        obj.name = fake.user_name()
        obj.access_point_id = str(fake.random_number())
        obj.mount_point = "/workspaces/my-workspace/" + obj.name

        return obj


class WorkspaceStoresSettings(Record):
    object = Array(WorkspaceObjectStoreSettings())
    block = Array(WorkspaceBlockStoreSettings())

    @staticmethod
    def get_fake() -> WorkspaceStoresSettings:
        obj = WorkspaceStoresSettings()
        obj.object = [WorkspaceObjectStoreSettings.get_fake()]
        obj.block = [WorkspaceBlockStoreSettings.get_fake()]

        return obj


class WorkspaceSettings(Record):
    id = String()  # UUID
    name = String()
    account = String()  # UUID
    member_group = String()
    status = String()  # 'creating', 'deleting', 'updating', 'updated' or 'created'
    stores = Array(WorkspaceStoresSettings())
    last_update = String()  # ISO date

    @staticmethod
    def get_fake() -> WorkspaceSettings:
        fake = Faker()

        obj = WorkspaceSettings()
        obj.id = str(uuid.uuid4())
        obj.name = fake.user_name()
        obj.account = str(uuid.uuid4())
        obj.member_group = obj.name + "-group"
        obj.status = "created"
        obj.stores = [WorkspaceStoresSettings.get_fake()]
        obj.last_update = fake.past_datetime("-30d", tzinfo=UTC).isoformat()

        return obj


def generate_workspacesettings_schema() -> Schema:
    return JsonSchema(WorkspaceSettings)


class WorkspaceCreditStatusTransition(Record):
    """A change of a workspace's credit status, published by the accounting service.

    The contract, its guarantees and the meaning of each status are in accounting-service's
    docs/plans/credit-status-transitions.md. A consumer deduplicates on `uuid`, and ignores and
    logs a `status` it does not recognise, because later releases may add values.
    """

    uuid = String()
    workspace = String()  # workspace name
    status = String()  # the status entered: 'in_credit', 'in_allowance' or 'overdrawn'
    previous_status = String()  # the status left, never null; 'in_credit' for a first transition
    balance = String()  # the balance at the transition, an unrounded decimal string
    allowance = String()  # the allowance in force, a non-negative decimal string; null if unlimited
    at = String()  # ISO datetime in UTC, when the transition was recorded

    @staticmethod
    def get_fake() -> WorkspaceCreditStatusTransition:
        """A fake transition whose balance, allowance and statuses agree with each other."""
        fake = Faker()

        allowance = None if fake.pybool(truth_probability=20) else Decimal(fake.random_int(1, 500))

        # An unlimited allowance is never overdrawn.
        statuses = ["in_credit", "in_allowance"] + ([] if allowance is None else ["overdrawn"])
        status = fake.random_element(statuses)
        previous_status = fake.random_element([s for s in statuses if s != status])

        # Up to 1000 credits, with nine decimal places, as the service does not round.
        amount = Decimal(fake.random_int(1, 1_000_000_000_000)) / 1_000_000_000
        if status == "in_credit":
            balance = amount
        elif status == "in_allowance":
            balance = -min(amount, allowance) if allowance is not None else -amount
        else:
            assert allowance is not None
            balance = -allowance - amount

        obj = WorkspaceCreditStatusTransition()
        obj.uuid = str(uuid.uuid4())
        obj.workspace = fake.user_name()
        obj.status = status
        obj.previous_status = previous_status
        obj.balance = str(balance)
        obj.allowance = None if allowance is None else str(allowance)
        obj.at = fake.past_datetime("-30d", tzinfo=UTC).isoformat()

        return obj


def generate_workspacecreditstatustransition_schema() -> Schema:
    return JsonSchema(WorkspaceCreditStatusTransition)


def generate_harvest_schema() -> dict:
    """Generates a populated JSON schema for the harvester"""
    properties = {
        "id": {"type": "string"},
        "bucket_name": {"type": "string"},
        "added_keys": {"type": "array"},
        "updated_keys": {"type": "array"},
        "deleted_keys": {"type": "array"},
        "source": {"type": "string"},
        "target": {"type": "string"},
    }
    required = ["bucket_name", "source", "target"]
    return generate_schema(properties=properties, required=required)


def generate_schema(properties: dict | None = None, required: list | None = None) -> dict:
    """Generates a JSON schema with 'type", 'required' and 'properties' fields"""

    if properties is None:
        properties = {}
    if required is None:
        required = []
    return {
        "type": "object",
        "properties": properties,
        "required": required,
    }


def get_message_data(msg: Message, schema: dict | None = None) -> dict:
    """Collects and formats message data. Checks against a schema if one is provided"""
    data = msg.data().decode("utf-8")
    data_dict = json.loads(data)
    if schema:
        jsonschema.validate(data_dict, schema)
    return data_dict


def get_schema_for_type_annotation(cls: type, base_cls: type, annotation_index: int) -> Schema:
    """
    This finds the Pulsar Schema associated with a class given as a type annotation.

    eg, if you have class MyClass[MESSAGETYPE]: ... with subclass MySubclass(MyClass[Msg]) then
    get_schema_for_type_annotation(MySubclass().__class__, MyClass, 0) will return the Schema
    for Msg.
    """
    bases = types.get_original_bases(cls)
    for base in bases:
        if typing.get_origin(base) == base_cls:
            payloadobj_class = typing.get_args(base)[annotation_index]
            return JsonSchema(payloadobj_class)

    raise ValueError(f"{cls=} doesn't inherit from {base_cls=}")
