"""Shared domain types and service stubs for the comparison scenarios.

The functions are stubs: their bodies are irrelevant to the comparison. Their
signatures and contracts are what every implementation programs against.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, TypeVar

T = TypeVar("T")


@dataclass
class Ticket:
    ticket_id: str
    order_id: str
    customer_id: str
    body: str


@dataclass
class Order:
    order_id: str
    customer_id: str
    total_cents: int
    tracking_no: str | None


@dataclass
class PaymentState:
    order_id: str
    refunded_cents: int
    open_chargeback: bool


@dataclass
class Remedy:
    kind: Literal["refund", "reply_only"]
    amount_cents: int = 0


@dataclass
class Invoice:
    invoice_id: str
    currency: str
    total_cents: int


@dataclass
class InvoicePage:
    invoices: list[Invoice]
    next_cursor: str | None


@dataclass
class DueInvoice:
    """A row of `invoices`, which S11 chases until it is paid."""

    invoice_id: str
    customer_id: str
    amount_cents: int
    due_at: float  # Epoch seconds.


@dataclass
class DunningPolicy:
    reminder_days: list[int]  # Days after the due date: 1, 3 and 7.
    suspend_after_days: int  # 14.


@dataclass
class ChatMessage:
    role: Literal["user", "assistant", "tool"]
    content: str


@dataclass
class ModelTurn:
    """The model either answers or asks for one tool call."""

    answer: str | None = None
    tool: Literal["lookup_order", "track_shipment"] | None = None
    tool_arg: str | None = None


class PermanentFailure(Exception):
    """The service refused the request. Retrying will not help."""


class db:
    """Reads of the Postgres tables other teams own. Not available to mz-workflows,
    which reads the same tables as Materialize views ingested by CDC."""

    @staticmethod
    async def order(order_id: str) -> Order | None: ...

    @staticmethod
    async def payment_state(order_id: str) -> PaymentState | None: ...

    @staticmethod
    async def shipment_status(tracking_no: str) -> Literal["in_transit", "delivered", "lost"] | None: ...

    @staticmethod
    async def auto_limit_cents() -> int:
        raise NotImplementedError

    @staticmethod
    async def customer_tier(customer_id: str) -> Literal["standard", "gold"] | None:
        """`customers.tier`, the table S8 adds."""

    @staticmethod
    async def recalled(order_id: str) -> bool:
        """Whether `recalled_orders` has a row for the order (S9)."""
        raise NotImplementedError

    @staticmethod
    async def dunning_policy() -> DunningPolicy:
        """The `dunning_policy` row finance edits (S11)."""
        raise NotImplementedError


class llm:
    @staticmethod
    async def complete(prompt: str, output: type[T]) -> T:
        """One model call on a prompt, its answer parsed into `output`. Not deterministic."""
        raise NotImplementedError

    @staticmethod
    async def remedy(ticket: Ticket, order: Order, payment: PaymentState) -> Remedy:
        """One model call. Not deterministic: two calls may disagree."""
        raise NotImplementedError

    @staticmethod
    async def fraud_review(customer_id: str) -> Literal["low", "high"]:
        """One model call over the customer's history."""
        raise NotImplementedError

    @staticmethod
    async def chat(history: list[ChatMessage]) -> ModelTurn:
        raise NotImplementedError


class payments:
    @staticmethod
    async def refund(order_id: str, amount_cents: int, idempotency_key: str) -> None:
        """Deduplicates by idempotency_key for 24 hours. Raises PermanentFailure on refusal."""

    @staticmethod
    async def reverse_refund(order_id: str, amount_cents: int, idempotency_key: str) -> None: ...


class mail:
    @staticmethod
    async def send(to_customer_id: str, subject: str, body: str) -> None:
        """Not idempotent: two calls send two emails."""


class carrier:
    @staticmethod
    async def reship(order_id: str, idempotency_key: str) -> str:
        """Returns the new tracking number."""
        raise NotImplementedError

    @staticmethod
    async def track(tracking_no: str) -> str:
        raise NotImplementedError


class invoices:
    @staticmethod
    async def list_page(customer_id: str, cursor: str | None) -> InvoicePage:
        raise NotImplementedError


class travel:
    @staticmethod
    async def book_flight(trip_id: str, idempotency_key: str) -> str:
        """Returns a booking reference. Raises PermanentFailure if sold out."""
        raise NotImplementedError

    @staticmethod
    async def book_hotel(trip_id: str, idempotency_key: str) -> str:
        raise NotImplementedError

    @staticmethod
    async def book_car(trip_id: str, idempotency_key: str) -> str:
        raise NotImplementedError

    @staticmethod
    async def cancel_flight(ref: str, idempotency_key: str) -> None: ...

    @staticmethod
    async def cancel_hotel(ref: str, idempotency_key: str) -> None: ...

    @staticmethod
    async def cancel_car(ref: str, idempotency_key: str) -> None: ...


class warehouse:
    """Shipment holds, which S9 places on recalled orders."""

    @staticmethod
    async def hold(order_id: str, idempotency_key: str) -> None: ...

    @staticmethod
    async def release(order_id: str, idempotency_key: str) -> None: ...


class perks:
    """The shipping provider's expedited-shipping perk, which S10 grants to gold customers."""

    @staticmethod
    async def grant(customer_id: str, idempotency_key: str) -> None: ...

    @staticmethod
    async def revoke(customer_id: str, idempotency_key: str) -> None: ...


class accounts:
    """Customer accounts, which S11 suspends while an invoice stays unpaid."""

    @staticmethod
    async def suspend(customer_id: str, invoice_id: str, idempotency_key: str) -> None:
        """One hold per invoice. The account is suspended while any of its holds stands."""

    @staticmethod
    async def reinstate(customer_id: str, invoice_id: str, idempotency_key: str) -> None: ...
