"""A payment waits for its exchange rate, and an overdraft starts a cooldown."""

from datetime import datetime

from pydantic import BaseModel, PositiveInt

from mz_workflows import App, Ctx, require, wait_for


class Account(BaseModel):
    pence: int


class Rate(BaseModel):
    cents: int


class Payment(BaseModel):
    payer: str
    pence: PositiveInt
    # The most euro cents the payer accepts for one pound.
    at_most: int
    pay_by: datetime


app = App("payments")
accounts = app.view("app.accounts", "name", Account, live=["pence"])
rates = app.view("app.rates", "pair", Rate, live=["cents"])
payments = app.view("app.payments", "id", Payment)
wallet = app.pool("wallet", over=accounts, limit="pence")
strikes = app.counter("strikes", window_ms=6_000)


def affordable(payment: Payment):
    yield require(strikes.count(payment.payer) <= 0)
    yield wait_for(rates.live("GBP/EUR").cents <= payment.at_most)
    # Only an overdraft adds a strike. A payment refused during the cooldown
    # fails the first rule instead, so trying again never extends it.
    yield wallet.take(payment.payer, payment.pence).otherwise(strikes.add(payment.payer))


@app.workflow(over=payments, final=True, rules=affordable)
async def pay(ctx: Ctx, payment: Payment) -> str:
    return ctx.finalize("paid", otherwise="not paid", deadline=payment.pay_by)
