"""A payment waits for its exchange rate, and an overdraft starts a cooldown."""

from datetime import datetime, timedelta

from pydantic import BaseModel, PositiveInt

from mz_workflows import App, Live, Proposal, ReadCtx, require, wait_for


class Account(BaseModel):
    pence: Live


class Rate(BaseModel):
    cents: Live


class Payment(BaseModel):
    payer: str
    pence: PositiveInt
    # The most euro cents the payer accepts for one pound.
    at_most: int
    pay_by: datetime


app = App("payments")
accounts = app.view("app.accounts", "name", Account)
rates = app.view("app.rates", "pair", Rate)
payments = app.view("app.payments", "id", Payment)
wallet = app.pool("wallet", over=accounts, limit="pence")
strikes = app.counter("strikes", window=timedelta(seconds=6))


def affordable(payment: Payment):
    yield require(strikes.count(payment.payer) <= 0)
    yield wait_for(rates.live("GBP/EUR").cents <= payment.at_most)
    # Only an overdraft adds a strike. A payment refused during the cooldown
    # fails the first rule instead, so trying again never extends it.
    yield wallet.take(payment.payer, payment.pence).otherwise(strikes.add(payment.payer))


@app.decision(over=payments, rules=affordable)
def pay(ctx: ReadCtx, payment: Payment) -> Proposal[str]:
    return Proposal("paid", otherwise="not paid", deadline=payment.pay_by)
