// The TypeScript twin of `comparisons/common/services.py`: the external
// services, as stubs. Their bodies are irrelevant. Tests replace them.
// Reads of other teams' tables are not here: in Convex they are the mirror
// tables of `schema.ts`.

export type Ticket = { ticket_id: string; order_id: string; customer_id: string; body: string };
export type Order = { order_id: string; customer_id: string; total_cents: number; tracking_no: string | null };
export type PaymentState = { order_id: string; refunded_cents: number; open_chargeback: boolean };
export type Remedy = { kind: "refund" | "reply_only"; amount_cents: number };

export class PermanentFailure extends Error {}

const stub = (): never => {
  throw new Error("stub");
};

export const services = {
  llm: {
    remedy: async (_t: Ticket, _o: Order, _p: PaymentState): Promise<Remedy> => stub(),
  },
  payments: {
    /** Deduplicates by idempotency key for 24 hours. Throws PermanentFailure on refusal. */
    refund: async (_orderId: string, _amountCents: number, _key: string): Promise<void> => stub(),
    reverseRefund: async (_orderId: string, _amountCents: number, _key: string): Promise<void> => stub(),
  },
  mail: {
    /** Not idempotent: two calls send two emails. */
    send: async (_customerId: string, _subject: string, _body: string): Promise<void> => stub(),
  },
  carrier: {
    reship: async (_orderId: string, _key: string): Promise<string> => stub(),
  },
  warehouse: {
    hold: async (_orderId: string, _key: string): Promise<void> => stub(),
    release: async (_orderId: string, _key: string): Promise<void> => stub(),
  },
  perks: {
    grant: async (_customerId: string, _key: string): Promise<void> => stub(),
    revoke: async (_customerId: string, _key: string): Promise<void> => stub(),
  },
};
