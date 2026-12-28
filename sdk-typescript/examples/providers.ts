// Asks for a price, books at a carrier and sets a budget aside. tests/conformance/embedded/providers.py and
// sdk-java/example/shipping/Providers.java build the same artifact and take the same arguments.
//
//     node sdk-typescript/build/examples/providers.js ARTIFACT           write the artifact
//     node sdk-typescript/build/examples/providers.js ARTIFACT WS_URL    serve it
import {
  ObservationFailed,
  Refused,
  Retryable,
  Rule,
  action,
  allocation,
  application,
  counter,
  measured,
  observable,
  pool,
  t,
  view,
  workflow,
} from "../src/index.js";
import { exportOrServe } from "./command.js";

export const Request = t.record({ id: t.text, zone: t.text, units: t.integer });
export const Site = t.record({ zone: t.text, cents: t.integer, price: t.integer });

export const requests = view("app.requests", { key: "id", row: Request });
export const sites = view("app.sites", { key: "zone", row: Site, live: ["cents", "price"] });

export const tokens = pool("tokens", { limit: 100, windowMs: 60_000 });
export const budget = pool("budget", { over: sites, limit: "cents", price: "price" });
export const failures = counter("failures", { windowMs: 10_000 });
export const booked = counter("booked");

/** The price of some units in a zone, which are separate arguments on the wire. */
export const quote = observable("quote", {
  input: t.arguments({ zone: t.text, units: t.integer }),
  output: t.integer,
  version: "2",
  ttlMs: 60_000,
  timeoutMs: 5_000,
  limitedBy: [tokens, failures],
  // Without reserveAfterMs, later questions that fit can always pass a waiting one.
  deferMs: 1_000,
});

export const book = action("book", {
  target: Request,
  receipt: t.text,
  key: "id",
  timeoutMs: 5_000,
  updatable: true,
  undoable: true,
  limitedBy: [tokens, booked],
  reserveAfterMs: 0,
});

/** Sets a budget aside. The runtime carries it out without a provider. */
export const reserve = allocation("reserve", {
  target: Request,
  key: "id",
  limitedBy: [budget, sites, booked],
  waitForRoom: true,
  reserveAfterMs: 30_000,
});

export const price = workflow("price", { over: requests, output: t.integer, observes: [quote] });
export const invoice = workflow("invoice", {
  over: requests,
  output: t.text,
  reads: [price],
  maintains: [book],
});
export const stow = workflow("stow", {
  over: requests,
  output: t.text,
  maintains: [reserve],
  commits: [reserve],
});

export const definition = application("providers-1", price, invoice, stow);

/** Bind the code. The zone of a request chooses how its provider answers. */
export function providers() {
  return definition
    .bindings()
    .bind(quote, {
      rules: ({ zone, units }) => [
        tokens.estimate(zone, units * 2),
        Rule.waitFor(failures.count(zone).atMost(1)),
        failures.add(zone).when("failed"),
      ],
      handle({ zone, units }) {
        switch (zone) {
          case "closed":
            throw new ObservationFailed("closed");
          case "busy":
            throw new Retryable("busy");
          case "broken":
            throw new Error("this text stays in the worker");
          default:
            return measured(units * 4, units);
        }
      },
    })
    .bind(book, {
      rules: (request) => [
        tokens.estimate("book", request.units * 2),
        booked.add(request.zone).when("done"),
      ],
      apply(ctx, { zone, units }) {
        switch (zone) {
          case "closed":
            throw new Refused("closed");
          case "busy":
            throw new Retryable("busy");
          default:
            return measured(`${ctx.key}/${units}`, units);
        }
      },
      update: (ctx, receipt, { units }) => measured(`${receipt}>${ctx.key}/${units}`, units),
      undo(ctx, receipt) {
        if (!receipt.startsWith(`${ctx.key}/`)) throw new Error("the receipt is for another booking");
      },
    })
    .bind(reserve, {
      rules: ({ zone, units }) => [
        budget.take(zone, units),
        Rule.require(sites.live(zone, "price").atMost(100)),
        Rule.require(booked.count(zone).atMost(9)),
      ],
    })
    .bind(price, async (ctx, { zone, units }) => {
      try {
        return await ctx.observe(quote, { zone, units });
      } catch (error) {
        // Only -1 is right, because a question fails in its own way.
        if (error instanceof ObservationFailed) return -1;
        if (error instanceof Refused) return -2;
        throw error;
      }
    })
    .bind(invoice, async (ctx, request) => {
      const cents = await ctx.rows(price).get(request.id);
      if (cents === undefined) return "unpriced";
      try {
        return `${await ctx.maintain(book, request)}=${cents}`;
      } catch (error) {
        if (error instanceof Refused) return "refused";
        throw error;
      }
    })
    .bind(stow, async (ctx, request) => {
      try {
        // The receipt of an allocation is its target.
        const held = await ctx.maintain(reserve, request, 60_000);
        return `${held.zone}/${held.units}`;
      } catch (error) {
        if (error instanceof Refused) return "full";
        throw error;
      }
    });
}

if (import.meta.main) await exportOrServe(definition, providers);
