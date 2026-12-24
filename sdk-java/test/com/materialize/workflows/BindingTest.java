package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;
import static shipping.Shipping.BOOK;
import static shipping.Shipping.DEFINITION;
import static shipping.Shipping.ORDERS;
import static shipping.Shipping.QUOTE;
import static shipping.Shipping.SHIP;
import static shipping.Shipping.TRUCKS;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import shipping.Carrier;
import shipping.ShippingApp;
import shipping.Shipping.Order;

/** Which code an application accepts, and what its registry then holds. No workflow runs here. */
public final class BindingTest {
    private static final ActionContext REQUEST = new ActionContext("op-1", "ship:A", "A");
    private static final Order ORDER = new Order("A", "West", 3);

    private BindingTest() {}

    static void register(Tests tests) {
        tests.test("a complete application has code for every name", BindingTest::complete);
        tests.test("the carrier adapter keeps refusals apart from everything else", BindingTest::adapter);
        tests.test("all missing code is reported together", BindingTest::missing);
        tests.test("optional code needs a declaration", BindingTest::undeclared);
        tests.test("a decision needs a handler, and rules exactly if it is limited", BindingTest::decisions);
        tests.test("code is bound once and to the exact definition", BindingTest::misplaced);
        tests.test("two applications share definitions and not code", BindingTest::reuse);
        tests.test("a policy can only name the pools of its action", BindingTest::policyGrants);
        tests.test("an application does not change with its builder", BindingTest::immutable);
    }

    /** A service that records its requests and has fixed answers. */
    private static final class Script implements Carrier {
        final List<String> requests = new ArrayList<>();
        Exception failure;
        String booking;

        @Override
        public String reserve(String requestId, String orderId, String zone, long boxes)
                throws IOException, Declined {
            requests.add(requestId + " " + orderId + " " + zone + " " + boxes);
            switch (failure) {
                case null -> {}
                case Declined declined -> throw declined;
                case IOException broken -> throw broken;
                default -> throw new AssertionError(failure);
            }
            return "truck-1";
        }

        @Override
        public Optional<String> find(String requestId, String orderId) {
            requests.add("find " + requestId);
            return Optional.ofNullable(booking);
        }
    }

    @SuppressWarnings("unchecked") // Only for the book action, which has these types.
    private static Callbacks.Provider<Order, String> book(Application app) {
        return (Callbacks.Provider<Order, String>) app.callbacks().actions().get("book");
    }

    private static void complete() {
        var app = ShippingApp.application(new Script());
        equal(Set.of("quote", "ship"), app.callbacks().functions().keySet());
        equal(Set.of("book"), app.callbacks().actions().keySet());
        equal(Order.class, app.callbacks().functions().get("ship").input());
        equal(Long.class, app.callbacks().functions().get("quote").output());
        equal(List.of(TRUCKS.take("all", 3)), book(app).rules(ORDER));
    }

    private static void adapter() throws Exception {
        var carrier = new Script();
        var book = book(ShippingApp.application(carrier));
        equal("truck-1", book.apply().handle(REQUEST, ORDER));

        carrier.failure = new Carrier.Declined("no room");
        fails(EffectRefusedException.class, "no room", () -> book.apply().handle(REQUEST, ORDER));
        carrier.failure = new IOException("connection reset");
        fails(IOException.class, "connection reset", () -> book.apply().handle(REQUEST, ORDER));

        fails(EffectUnknownException.class, "not listed yet", () -> book.lookup().handle(REQUEST, ORDER));
        carrier.booking = "truck-9";
        equal("truck-9", book.lookup().handle(REQUEST, ORDER));
        equal(
                List.of("op-1 A West 3", "op-1 A West 3", "op-1 A West 3", "find op-1", "find op-1"),
                carrier.requests);
    }

    private static void missing() {
        var app = Application.builder(DEFINITION);
        app.bind(QUOTE);
        fails(
                IllegalStateException.class,
                "application shipping-1: compute quote needs handle, workflow ship needs handle, "
                        + "action book needs apply, action book needs lookup, action book needs rules",
                app::build);
    }

    private static void undeclared() {
        var plain = Action.builder("plain", String.class, String.class).key(Key.self()).build();
        var workflow = Workflow.builder("w", ORDERS, String.class).commits(plain).build();
        var binding = Application.builder(ApplicationDefinition.of("b", workflow)).bind(plain);
        fails(IllegalStateException.class, "declare lookupEvery", () -> binding.lookup((_, target) -> target));
        fails(IllegalStateException.class, "declare limitedBy", () -> binding.rules(_ -> List.of()));
    }

    private static void decisions() {
        var ruled = Decision.builder("claim", ORDERS, String.class).limitedBy(TRUCKS).build();
        var plain = Decision.builder("plain", ORDERS, String.class).build();
        var app = Application.builder(ApplicationDefinition.of("b", ruled, plain));
        fails(
                IllegalStateException.class,
                "decision claim needs handle, decision claim needs rules, decision plain needs handle",
                app::build);
        fails(IllegalStateException.class, "declare limitedBy", () -> app.bind(plain).rules(_ -> List.of()));

        app.bind(plain).handle((_, _) -> Proposal.of("yes"));
        fails(
                IllegalStateException.class,
                "handle is already bound",
                () -> app.bind(plain).handle((_, _) -> Proposal.of("no")));
        var bikes = Pool.fixed("bikes", 1);
        app.bind(ruled).handle((_, _) -> Proposal.of("won").otherwise("lost")).rules(_ -> List.of(bikes.take("all", 1)));
        @SuppressWarnings("unchecked") // The claim decision has these types.
        var claim = (Callbacks.Decider<Order, String>) app.build().callbacks().decisions().get("claim");
        fails(IllegalStateException.class, "its policy names pool bikes", () -> claim.rules(ORDER));
    }

    private static void misplaced() {
        var app = Application.builder(DEFINITION);
        app.bind(QUOTE).handle((_, _) -> 1L);
        fails(IllegalStateException.class, "handle is already bound", () -> app.bind(QUOTE).handle((_, _) -> 2L));
        fails(NullPointerException.class, "action book: apply", () -> app.bind(BOOK).apply(null));

        var twin = Compute.builder("quote", Order.class, Long.class).build();
        fails(IllegalArgumentException.class, "this compute quote is not part of it", () -> app.bind(twin));
    }

    private static void reuse() throws Exception {
        var express = Workflow.builder("express", ORDERS, String.class).commits(BOOK).build();
        var app = Application.builder(ApplicationDefinition.of("express-1", express));
        app.bind(express).handle((ctx, order) -> {
            try {
                return ctx.commit(BOOK, order).await();
            } catch (EffectRefusedException refused) {
                return "declined";
            }
        });
        app.bind(BOOK).rules(_ -> List.of()).apply((_, _) -> "bike-1").lookup((_, _) -> "bike-1");
        var bikes = app.build();
        var trucks = ShippingApp.application(new Script());

        equal("bike-1", book(bikes).apply().handle(REQUEST, ORDER));
        equal("truck-1", book(trucks).apply().handle(REQUEST, ORDER));
        equal(true, book(bikes).definition() == book(trucks).definition());
        equal(Set.of("express"), bikes.callbacks().functions().keySet());
        fails(
                IllegalArgumentException.class,
                "application express-1: this workflow ship is not part of it",
                () -> Application.builder(bikes.definition()).bind(SHIP));
    }

    private static void policyGrants() {
        var bikes = Pool.fixed("bikes", 1);
        var app = Application.builder(DEFINITION);
        app.bind(QUOTE).handle((_, _) -> 1L);
        app.bind(SHIP).handle((_, _) -> "");
        app.bind(BOOK)
                .rules(order -> List.of(bikes.take("all", order.boxes())))
                .apply((_, _) -> "")
                .lookup((_, _) -> "");
        var book = book(app.build());
        fails(IllegalStateException.class, "its policy names pool bikes", () -> book.rules(ORDER));
    }

    private static void immutable() {
        var app = Application.builder(DEFINITION);
        app.bind(QUOTE).handle((_, _) -> 1L);
        app.bind(SHIP).handle((_, _) -> "");
        app.bind(BOOK).rules(_ -> List.of()).apply((_, _) -> "").lookup((_, _) -> "");
        var built = app.build();
        fails(UnsupportedOperationException.class, "", () -> built.callbacks().actions().clear());
        fails(UnsupportedOperationException.class, "", () -> DEFINITION.actions().clear());
        equal(false, built.callbacks() == app.build().callbacks());
    }
}
