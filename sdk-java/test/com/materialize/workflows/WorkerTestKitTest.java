package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.materialize.workflows.WorkerTestKit.End;
import com.materialize.workflows.WorkerTestKit.Outcome;
import com.materialize.workflows.WorkerTestKit.Reply;
import com.materialize.workflows.WorkerTestKit.Request;
import com.materialize.workflows.WorkerTestKit.Responder;
import com.materialize.workflows.internal.NativeCore;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/** Handlers and functions in the test kit, on the native core. */
final class WorkerTestKitTest {
    public record Order(String id, String zone, long boxes) {}

    public record Rate(long price) {}

    public record Vote(String id, String outcome) {}

    public record Advice(String text) {}

    private static final Instant NOON = Instant.parse("2026-01-01T12:00:00Z");
    private static final Order ORDER = new Order("A", "west", 2);

    private static final View<Order> ORDERS = View.of("app.orders", Order.class, "id");
    private static final View<Rate> RATES = View.of("app.rates", Rate.class, "zone");
    private static final View<Vote> VOTES = View.of("app.votes", Vote.class, "id");
    private static final Pool TRUCKS = Pool.fixed("trucks", 5);

    private static final Observable<String, Long> TOLL =
            Observable.builder("toll", String.class, Long.class).build();
    private static final Action<Order, String> BOOK = Action.builder("book", Order.class, String.class)
            .key(Key.field("id"))
            .timeout(Duration.ofMillis(200))
            .lookupEvery(Duration.ofSeconds(1))
            .updatable()
            .undoable()
            .limitedBy(TRUCKS)
            .build();
    private static final Action<Order, String> PICK = compensable("pick");
    private static final Action<Order, String> SEND = compensable("send");
    private static final Model DESK = Model.of("desk", "v1");

    private static final Compute<Order, Long> QUOTE =
            Compute.builder("quote", Order.class, Long.class).reads(RATES).build();
    private static final Workflow<Order, String> SHIP = Workflow.builder("ship", ORDERS, String.class)
            .calls(QUOTE)
            .observes(TOLL)
            .commits(BOOK)
            .build();
    private static final Workflow<Order, Long> AGREE =
            Workflow.builder("agree", ORDERS, Long.class).calls(QUOTE).build();
    private static final Workflow<Order, String> NEED = Workflow.builder("need", ORDERS, String.class)
            .reads(RATES, VOTES)
            .build();
    private static final Workflow<Order, String> REMIND =
            Workflow.builder("remind", ORDERS, String.class).maintains(BOOK).build();
    private static final Loop<Long, Long> STEPS = Loop.builder("steps", Long.class, Long.class).build();
    private static final Workflow<Order, Long> COUNT =
            Workflow.builder("count", ORDERS, Long.class).loops(STEPS).build();
    private static final Decision<Order, String> CLAIM = Decision.builder("claim", ORDERS, String.class)
            .reads(VOTES)
            .limitedBy(TRUCKS)
            .build();
    private static final Saga<Order, String> SELL =
            Saga.builder("sell", ORDERS, String.class).commits(PICK, SEND).build();
    private static final Agent<Order, Advice> ADVISE = Agent.over("advise", ORDERS, Advice.class)
            .model(DESK)
            .instructions("Advise.")
            .build();
    private static final ApplicationDefinition DEFINITION =
            ApplicationDefinition.of("kit", SHIP, AGREE, NEED, REMIND, COUNT, CLAIM, SELL, ADVISE);

    private static final Proposal<String> PROPOSAL = Proposal.of("won")
            .otherwise("lost")
            .deadline(NOON)
            .review(Review.of(VOTES, "approved", Map.of("rejected", "no", "expired", "late"))
                    .timeout(Duration.ofHours(1)));

    private WorkerTestKitTest() {}

    static void register(Tests tests) {
        if (System.getProperty(NativeCore.LIBRARY) == null) {
            System.out.println("skip  the test kit, because sdk-core has no release build");
            return;
        }
        tests.test("the kit reports each end of an action", WorkerTestKitTest::applied);
        tests.test("the kit calls updates, lookups and undos", WorkerTestKitTest::followed);
        tests.test("the kit asks an observable", WorkerTestKitTest::observed);
        tests.test("the kit answers what a function asks for", WorkerTestKitTest::finished);
        tests.test("the kit says why a function did not finish", WorkerTestKitTest::stopped);
        tests.test("the kit keeps a frozen answer", WorkerTestKitTest::frozen);
        tests.test("the kit goes on after the call budget", WorkerTestKitTest::budget);
        tests.test("the kit returns the proposal of a decision", WorkerTestKitTest::decided);
        tests.test("the kit reverses the steps of a saga", WorkerTestKitTest::reversed);
        tests.test("the kit asks the responder for a model", WorkerTestKitTest::advised);
        tests.test("a problem of the test reaches the test", WorkerTestKitTest::mistakes);
    }

    private static Action<Order, String> compensable(String name) {
        return Action.builder(name, Order.class, String.class)
                .key(Key.field("id"))
                .compensable()
                .build();
    }

    private static WorkerTestKit kit() {
        var app = Application.builder(DEFINITION);
        app.bind(QUOTE)
                .handle((ctx, order) ->
                        ctx.read(RATES, order.zone()).toOptional().orElseThrow().price() * order.boxes());
        app.bind(SHIP).handle(WorkerTestKitTest::ship);
        app.bind(AGREE).handle((ctx, order) -> ctx.freeze(QUOTE, order) + 1);
        app.bind(NEED).handle((ctx, order) -> {
            var rate = ctx.read(RATES, order.zone());
            // The wait is for the first of two reads.
            var vote = ctx.read(VOTES, order.id()).toOptional().map(Vote::outcome);
            return rate.orElseWait().price() + " " + vote.orElse("open");
        });
        app.bind(REMIND).handle((ctx, order) -> {
            ctx.maintain(BOOK, order);
            ctx.sleepUntil(NOON);
            return "at " + ctx.readAt();
        });
        app.bind(STEPS)
                .step((_, position, state, limit) ->
                        position + 1 == limit ? Iteration.stop(state + 1) : Iteration.next(state + 1));
        app.bind(COUNT).handle((ctx, order) -> ctx.loop(STEPS, 0L, order.boxes()));
        app.bind(CLAIM)
                .rules(order -> List.of(TRUCKS.take("all", order.boxes())))
                .handle((_, _) -> PROPOSAL);
        app.bind(SELL).handle((saga, order) -> {
            saga.commit(PICK, order);
            return saga.commit(SEND, order);
        });
        app.bind(PICK).apply((_, _) -> "").compensate((ctx, receipt) -> {
            equal("A", ctx.key());
            equal("picked", receipt);
        });
        app.bind(SEND).apply((_, _) -> "").compensate((_, _) -> {});
        app.bind(ADVISE).prompt(order -> "Advise on " + order.id());
        app.bind(DESK).reply(_ -> {
            throw new AssertionError("the responder answers for a model");
        });
        app.bind(TOLL).handle(zone -> switch (zone) {
            case "west" -> 3L;
            case "none" -> null;
            default -> throw new ObservationFailedException("no toll");
        });
        app.bind(BOOK)
                .rules(order -> List.of(TRUCKS.take("all", order.boxes())))
                .applyMeasured(WorkerTestKitTest::book)
                .update((request, receipt, order) -> receipt + "+" + request.key() + order.boxes())
                .lookup((request, _) -> {
                    if (request.key().equals("B")) {
                        throw new EffectUnknownException("not listed");
                    }
                    return "found " + request.key();
                })
                .undo((request, receipt) -> {
                    if (!receipt.equals("truck-" + request.key())) {
                        throw new EffectRefusedException("not booked");
                    }
                });
        return WorkerTestKit.of(app.build());
    }

    private static Measured<String> book(ActionContext request, Order order) throws Exception {
        return switch (order.zone()) {
            case "full" -> throw new EffectRefusedException("full");
            case "busy" -> throw new RetryableException("busy");
            case "broken" -> throw new IllegalStateException("secret");
            case "slow" -> {
                Thread.sleep(Duration.ofMinutes(1));
                yield Measured.unreported("late");
            }
            case "free" -> Measured.unreported("truck-" + request.key());
            default -> new Measured<>("truck-" + request.key(), order.boxes());
        };
    }

    private static String ship(WorkflowContext ctx, Order order) throws EffectUnknownException {
        long price = ctx.call(QUOTE, order);
        var truck = ctx.commit(BOOK, order);
        var toll = ctx.observe(TOLL, order.zone());
        try {
            ctx.awaitAll(truck, toll);
            return truck.await() + "/" + (price + toll.await());
        } catch (EffectRefusedException refused) {
            return "declined: " + refused.getMessage();
        }
    }

    /** Has the rate and the toll, and says this about a booking. */
    private static Responder booking(Reply reply) {
        return request -> switch (request) {
            case Request.Read(var view, var key) when view == RATES && key.equals("west") -> Reply.of(new Rate(4));
            case Request.Question(var source, var zone) when source == TOLL && zone.equals("west") -> Reply.of(3L);
            case Request.Commit(var action, var target) when action == BOOK && target.equals(ORDER) -> reply;
            default -> throw new IllegalArgumentException("unexpected " + request);
        };
    }

    private static Order to(String zone) {
        return new Order("A", zone, 2);
    }

    private static void applied() {
        var kit = kit();
        equal(new Outcome.Returned<>("truck-A", OptionalLong.of(2)), kit.apply(BOOK, ORDER));
        equal(new Outcome.Returned<>("truck-A"), kit.apply(BOOK, to("free")));
        equal(new Outcome.Refused<>("full"), kit.apply(BOOK, to("full")));
        equal(new Outcome.Retryable<>("busy"), kit.apply(BOOK, to("busy")));
        // The core words these, and keeps the message of the exception out of them.
        equal(new Outcome.Unknown<>("the provider failed"), kit.apply(BOOK, to("broken")));
        equal(new Outcome.Unknown<>("no answer within 0.2 seconds"), kit.apply(BOOK, to("slow")));
    }

    private static void followed() {
        var kit = kit();
        equal(new Outcome.Returned<>("old+A2"), kit.update(BOOK, ORDER, "old"));
        equal(new Outcome.Returned<>("found A"), kit.lookup(BOOK, ORDER));
        equal(new Outcome.Unknown<>("not listed"), kit.lookup(BOOK, new Order("B", "west", 1)));
        equal(new Outcome.Returned<Void>(null), kit.undo(BOOK, ORDER, "truck-A"));
        equal(new Outcome.Returned<Void>(null), kit.compensate(PICK, ORDER, "picked"));
        equal(new Outcome.Refused<>("not booked"), kit.undo(BOOK, ORDER, "truck-B"));
        fails(IllegalStateException.class, "no such handler", () -> kit.lookup(PICK, ORDER));
    }

    private static void observed() {
        var kit = kit();
        equal(new Outcome.Returned<>(3L), kit.observe(TOLL, "west"));
        equal(new Outcome.Refused<>("no toll"), kit.observe(TOLL, "east"));
        fails(IllegalStateException.class, "the observation was invalid", () -> kit.observe(TOLL, "none"));
    }

    private static void finished() {
        var run = kit().answering(booking(Reply.json(" \"truck-7\" "))).run(SHIP, ORDER);
        equal("truck-7/11", run.result());
        equal(
                List.of(
                        new Request.Read(RATES, "west"),
                        new Request.Commit(BOOK, ORDER),
                        new Request.Question(TOLL, "west")),
                run.requests());
        equal("declined: full", kit().answering(booking(Reply.refused("full"))).run(SHIP, ORDER).result());
        equal(8L, kit().answering(booking(Reply.pending())).run(QUOTE, ORDER).result());
    }

    private static void stopped() {
        var kit = kit();
        var waiting = kit.run(SHIP, ORDER);
        equal(new End.Waiting<>(), waiting.end());
        equal(List.of(new Request.Read(RATES, "west")), waiting.requests());
        fails(IllegalStateException.class, "did not finish: Waiting", waiting::result);
        equal(new End.Waiting<>(), kit.answering(booking(Reply.pending())).run(SHIP, ORDER).end());
        var nothing = kit.answering(_ -> Reply.absent()).run(NEED, ORDER);
        equal(new End.Waiting<>(Optional.of(new Request.Read(RATES, "west"))), nothing.end());
        equal(List.of(new Request.Read(RATES, "west"), new Request.Read(VOTES, "A")), nothing.requests());
        fails(IllegalStateException.class, "west", nothing::result);
        equal(new End.Paused<>(), kit.answering(booking(Reply.unknown("lost"))).run(SHIP, ORDER).end());

        // The hold is asked for although nothing waits for it.
        var asleep = kit.run(REMIND, ORDER);
        equal(new End.Sleeping<>(NOON), asleep.end());
        equal(List.of(new Request.Hold(BOOK, ORDER, Optional.empty())), asleep.requests());
        equal("at " + NOON, kit.at(NOON).run(REMIND, ORDER).result());
    }

    private static void frozen() {
        var asked = new ArrayList<Request>();
        var run = kit().answering(request -> {
                    asked.add(request);
                    return Reply.of(new Rate(4));
                })
                .run(AGREE, ORDER);
        equal(9L, run.result());
        equal(List.of(new Request.Read(RATES, "west")), asked);
        equal(asked, run.requests());
    }

    private static void budget() {
        long steps = Worker.MAX_CALL_BUDGET + 500;
        equal(steps, kit().run(COUNT, new Order("A", "west", steps)).result());
    }

    private static void decided() {
        var run = kit().run(CLAIM, ORDER);
        equal(PROPOSAL, run.result());
        equal(List.of(), run.requests());
    }

    private static void reversed() {
        var run = kit().answering(request -> switch (request) {
                    case Request.Commit(var action, _) when action == PICK -> Reply.of("picked");
                    case Request.Commit _ -> Reply.refused("closed");
                    default -> Reply.of(null);
                })
                .run(SELL, ORDER);
        equal(new SagaResult.Compensated<>("send", "closed"), run.result());
        equal(
                List.of(
                        new Request.Commit(PICK, ORDER),
                        new Request.Commit(SEND, ORDER),
                        new Request.Reversal(PICK, ORDER)),
                run.requests());
    }

    private static void advised() {
        var run = kit().answering(request -> {
                    if (request instanceof Request.Question(var source, ModelRequest turn) && source == DESK) {
                        return Reply.of(Scripted.answer(new Advice(turn.prompt())));
                    }
                    throw new IllegalArgumentException("unexpected " + request);
                })
                .run(ADVISE, ORDER);
        equal(new Advice("Advise on A"), ((AgentRun.Answered<Advice>) run.result()).output());
        equal(1, run.requests().size());
    }

    private static void mistakes() {
        var kit = kit();
        var type = IllegalArgumentException.class;
        var other = Compute.builder("quote", Order.class, Long.class).reads(RATES).build();
        fails(type, "is not part of it", () -> kit.run(other, ORDER));
        fails(type, "after the epoch", () -> kit.at(Instant.EPOCH));
        fails(type, "needs a", () -> kit.answering(_ -> Reply.of("4")).run(QUOTE, ORDER));
        fails(type, "does not fit", () -> kit.answering(_ -> Reply.refused("no")).run(QUOTE, ORDER));
        fails(NullPointerException.class, "returned null", () -> kit.answering(_ -> null).run(QUOTE, ORDER));
        fails(IllegalStateException.class, "quote failed", () -> kit.answering(_ -> Reply.absent()).run(QUOTE, ORDER));

        var problem = new Exception("the fixture is gone");
        try {
            kit.answering(_ -> {
                        throw problem;
                    })
                    .run(QUOTE, ORDER);
        } catch (IllegalStateException failed) {
            equal(problem, failed.getCause());
            return;
        }
        throw new AssertionError("the run ignored its responder");
    }
}
