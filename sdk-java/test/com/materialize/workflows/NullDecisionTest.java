package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.Core;
import com.materialize.workflows.internal.Transport;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Decide;
import com.materialize.workflows.internal.host.Idle;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.Resume;
import com.materialize.workflows.internal.host.Run;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import shipping.Shipping;
import shipping.Shipping.Order;

/** A decision can publish null, which differs from publishing nothing. The core is a script. */
final class NullDecisionTest {
    public record Vote(String outcome) {}

    @Inline
    public record Seat(Optional<String> number) {}

    private static final View<Vote> VOTES = View.of("app.votes", Vote.class, "admission");
    private static final Seat NONE = new Seat(Optional.empty());
    private static final Output IDLE = Output.newBuilder().setIdle(Idle.getDefaultInstance()).build();

    private NullDecisionTest() {}

    static void register(Tests tests) {
        tests.test("a decision without a result publishes null", NullDecisionTest::nothing);
        tests.test("a null fallback differs from none", NullDecisionTest::fallback);
        tests.test("a review can release null", NullDecisionTest::review);
        tests.test("a review keeps its own copy of the outcomes", NullDecisionTest::outcomes);
        tests.test("an inline optional result can be absent", NullDecisionTest::optional);
        tests.test("a result of any type can be null", NullDecisionTest::any);
        tests.test("null is refused where the result needs a value", NullDecisionTest::refused);
        tests.test("a read tells an absent value from an undecided row", NullDecisionTest::reads);
    }

    private static void nothing() throws Exception {
        equal(proposed("null").build(), decide(Void.class, (_, _) -> Proposal.of(null)));
    }

    private static void fallback() throws Exception {
        equal(Optional.empty(), Proposal.of("won").otherwise());
        equal(
                Optional.of(new Proposal.Fallback<Void>(null)),
                Proposal.<Void>of(null).otherwise(null).otherwise());
        equal(
                proposed("null").setOtherwise("null").setDeadlineMs(5_000).build(),
                decide(Void.class, (_, _) ->
                        Proposal.<Void>of(null).otherwise(null).deadline(Instant.ofEpochMilli(5_000))));
    }

    private static void review() throws Exception {
        var pending = com.materialize.workflows.internal.host.Review.newBuilder()
                .setSource("app.votes")
                .setAccept("approved")
                .putRelease("rejected", "null")
                .putRelease("expired", "null")
                .setTimeoutMs(3_600_000);
        equal(
                proposed("null").setPending(pending).build(),
                decide(Void.class, (_, _) -> Proposal.<Void>of(null)
                        .review(Review.<Void>of(VOTES, "approved", Map.of())
                                .release("rejected", null)
                                .release("expired", null)
                                .timeout(Duration.ofHours(1)))));
    }

    private static void outcomes() {
        var results = new HashMap<String, Void>();
        results.put("rejected", null);
        var review = Review.of(VOTES, "approved", results);
        results.clear();
        equal(true, review.release().containsKey("rejected"));
        fails(UnsupportedOperationException.class, "", () -> review.release().clear());

        var more = review.release("late", null);
        equal(List.of("rejected", "late"), List.copyOf(more.release().keySet()));
        equal(1, review.release().size());

        var type = IllegalArgumentException.class;
        fails(type, "rejected has a result already", () -> review.release("rejected", null));
        fails(type, "cannot both accept and release", () -> review.release("approved", null));
        fails(type, "an outcome must be nonempty", () -> review.release(null, null));
        fails(type, "a timeout needs a result for expired", () -> review.timeout(Duration.ofHours(1)));
    }

    private static void optional() throws Exception {
        var pending = com.materialize.workflows.internal.host.Review.newBuilder()
                .setSource("app.votes")
                .setAccept("approved")
                .putRelease("rejected", "null")
                .putRelease("moved", "\"B2\"");
        var moved = new Seat(Optional.of("B2"));
        equal(
                proposed("\"A1\"").setOtherwise("null").setPending(pending).build(),
                decide(Seat.class, (_, _) -> Proposal.of(new Seat(Optional.of("A1")))
                        .otherwise(NONE)
                        .review(Review.of(VOTES, "approved", Map.of("rejected", NONE, "moved", moved)))));
        equal(proposed("null").build(), decide(Seat.class, (_, _) -> Proposal.of(NONE)));
    }

    private static void any() throws Exception {
        equal(
                proposed("null").setOtherwise("1").build(),
                decide(Object.class, (_, _) -> Proposal.of(null).otherwise(1L)));
    }

    private static void refused() {
        var type = IllegalArgumentException.class;
        String text = "null is not a java.lang.String";
        fails(type, text, () -> decide(String.class, (_, _) -> Proposal.of(null)));
        fails(type, text, () -> decide(String.class, (_, _) -> Proposal.of("won").otherwise(null)));
        fails(type, text, () -> decide(String.class, (_, _) -> Proposal.of("won")
                .review(Review.<String>of(VOTES, "approved", Map.of()).release("rejected", null))));
        // The value inside the record can be absent, but the record cannot be null.
        fails(type, "null is not a " + Seat.class.getTypeName(),
                () -> decide(Seat.class, (_, _) -> Proposal.of(null)));
        fails(type, "decision claim: the handler returned null", () -> decide(Void.class, (_, _) -> null));
    }

    private static void reads() throws Exception {
        equal(Optional.empty(), read(Seat.class, null));
        equal(Optional.of(NONE), read(Seat.class, "null"));
        equal(Optional.of(new Seat(Optional.of("A1"))), read(Seat.class, "\"A1\""));

        // Without a record around it, null looks like a row that is not decided.
        equal(Optional.empty(), read(Void.class, null));
        equal(Optional.empty(), read(Void.class, "null"));
    }

    private static Decide.Builder proposed(String result) {
        return Decide.newBuilder().setToken(1).setResult(result);
    }

    /**
     * Runs a decision and returns what the core gets, or throws what made it fail. The script does not check
     * that a decision with a fallback has rules, so this one has none.
     */
    private static <O> Decide decide(Class<O> output, DecisionHandler<Order, O> handler) throws Exception {
        var claim = Decision.builder("claim", Shipping.ORDERS, output).reads(VOTES).build();
        var app = Application.builder(ApplicationDefinition.of("nulls", claim));
        app.bind(claim).handle(handler);
        return run(app.build(), null);
    }

    /** What a decision reads from another one with this JSON as its result, or with none if it is null. */
    private static <O> Optional<O> read(Class<O> output, String result) throws Exception {
        var source = Decision.builder("source", Shipping.ORDERS, output).build();
        var claim = Decision.builder("claim", Shipping.ORDERS, Void.class).reads(source).build();
        var app = Application.builder(ApplicationDefinition.of("nulls", source, claim));
        app.bind(source).handle((_, _) -> {
            throw new AssertionError("the wrong handler ran");
        });
        var found = new Object() {
            Optional<O> value;
        };
        app.bind(claim).handle((ctx, order) -> {
            var lookup = ctx.read(source, order.id());
            found.value = lookup.toOptional();
            if (result != null) {
                // A result that is null exists, so this asks the core for nothing.
                equal(found.value, Optional.ofNullable(lookup.orElseWait()));
            }
            return Proposal.of(null);
        });
        run(app.build(), result);
        return found.value;
    }

    private static Decide run(Application app, String result) throws Exception {
        var script = new Script(result);
        try {
            new Session(app, script, script, () -> false).rethrowing().run();
        } catch (IllegalStateException failed) {
            throw failed.getCause() instanceof Exception cause ? cause : failed;
        }
        return script.decided;
    }

    /** Starts the decision once, answers its reads and keeps its proposal. Then the peer closes the connection. */
    private static final class Script implements Core, Transport {
        private final String result;
        private Decide decided;
        private boolean assigned;

        Script(String result) {
            this.result = result;
        }

        @Override
        public Output opened() {
            return IDLE;
        }

        @Override
        public Output step(Input input) {
            if (input.hasFrame()) {
                return Output.newBuilder()
                        .setRun(Run.newBuilder()
                                .setToken(1)
                                .setFn("claim")
                                .setArgs("{\"boxes\":3,\"id\":\"A\",\"zone\":\"West\"}"))
                        .build();
            }
            if (input.hasRead()) {
                equal("@source", input.getRead().getSource());
                var resume = Resume.newBuilder().setToken(1);
                if (result != null) {
                    resume.setValue(result);
                }
                return Output.newBuilder().setResume(resume).build();
            }
            if (input.hasAbort()) {
                return Output.newBuilder()
                        .setClosed(Closed.newBuilder().setCode(Closed.Code.CODE_CANCELLED))
                        .build();
            }
            equal(true, input.hasDecide());
            decided = input.getDecide();
            return IDLE;
        }

        @Override
        public void send(ByteString message) {}

        @Override
        public ByteString receive() {
            if (assigned) {
                return null;
            }
            assigned = true;
            return ByteString.copyFromUtf8("job");
        }

        @Override
        public void close() {}
    }
}
