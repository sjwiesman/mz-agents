package com.materialize.workflows;

import com.sun.source.util.JavacTask;
import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Locale;
import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.ToolProvider;

/**
 * Compiles small consumers from outside the package of the SDK. Each mistake must be the only error, with
 * the expected code of the compiler, on the marked line.
 */
final class CompileTest {
    private static final String MISMATCH = "compiler.err.cant.apply.symbol";
    private static final String UNCAUGHT = "compiler.err.unreported.exception.need.to.catch.or.throw";
    private static final String INCOMPATIBLE = "compiler.err.prob.found.req";
    private static final String ABSENT = "compiler.err.cant.resolve.location.args";

    private static final String SEALED = "compiler.err.cant.inherit.from.sealed";

    private static final String CONSUMER = """
            package consumer;

            import static shipping.Shipping.*;

            import com.materialize.workflows.*;
            import java.io.IOException;
            import java.nio.file.*;
            import java.time.Duration;
            import java.util.List;

            class Consumer {
                public record Payment(String invoiceId, long cents) {}

                public record PaymentReceipt(String chargeId) {}

                public static final Action<Payment, PaymentReceipt> CHARGE =
                        Action.builder("charge", Payment.class, PaymentReceipt.class)
                                .key(Key.field("invoiceId"))
                                .timeout(Duration.ofSeconds(10))
                                .build();

                static final Observable<String, Long> EXCHANGE_RATE =
                        Observable.builder("exchange_rate", String.class, Long.class).build();

                /* member */

                interface Payments {
                    PaymentReceipt charge(ActionContext request, Payment payment) throws IOException, EffectRefusedException;

                    PaymentReceipt mistaken(ActionContext request, String payment);
                }

                static void declare(FunctionBuilder<Workflow<Order, String>> workflow) {
                    /* declare */
                }

                static void bind(Application.Builder app, Payments payments) {
                    /* bind */
                }

                static String run(WorkflowContext ctx, Order order, Payment payment) throws EffectUnknownException {
                    try {
                        /* run */
                        return ctx.commit(CHARGE, payment).await().chargeId();
                    } catch (EffectRefusedException refused) {
                        return "declined";
                    }
                }

                static String careless(WorkflowContext ctx, Payment payment) throws EffectUnknownException {
                    /* careless */
                    return "";
                }

                public record Advice(String text) {}

                static final Agent<Order, Advice> ADVISOR = Agent.builder("advisor", Order.class, Advice.class)
                        .model(Model.of("desk", "v1"))
                        .instructions("Advise.")
                        .build();

                public record Vote(String outcome) {}

                static final View<Vote> VOTES = View.of("app.votes", Vote.class, "id");

                static final Decision<Order, String> CLAIM =
                        Decision.builder("claim", ORDERS, String.class).reads(VOTES).limitedBy(TRUCKS).build();

                static Proposal<String> decide(ReadContext ctx, Order order) {
                    /* decide */
                    return Proposal.of("won").otherwise("lost");
                }

                static void provide(ActionContext request, Order order) {
                    /* provide */
                }
            }
            """;

    private CompileTest() {}

    static void register(Tests tests) {
        accepts(tests, "nothing added", "run", "");
        accepts(tests, "a charge bound to a service", "bind", "app.bind(CHARGE).apply(payments::charge);");
        accepts(tests, "typed results", "run",
                "long price = ctx.call(QUOTE, order); long rate = ctx.read(RATES, order.zone()).toOptional().orElseThrow().price();");
        accepts(tests, "a row that has to exist and one that need not", "run",
                "long rate = ctx.read(RATES, order.zone()).orElseWait().price(); "
                        + "java.util.Optional<Rate> other = ctx.read(RATES, \"east\").toOptional();");
        accepts(tests, "time, a frozen answer and a grouped wait", "run",
                "ctx.sleepUntil(ctx.readAt().plusSeconds(60)); long agreed = ctx.freeze(QUOTE, order); "
                        + "List<String> trucks = ctx.awaitAll(List.of(ctx.commit(BOOK, order), ctx.commit(BOOK, order)));");
        accepts(tests, "a wait for different receipts", "run",
                "var truck = ctx.commit(BOOK, order); var paid = ctx.commit(CHARGE, payment); "
                        + "ctx.awaitAll(List.of(truck, paid)); String number = truck.await();");
        accepts(tests, "an observation", "run", "long cents = ctx.observe(EXCHANGE_RATE, \"EUR\").await();");
        accepts(tests, "a switch over an outcome", "run",
                "String how = switch (ctx.commit(BOOK, order).outcome().orElseThrow()) { "
                        + "case Effect.Returned<String>(var truck) -> truck; "
                        + "case Effect.Refused<String>(var reason) -> reason; "
                        + "case Effect.Unknown<String>(var reason) -> reason; };");
        accepts(tests, "a switch over the run of an agent", "run",
                "String how = switch (ctx.run(ADVISOR, order, \"Go?\")) { "
                        + "case AgentRun.Answered<Advice> answered -> { "
                        + "List<Order> wanted = answered.proposed(BOOK); yield answered.output().text() + wanted; } "
                        + "case AgentRun.Stopped<Advice>(StopReason reason, String detail) -> reason + detail; };");
        accepts(tests, "a decision bound with its rules", "bind",
                "app.bind(CLAIM).rules(order -> List.of(TRUCKS.take(\"all\", order.boxes()))).handle(Consumer::decide);");
        accepts(tests, "a proposal with a review", "decide",
                "Proposal<String> reviewed = Proposal.of(\"won\").otherwise(\"lost\").deadline(java.time.Instant.EPOCH)"
                        + ".review(Review.of(VOTES, \"approved\", java.util.Map.of(\"expired\", \"late\"))"
                        + ".timeout(Duration.ofHours(1)));");

        accepts(tests, "reads of several kinds in one list", "declare",
                "Workflow<Order, String> next = workflow.reads(RATES, SHIP, CLAIM).calls(QUOTE).build();");

        rejects(tests, "a commit in a decision", "decide", "ctx.commit(BOOK, order);", ABSENT);
        rejects(tests, "a call in a decision", "decide", "ctx.call(QUOTE, order);", ABSENT);
        rejects(tests, "an observation in a decision", "decide", "ctx.observe(EXCHANGE_RATE, \"EUR\");", ABSENT);
        rejects(tests, "the clock in a decision", "decide", "ctx.readAt();", ABSENT);
        rejects(tests, "a sleep in a decision", "decide", "ctx.sleepUntil(java.time.Instant.EPOCH);", ABSENT);
        rejects(tests, "another result of the wrong type", "decide", "Proposal.of(\"won\").otherwise(1L);", INCOMPATIBLE);
        rejects(tests, "a decision with the wrong result", "bind",
                "app.bind(CLAIM).handle((ctx, order) -> Proposal.of(1L));", INCOMPATIBLE);
        rejects(tests, "a decision listed as a compute", "declare", "workflow.calls(CLAIM);", MISMATCH);
        rejects(tests, "a decision that commits", "declare",
                "Decision.builder(\"d\", ORDERS, String.class).commits(BOOK);", ABSENT);
        rejects(tests, "grouped receipts used as another type", "run",
                "List<String> ids = ctx.awaitAll(List.of(ctx.commit(CHARGE, payment)));", INCOMPATIBLE);

        rejects(tests, "a commit with the wrong target", "run", "ctx.commit(CHARGE, order);", MISMATCH);
        rejects(tests, "a receipt used as another type", "run",
                "String id = ctx.commit(CHARGE, payment).await();", INCOMPATIBLE);
        rejects(tests, "a call with the wrong input", "run", "ctx.call(QUOTE, payment);", MISMATCH);
        rejects(tests, "a call of an observable", "run", "ctx.call(EXCHANGE_RATE, \"EUR\");", MISMATCH);
        rejects(tests, "an observation of a compute", "run", "ctx.observe(QUOTE, order);", MISMATCH);
        rejects(tests, "an observation with the wrong question", "run",
                "ctx.observe(EXCHANGE_RATE, order);", MISMATCH);
        rejects(tests, "an outcome asked of the context", "run", "ctx.outcome(ctx.commit(BOOK, order));", ABSENT);
        rejects(tests, "an outcome used as another type", "run",
                "java.util.Optional<Effect.Outcome<String>> how = ctx.commit(CHARGE, payment).outcome();",
                INCOMPATIBLE);
        rejects(tests, "a lambda as an effect", "run", "Effect<String> fake = () -> \"invented\";", INCOMPATIBLE);
        rejects(tests, "a class as an effect", "member",
                "static final class Fake implements Effect<String> { public String await() { return \"\"; } "
                        + "public java.util.Optional<Outcome<String>> outcome() { return java.util.Optional.empty(); } }",
                SEALED);
        rejects(tests, "a switch that forgets a stopped run", "run",
                "String how = switch (ctx.run(ADVISOR, order, \"Go?\")) { "
                        + "case AgentRun.Answered<Advice> answered -> answered.output().text(); };",
                "compiler.err.not.exhaustive");
        rejects(tests, "an answer without a look at how the run ended", "run",
                "ctx.run(ADVISOR, order, \"Go?\").output();", ABSENT);
        rejects(tests, "the answer of a stopped run", "run",
                "if (ctx.run(ADVISOR, order, \"Go?\") instanceof AgentRun.Stopped<Advice> stopped) { "
                        + "stopped.output(); }",
                ABSENT);
        rejects(tests, "the proposals of a stopped run", "run",
                "if (ctx.run(ADVISOR, order, \"Go?\") instanceof AgentRun.Stopped<Advice> stopped) { "
                        + "stopped.proposed(BOOK); }",
                ABSENT);
        rejects(tests, "a row used as another type", "run",
                "Order row = ctx.read(RATES, order.zone()).toOptional().orElseThrow();", INCOMPATIBLE);
        rejects(tests, "a read of an action", "run", "ctx.read(CHARGE, \"A\");", MISMATCH);

        rejects(tests, "a refusal without a fallback", "bind",
                "app.bind(SHIP).handle((ctx, order) -> ctx.commit(BOOK, order).await());", UNCAUGHT);
        rejects(tests, "an unknown outcome taken for a refusal", "provide",
                "Effect<String> effect = null; try { effect.await(); } catch (EffectRefusedException refused) {}",
                UNCAUGHT);
        rejects(tests, "file access in a workflow", "careless", "Files.readString(Path.of(\"rates\"));", UNCAUGHT);
        rejects(tests, "a commit in the handler of an action", "provide", "request.commit(BOOK, order);", ABSENT);

        rejects(tests, "a service method with the wrong target", "bind",
                "app.bind(CHARGE).apply(payments::mistaken);", "compiler.err.prob.found.req");
        rejects(tests, "a handler with the wrong receipt", "bind",
                "app.bind(CHARGE).apply((request, payment) -> \"receipt\");", INCOMPATIBLE);
        rejects(tests, "a policy that returns no rules", "bind",
                "app.bind(BOOK).rules(order -> List.of(order.boxes()));", INCOMPATIBLE);
        rejects(tests, "code on a definition", "bind", "CHARGE.apply(payments::charge);", ABSENT);

        rejects(tests, "an action listed in reads", "declare", "workflow.reads(BOOK);", MISMATCH);
        rejects(tests, "a pool listed in reads", "declare", "workflow.reads(RATES, TRUCKS);", MISMATCH);
        rejects(tests, "a decision that reads a workflow", "declare",
                "Decision.builder(\"d\", ORDERS, String.class).reads(SHIP);", MISMATCH);
        rejects(tests, "an action listed as a compute", "declare", "workflow.calls(BOOK);", MISMATCH);
        rejects(tests, "a view listed as an action", "declare", "workflow.commits(RATES);", MISMATCH);
        rejects(tests, "an action limited by an action", "declare",
                "Action.builder(\"a\", String.class, String.class).limitedBy(BOOK);", MISMATCH);
        rejects(tests, "a decision limited by a compute", "declare",
                "Decision.builder(\"d\", ORDERS, String.class).limitedBy(TRUCKS, QUOTE);", MISMATCH);
    }

    private static void accepts(Tests tests, String name, String place, String code) {
        tests.test("compiles: " + name, () -> {
            var errors = compile(place, code);
            if (!errors.isEmpty()) {
                throw new AssertionError(errors);
            }
        });
    }

    private static void rejects(Tests tests, String name, String place, String code, String expected) {
        tests.test("rejects: " + name, () -> {
            var errors = compile(place, code);
            long line = CONSUMER.substring(0, CONSUMER.indexOf(marker(place))).lines().count();
            if (errors.size() != 1
                    || !errors.getFirst().getCode().startsWith(expected)
                    || errors.getFirst().getLineNumber() != line) {
                throw new AssertionError("expected only " + expected + " on line " + line + ", but got " + errors.stream()
                        .map(error -> error.getCode() + " " + error)
                        .toList());
            }
        });
    }

    private static String marker(String place) {
        return "/* " + place + " */";
    }

    private static List<Diagnostic<? extends JavaFileObject>> compile(String place, String code) throws IOException {
        if (!CONSUMER.contains(marker(place))) {
            throw new AssertionError("no place for " + place);
        }
        String text = CONSUMER.replace(marker(place), code);
        var source = new SimpleJavaFileObject(URI.create("string:///consumer/Consumer.java"), JavaFileObject.Kind.SOURCE) {
            @Override
            public CharSequence getCharContent(boolean ignoreEncodingErrors) {
                return text;
            }
        };
        var found = new DiagnosticCollector<JavaFileObject>();
        var options = List.of("-proc:none", "-classpath", System.getProperty("java.class.path"));
        var compiler = ToolProvider.getSystemJavaCompiler();
        try (var files = compiler.getStandardFileManager(found, Locale.ROOT, null)) {
            // Checks the types and the exceptions, and writes no class files.
            ((JavacTask) compiler.getTask(null, files, found, options, null, List.of(source))).analyze();
        }
        return found.getDiagnostics().stream()
                .filter(each -> each.getKind() == Diagnostic.Kind.ERROR)
                .toList();
    }
}
