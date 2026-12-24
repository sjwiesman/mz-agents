package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import shipping.Shipping;

/** What a definition rejects, and what an application exports. */
public final class DefinitionTest {
    public record Money(BigDecimal amount, String currency) {}

    public record Everything(
            String text, long whole, double number, boolean flag, Instant at, @WireName("unit_price") Money unitPrice) {}

    public record Tagged(List<String> tags) {}

    public record Loop(String id, Loop next) {}

    public record Generic<A>(String id) {}

    public record Clash(String a, @WireName("a") String b) {}

    public record Empty() {}

    record Hidden(String id) {}

    private DefinitionTest() {}

    static void register(Tests tests) {
        tests.test("the export has every declaration that the workflow reaches", DefinitionTest::export);
        tests.test("types map to their portable form and wire names", DefinitionTest::types);
        tests.test("types without a portable form are rejected with their path", DefinitionTest::invalidTypes);
        tests.test("names, keys and durations are checked", DefinitionTest::invalidOptions);
        tests.test("a caller lists the actions of what it calls", DefinitionTest::transitiveActions);
        tests.test("one name has one definition", DefinitionTest::conflicts);
        tests.test("a definition does not change with its builder", DefinitionTest::immutable);
        tests.test("names sort by code point", DefinitionTest::order);
        tests.test("a decision exports its reads, rules and pools", DefinitionTest::decision);
        tests.test("a decision and its review are checked", DefinitionTest::invalidDecisions);
    }

    public record Vote(String outcome) {}

    private static final View<Vote> VOTES = View.of("app.votes", Vote.class, "admission");

    private static void decision() {
        var claim = Decision.builder("claim", Shipping.ORDERS, String.class).reads(VOTES);
        String plain = ApplicationDefinition.of("b", claim.build()).toJson();
        String function = "{\"name\":\"claim\",\"decision\":{\"over\":\"app.orders\"%s},"
                + "\"result\":{\"root\":{\"text\":{}}},\"views\":[\"app.votes\"]}";
        contains(plain, function.formatted(""));

        String ruled = ApplicationDefinition.of("b", claim.limitedBy(Shipping.TRUCKS).build()).toJson();
        contains(ruled, function.formatted(",\"rules\":{\"reserve_after_ms\":0}"));
        contains(ruled, "\"pools\":[{\"name\":\"trucks\",\"fixed\":5}]");
        contains(ruled, "{\"name\":\"app.orders\"");

        String waiting = ApplicationDefinition.of("b", claim.waitForRoom().build()).toJson();
        contains(waiting, function.formatted(",\"rules\":{\"wait\":true,\"reserve_after_ms\":0}"));
    }

    private static void contains(String json, String part) {
        if (!json.contains(part)) {
            throw new AssertionError(part + " is not in " + json);
        }
    }

    private static void invalidDecisions() {
        var type = IllegalArgumentException.class;
        var claim = Decision.builder("claim", Shipping.ORDERS, String.class);
        fails(type, "declare limitedBy to wait", () -> claim.waitForRoom().build());
        fails(type, "a view is required", () -> Decision.builder("d", null, String.class).build());

        fails(type, "needs a text field outcome", () -> Review.of(Shipping.RATES, "yes", Map.of("no", "no")));
        fails(type, "cannot both accept and release", () -> Review.of(VOTES, "yes", Map.of("yes", "no")));
        var review = Review.of(VOTES, "yes", Map.of("no", "no"));
        fails(type, "a timeout needs a result for expired", () -> review.timeout(Duration.ofHours(1)));
        fails(type, "must be whole milliseconds", () -> review.timeout(Duration.ZERO));
    }

    private static void export() {
        String order = """
                {"root": {"record": {"fields": [
                    {"name": "boxes", "type": {"integer": {}}},
                    {"name": "id", "type": {"text": {}}},
                    {"name": "zone", "type": {"text": {}}}
                ]}}}""";
        String expected = """
                {
                  "version": 1,
                  "build": "shipping-1",
                  "views": [
                    {"name": "app.orders", "key_column": "id", "row": ORDER},
                    {"name": "app.rates", "key_column": "zone", "row": {"root": {"record": {"fields": [
                        {"name": "price", "type": {"integer": {}}}
                    ]}}}}
                  ],
                  "functions": [
                    {"name": "quote", "compute": {"args": {"root": {"tuple": {"items": [ORDER_TYPE]}}}},
                     "result": {"root": {"integer": {}}},
                     "views": ["app.rates"]},
                    {"name": "ship", "workflow": {"over": "app.orders"},
                     "result": {"root": {"text": {}}},
                     "calls": ["quote"], "commit": ["book"]}
                  ],
                  "actions": [
                    {"name": "book", "target": ORDER, "identity": {"fields": ["id"]},
                     "provider": {"receipt": {"root": {"text": {}}}, "timeout_ms": 5000, "lookup_ms": 30000,
                                  "rules": {"reserve_after_ms": 0}}}
                  ],
                  "pools": [{"name": "trucks", "fixed": 5}]
                }"""
                .replace("ORDER_TYPE", order.substring("{\"root\": ".length(), order.length() - 1))
                .replace("ORDER", order);
        equal(expected.replaceAll("\\s", ""), Shipping.DEFINITION.toJson());
    }

    private static void types() {
        var money = "{\"record\":{\"fields\":[{\"name\":\"amount\",\"type\":{\"scalar\":\"DECIMAL\"}},"
                + "{\"name\":\"currency\",\"type\":{\"text\":{}}}]}}";
        var compute = Compute.builder("all", Everything.class, double.class).build();
        String json = ApplicationDefinition.of("types", compute).toJson();
        for (String part : List.of(
                "{\"name\":\"at\",\"type\":{\"scalar\":\"TIMESTAMP\"}},{\"name\":\"flag\",\"type\":{\"scalar\":\"BOOLEAN\"}}",
                "{\"name\":\"number\",\"type\":{\"scalar\":\"NUMBER\"}},{\"name\":\"text\",\"type\":{\"text\":{}}}",
                "{\"name\":\"unit_price\",\"type\":" + money + "},{\"name\":\"whole\",\"type\":{\"integer\":{}}}",
                "\"result\":{\"root\":{\"scalar\":\"NUMBER\"}}")) {
            if (!json.contains(part)) {
                throw new AssertionError(part + " is not in " + json);
            }
        }
    }

    private static void invalidTypes() {
        var type = IllegalArgumentException.class;
        fails(type, "view a.b.tags: java.util.List has no portable form", () -> View.of("a.b", Tagged.class, "id"));
        fails(type, "Loop contains itself", () -> View.of("a.b", Loop.class, "id"));
        fails(type, "cannot have type parameters", () -> View.of("a.b", Generic.class, "id"));
        fails(type, "two components have the wire name a", () -> View.of("a.b", Clash.class, "a"));
        fails(type, "at least one component", () -> View.of("a.b", Empty.class, "id"));
        fails(type, "a row is a record", () -> View.of("a.b", String.class, "id"));
        fails(type, "must be public", () -> View.of("a.b", Hidden.class, "id"));
        fails(type, "action x: receipt: int has no portable form",
                () -> Action.builder("x", String.class, int.class).key(Key.self()).build());
    }

    private static void invalidOptions() {
        var type = IllegalArgumentException.class;
        fails(type, "use schema.relation", () -> View.of("orders", Money.class, "id"));
        fails(type, "a name is not empty", () -> Pool.fixed("a/b", 1));
        fails(type, "a name is not empty", () -> Compute.builder("\ud800", String.class, String.class));
        fails(type, "the limit must be from 0", () -> Pool.fixed("p", -1));
        fails(type, "the units must be from 0", () -> Shipping.TRUCKS.take("all", -1));
        fails(type, "a key must be nonempty", () -> Shipping.TRUCKS.take("", 1));

        var action = Action.builder("pay", Money.class, String.class);
        fails(type, "a key is required", action::build);
        fails(type, "the target has no field total", () -> action.key(Key.field("total")).build());
        fails(type, "amount must be text or an integer", () -> action.key(Key.field("amount")).build());
        fails(type, "the target must be text or an integer", () -> action.key(Key.self()).build());
        fails(type, "each only once", () -> Key.fields("a", "a"));
        for (Duration wrong : List.of(Duration.ZERO, Duration.ofNanos(1_500_000), Duration.ofSeconds(Long.MAX_VALUE))) {
            fails(type, "action pay: the timeout must be whole milliseconds", () -> action.timeout(wrong));
        }
        action.key(Key.field("currency")).build();
    }

    private static void transitiveActions() {
        var inner = Compute.builder("inner", Shipping.Order.class, String.class).commits(Shipping.BOOK).build();
        var outer = Workflow.builder("outer", Shipping.ORDERS, String.class).calls(inner);
        fails(IllegalArgumentException.class, "calls compute inner, so it must list action book", outer::build);
        outer.commits(Shipping.BOOK).build();
    }

    private static void conflicts() {
        var type = IllegalArgumentException.class;
        var rival = View.of("app.rates", Shipping.Rate.class, "zone");
        var reader = Workflow.builder("reader", Shipping.ORDERS, String.class);
        fails(type, "different definitions with one name", () -> reader.reads(Shipping.RATES, rival));

        var other = Workflow.builder("other", rival, String.class).build();
        fails(type, "different definitions with one name", () -> ApplicationDefinition.of("b", Shipping.SHIP, other));
        // Computes and workflows share their names on the wire.
        var quote = Workflow.builder("quote", Shipping.ORDERS, String.class).build();
        fails(type, "different definitions with one name", () -> ApplicationDefinition.of("b", Shipping.SHIP, quote));
        fails(type, "at least one workflow", () -> ApplicationDefinition.of("b"));
        equal(
                Shipping.DEFINITION.toJson(),
                ApplicationDefinition.of("shipping-1", Shipping.BOOK, Shipping.SHIP, Shipping.SHIP).toJson());
    }

    private static void immutable() {
        var builder = Action.builder("pay", String.class, String.class).key(Key.self());
        var first = builder.build();
        var second = builder.timeout(Duration.ofSeconds(1)).limitedBy(Shipping.TRUCKS).build();
        equal(10_000L, first.timeoutMillis());
        equal(List.of(), first.pools());
        equal(1_000L, second.timeoutMillis());

        var grants = Compute.builder("c", String.class, String.class);
        var before = grants.build();
        grants.reads(Shipping.RATES).build();
        equal(List.of(), before.grants().views());
    }

    private static void order() {
        // As UTF-16 the surrogates of the second name would sort first.
        var definition = ApplicationDefinition.of(
                "b",
                Compute.builder("\ud83d\ude9a", String.class, String.class).build(),
                Compute.builder("\uff5e", String.class, String.class).build());
        equal(
                List.of("\uff5e", "\ud83d\ude9a"),
                definition.functions().stream().map(Definition::name).toList());
    }
}
