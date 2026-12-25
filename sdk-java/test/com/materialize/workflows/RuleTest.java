package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.materialize.workflows.internal.NativeCore;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import mz_workflows_contracts.ApplicationOuterClass.Application;

/** What rules and their sources become on the wire. */
public final class RuleTest {
    public record Stock(String sku, @Live long units, @Live @WireName("unit_price") long unitPrice, long shelf) {}

    public record Wrong(String id, @Live String text) {}

    private static final View<Stock> STOCK = View.of("app.stock", Stock.class, "sku").readyWhen("app.loaded");
    private static final Pool UNITS = Pool.live("units", STOCK, "units");
    private static final Pool CREDIT = Pool.fixed("credit", 100);
    private static final Counter STRIKES = Counter.of("strikes");
    private static final Counter FAILURES = Counter.of("failures", Duration.ofSeconds(10));

    private static final Observable<String, Long> SEATS_LEFT =
            Observable.builder("seats_left", String.class, Long.class).ttl(Duration.ofSeconds(5)).build();

    private RuleTest() {}

    static void run() {
        pools();
        invalidPools();
        views();
        counters();
        amounts();
        conditions();
        changes();
        invalidRules();
        sources();
        policies();
        if (System.getProperty(NativeCore.LIBRARY) != null) {
            core();
        }
    }

    private static void pools() {
        pool("{'name':'credit','fixed':100}", CREDIT);
        pool("{'name':'units','live':{'view':'app.stock','field':'units'}}", UNITS);
        pool("{'name':'empty','fixed':0}", Pool.builder("empty").build());
        pool(
                "{'name':'tokens','fixed':9,'window_ms':60000}",
                Pool.builder("tokens").limit(9).window(Duration.ofMinutes(1)).build());
        pool("{'name':'slots','fixed':2,'reusable':true}", Pool.builder("slots").limit(2).reusable().build());
        pool(
                "{'name':'value','live':{'view':'app.stock','fixed':50,'price_field':'unit_price'},'reusable':true}",
                Pool.builder("value").over(STOCK).limit(50).price("unit_price").reusable().build());
        // Zero is a limit, and not an absent one.
        pool(
                "{'name':'value','live':{'view':'app.stock','fixed':0,'price_field':'unit_price'}}",
                Pool.builder("value").over(STOCK).price("unit_price").build());
        Pool sampled = Pool.sampled("seats", SEATS_LEFT);
        pool("{'name':'seats','sampled_by':'seats_left'}", sampled);

        equal(List.of(), CREDIT.dependencies());
        equal(List.of(STOCK), UNITS.dependencies());
        equal(List.of(SEATS_LEFT), sampled.dependencies());

        var builder = Pool.builder("p").limit(1);
        var before = builder.build();
        builder.over(STOCK).limit("units").build();
        pool("{'name':'p','fixed':1}", before);
        pool("{'name':'p','live':{'view':'app.stock','fixed':3}}", builder.limit(3).build());
    }

    private static void invalidPools() {
        var type = IllegalArgumentException.class;
        fails(type, "pool p: a limit or price field needs a view", () -> Pool.builder("p").limit("units").build());
        fails(type, "pool p: a limit or price field needs a view", () -> Pool.builder("p").price("units").build());
        fails(type, "a view is required", () -> Pool.live("p", null, "units"));
        fails(type, "an observable is required", () -> Pool.sampled("p", null));
        fails(type, "the limit must be from 0", () -> Pool.builder("p").limit(-1));
        fails(type, "the window must be whole milliseconds", () -> Pool.builder("p").window(Duration.ofNanos(1)));
        fails(type, "a name is not empty", () -> Pool.builder("a/b"));
    }

    private static void views() {
        var view = RuleCodec.view(STOCK);
        equal(List.of("unit_price", "units"), view.getLiveFieldsList());
        equal("app.loaded", view.getReadiness());
        equal("sku", view.getKeyColumn());

        var plain = RuleCodec.view(View.of("app.stock", Stock.class, "sku"));
        equal("", plain.getReadiness());
        equal(view.getRow(), plain.getRow());

        var type = IllegalArgumentException.class;
        fails(type, "view app.stock: mark shelf with @Live in Stock", () -> STOCK.live("a", "shelf"));
        fails(type, "mark unitPrice with @Live", () -> STOCK.live("a", "unitPrice"));
        fails(type, "a key must be nonempty", () -> STOCK.live("", "units"));
        fails(type, "use schema.relation", () -> STOCK.readyWhen("loaded"));
    }

    private static void counters() {
        json("{'name':'strikes'}", Export.json(RuleCodec.counter(STRIKES)));
        json("{'name':'failures','window_ms':10000}", Export.json(RuleCodec.counter(FAILURES)));
        fails(IllegalArgumentException.class, "counter c: the window", () -> Counter.of("c", Duration.ZERO));
        fails(IllegalArgumentException.class, "counter a:b: a name", () -> Counter.of("a:b"));
    }

    private static void amounts() {
        var amount = STOCK.live("a", "units").times(2).plus(CREDIT.used("b")).minus(CREDIT.left("b")).minus(7);
        rule(
                "{'take':{'pool':'credit','key':'k','units':{'constant':-7,'terms':["
                        + "{'times':2,'live':{'view':'app.stock','key':'a','field':'units'}},"
                        + "{'times':1,'used':{'name':'credit','key':'b'}},"
                        + "{'times':-1,'left':{'name':'credit','key':'b'}}]}}}",
                CREDIT.take("k", amount));

        equal(amount, STOCK.live("a", "units").times(2).plus(CREDIT.used("b")).minus(CREDIT.left("b")).plus(-7));
        equal(false, amount.equals(amount.plus(1)));
        fails(ArithmeticException.class, "overflow", () -> Amount.of(Long.MAX_VALUE).plus(1));
        fails(ArithmeticException.class, "overflow", () -> STOCK.live("a", "units").times(Long.MAX_VALUE).times(2));
    }

    private static void conditions() {
        var count = STRIKES.count("a");
        excess(-2, 1, count.atMost(2));
        excess(-1, 1, count.lessThan(2));
        excess(2, -1, count.atLeast(2));
        excess(3, -1, count.moreThan(2));
        equal(count.atMost(2), count.atMost(Amount.of(2)));
        equal(count.moreThan(2), Amount.of(2).lessThan(count));

        String amount = "'amount':{'constant':-2,'terms':[{'times':1,'count':{'name':'strikes','key':'a'}}]}";
        rule("{'check':{" + amount + ",'on_failure':'WAIT'}}", Rule.waitFor(count.atMost(2)));
        rule(
                "{'check':{" + amount + ",'on_failure':'REFUSE','otherwise':["
                        + "{'counter':'failures','key':'b','units':{'constant':1}},"
                        + "{'pool':'credit','key':'c','units':{'constant':5}}]}}",
                Rule.require(count.atMost(2)).otherwise(FAILURES.add("b")).otherwise(CREDIT.add("c", 5)));
    }

    /** The condition holds while the constant plus a multiple of the count is at most zero. */
    private static void excess(long constant, long times, Condition condition) {
        equal(constant, condition.excess().constant());
        equal(List.of(times), condition.excess().terms().stream().map(Amount.Term::times).toList());
    }

    private static void changes() {
        equal(new Rule.Take(CREDIT, "a", 3), CREDIT.take("a", 3));
        rule("{'take':{'pool':'credit','key':'a','units':{'constant':3}}}", CREDIT.take("a", 3));
        rule("{'take':{'pool':'credit','key':'a','units':{'constant':3},'estimate':true}}", CREDIT.estimate("a", 3));
        rule(
                "{'take':{'pool':'credit','key':'a','units':{'constant':3},'otherwise':["
                        + "{'counter':'strikes','key':'a','units':{'constant':1}}]}}",
                CREDIT.take("a", 3).otherwise(STRIKES.add("a")));
        rule("{'add':{'pool':'credit','key':'a','units':{'constant':4}}}", CREDIT.add("a", 4));
        rule("{'add':{'counter':'strikes','key':'a','units':{'constant':-1}}}", STRIKES.add("a", -1));
        rule(
                "{'add':{'counter':'failures','key':'a','units':{'constant':1},'when':'failed'}}",
                FAILURES.add("a").when("failed"));
    }

    private static void invalidRules() {
        var type = IllegalArgumentException.class;
        fails(type, "pool credit: the units must be from 0", () -> CREDIT.take("a", -1));
        fails(type, "pool credit: the units must be from 0", () -> CREDIT.add("a", -1));
        fails(type, "pool credit: a key must be nonempty", () -> CREDIT.take("", 1));
        fails(type, "pool credit: a key must be nonempty", () -> CREDIT.left(null));
        fails(type, "counter strikes: a key must be nonempty", () -> STRIKES.add(""));
        fails(type, "counter strikes: an outcome must be nonempty", () -> STRIKES.add("a").when(""));
        var check = Rule.require(STRIKES.count("a").atMost(1)).otherwise(STRIKES.add("a"));
        fails(UnsupportedOperationException.class, "", () -> check.otherwise().clear());
    }

    private static void sources() {
        var rules = List.of(
                CREDIT.take("a", STOCK.live("a", "units")).otherwise(FAILURES.add("a")),
                Rule.require(STRIKES.count("a").atMost(UNITS.left("a"))),
                CREDIT.add("b", 1));
        equal(List.of(CREDIT, STOCK, FAILURES, STRIKES, UNITS), List.copyOf(RuleCodec.sources(rules)));
        // A lookalike is another definition, and a canceled value still counts as read.
        var twin = Counter.of("strikes");
        var canceled = Rule.waitFor(STRIKES.count("a").minus(twin.count("a")).times(0).atMost(0));
        equal(Set.of(STRIKES, twin), RuleCodec.sources(List.of(canceled)));
        equal(Set.of(), RuleCodec.sources(List.of()));
    }

    /** A policy can return the rules of a stream, whose elements have one exact type. */
    private static void policies() {
        Policy<List<String>> each = keys -> keys.stream().map(key -> CREDIT.take(key, 1)).toList();
        equal(List.of(CREDIT.take("a", 1), CREDIT.take("b", 1)), each.rules(List.of("a", "b")));
        Policy<String> mixed = key -> List.of(CREDIT.take(key, 1), STRIKES.add(key));
        equal(2, mixed.rules("a").size());
    }

    /** The core accepts these declarations, and says what is wrong with others. */
    private static void core() {
        var priced = Pool.builder("value").over(STOCK).limit(50).price("unit_price").build();
        var artifact = parse(declare(UNITS, priced, CREDIT, STRIKES, FAILURES).buildArtifact());
        equal(3, artifact.getPoolsCount());
        equal(2, artifact.getCountersCount());
        equal(Optional.of(RuleCodec.view(STOCK)), artifact.getViewsList().stream().findFirst());

        refuses("reusable or has a window",
                Pool.builder("p").window(Duration.ofSeconds(1)).reusable().build());
        refuses("needs a limit or price field", Pool.builder("p").over(STOCK).limit(1).build());
        refuses("live fields", Pool.live("p", STOCK, "shelf"));
        refuses("both a pool and a counter", Pool.fixed("same", 1), Counter.of("same"));
        refuses("integer", View.of("app.wrong", Wrong.class, "id"));
    }

    private static ApplicationDefinition declare(Definition... parts) {
        var compute = Compute.builder("c", String.class, String.class).build();
        return ApplicationDefinition.of("b", Stream.concat(Stream.of(compute), Stream.of(parts)).toArray(Definition[]::new));
    }

    private static void refuses(String message, Definition... parts) {
        fails(IllegalArgumentException.class, message, () -> declare(parts).buildArtifact());
    }

    private static Application parse(byte[] artifact) {
        try {
            return Application.parseFrom(artifact);
        } catch (com.google.protobuf.InvalidProtocolBufferException broken) {
            throw new AssertionError(broken);
        }
    }

    private static void pool(String expected, Pool pool) {
        json(expected, Export.json(RuleCodec.pool(pool)));
    }

    private static void rule(String expected, Rule rule) {
        json("{'rules':[" + expected + "]}", Export.json(RuleCodec.rules(List.of(rule))));
    }

    private static void json(String expected, String actual) {
        equal(expected.replace('\'', '"'), actual);
    }
}
