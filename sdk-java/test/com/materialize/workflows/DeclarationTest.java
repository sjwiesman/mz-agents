package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.google.protobuf.InvalidProtocolBufferException;
import com.materialize.workflows.internal.NativeCore;
import java.time.Duration;
import java.util.List;
import mz_workflows_contracts.ApplicationOuterClass;

/** Observables, model rules, updates, allocations and pages, from the builder to the artifact. */
public final class DeclarationTest {
    public record Cart(String id, String sku, long units) {}

    public record CartPage(String page, List<Cart> carts, long size) {}

    private static final View<Cart> CARTS = View.of("app.carts", Cart.class, "id");
    private static final View<CartPage> PAGES = View.of("app.pages", CartPage.class, "page");
    private static final Counter CALLS = Counter.of("calls", Duration.ofMinutes(1));
    private static final Observable<String, Long> ON_HAND = Observable.builder("on_hand", String.class, Long.class)
            .ttl(Duration.ofSeconds(5))
            .build();
    private static final Pool STOCK = Pool.sampled("stock", ON_HAND);
    private static final Action<Cart, String> SHIP =
            Action.builder("ship", Cart.class, String.class).key(Key.field("id")).build();
    private static final Action<Cart, Cart> RESERVE = Action.allocation("reserve", Cart.class)
            .appliedBy(SHIP)
            .limitedBy(STOCK)
            .build();

    private DeclarationTest() {}

    static void register(Tests tests) {
        tests.test("an observable exports its options and brings in its rules", DeclarationTest::observables);
        tests.test("the options of an observable are checked", DeclarationTest::invalidObservables);
        tests.test("a model exports its rules", DeclarationTest::models);
        tests.test("an action exports that it is updatable", DeclarationTest::updates);
        tests.test("an allocation exports its rules and no provider", DeclarationTest::allocations);
        tests.test("an allocation brings in the action that applies it", DeclarationTest::applied);
        tests.test("the options of an allocation are checked", DeclarationTest::invalidAllocations);
        tests.test("a decision exports its page", DeclarationTest::pages);
        if (System.getProperty(NativeCore.LIBRARY) != null) {
            tests.test("the core accepts these declarations in the artifact", DeclarationTest::artifact);
            tests.test("the core refuses declarations that do not fit together", DeclarationTest::refused);
        }
    }

    private static void observables() {
        var plain = Observable.builder("rate", String.class, Long.class).build();
        var exported = Export.application(declare(plain)).getObservables(0);
        equal("rate", exported.getName());
        equal("1", exported.getVersion());
        equal(10_000L, exported.getTimeoutMs());
        equal(0L, exported.getTtlMs());
        equal(false, exported.hasRules());
        equal(1, exported.getArgs().getRoot().getTuple().getItemsCount());
        equal(true, exported.getArgs().getRoot().getTuple().getItems(0).hasText());
        equal(true, exported.getResult().getRoot().hasInteger());

        var ruled = Observable.builder("rate", String.class, Long.class)
                .version("2")
                .ttl(Duration.ofMinutes(1))
                .timeout(Duration.ofSeconds(3))
                .limitedBy(CALLS)
                .place(Place.onArrival().defer(Duration.ofMillis(7)))
                .build();
        var quote = Compute.builder("quote", String.class, Long.class).observes(ruled).build();
        var definition = ApplicationDefinition.of("b", quote);
        equal(true, definition.contains(ruled));
        equal(false, definition.contains(plain));
        equal(true, definition.contains(CALLS));
        equal(List.of(ruled), List.copyOf(definition.observables()));

        var application = Export.application(definition);
        equal(List.of("rate"), application.getFunctions(0).getObservesList());
        exported = application.getObservables(0);
        equal("2", exported.getVersion());
        equal(3_000L, exported.getTimeoutMs());
        equal(60_000L, exported.getTtlMs());
        equal(7L, exported.getRules().getDeferMs());
        equal(false, exported.getRules().getWait());
    }

    private static void invalidObservables() {
        var type = IllegalArgumentException.class;
        var rate = Observable.builder("rate", String.class, Long.class);
        fails(type, "observable a/b: a name", () -> Observable.builder("a/b", String.class, Long.class));
        fails(type, "observable rate: the version must be nonempty", () -> rate.version(""));
        fails(type, "observable rate: the time to live must be whole", () -> rate.ttl(Duration.ZERO));
        fails(type, "observable rate: the timeout must be whole", () -> rate.timeout(Duration.ofNanos(1)));
        fails(type, "observable rate: a place is required", () -> rate.place(null));
        fails(type, "observable rate: declare limitedBy to set a place", () -> rate.place(Place.onArrival()).build());
        fails(type, "observable rate: a definition is null", () -> rate.limitedBy((RuleSource) null));
        fails(type, "observable rate: input: java.lang.Thread has no portable form",
                () -> Observable.builder("rate", Thread.class, Long.class).build());

        var one = Observable.builder("rate", String.class, Long.class).build();
        var other = Observable.builder("rate", String.class, Long.class).build();
        fails(type, "different definitions with one name", () -> declare(one, other));
    }

    private static void models() {
        var model = Model.builder("desk", "v1")
                .timeout(Duration.ofSeconds(30))
                .maxTokens(4_096)
                .limitedBy(CALLS)
                .place(Place.onArrival().neverReserve())
                .build();
        equal(4_096L, model.maxTokens());
        var definition = declare(model);
        equal(true, definition.contains(CALLS));
        var exported = Export.expansion(definition).getModels(0);
        equal(30_000L, exported.getTimeoutMs());
        equal(true, exported.hasRules());
        equal(false, exported.getRules().hasReserveAfterMs());

        var plain = Model.of("desk", "v1");
        equal(120_000L, plain.timeoutMillis());
        equal(0L, plain.maxTokens());
        equal(false, Export.expansion(declare(plain)).getModels(0).hasRules());

        var type = IllegalArgumentException.class;
        fails(type, "model desk: the token limit must be from 0", () -> Model.builder("desk", "v1").maxTokens(-1));
        fails(type, "model desk: the version must be nonempty", () -> Model.builder("desk", ""));
        fails(type, "model desk: declare limitedBy to set a place",
                () -> Model.builder("desk", "v1").place(Place.onArrival()).build());
    }

    private static void updates() {
        var hold = Action.builder("hold", Cart.class, String.class).key(Key.field("id")).undoable();
        var fixed = hold.build();
        var updatable = hold.updatable().build();
        equal(false, fixed.isUpdatable());
        equal(true, updatable.isUpdatable());
        equal(false, exported(fixed).getProvider().getUpdate());
        equal(true, exported(updatable).getProvider().getUpdate());
    }

    private static void allocations() {
        var credit = Pool.fixed("credit", 100);
        var builder = Action.allocation("reserve", Cart.class).key(Key.field("id")).limitedBy(credit);
        var reserve = builder.build();
        equal(true, reserve.isAllocation());
        equal(true, reserve.isUndoable());
        equal(false, reserve.isUpdatable());
        equal(Cart.class, reserve.receipt());
        equal(true, declare(reserve).contains(credit));

        var exported = exported(reserve);
        equal(true, exported.hasAllocation());
        equal(false, exported.hasProvider());
        equal(List.of("id"), exported.getIdentity().getFieldsList());
        equal("", exported.getAllocation().getAppliedBy());
        equal(false, exported.getAllocation().getRules().getWait());
        equal(true, exported.getAllocation().getRules().hasReserveAfterMs());

        var late = Place.onArrival().defer(Duration.ofMillis(7));
        var waiting = exported(builder.waitForRoom().place(late).build()).getAllocation().getRules();
        equal(true, waiting.getWait());
        equal(7L, waiting.getDeferMs());
        equal(false, reserve.rules().waits());

        // The policy can test constants alone, so an allocation without a source still has rules.
        equal(true, Action.allocation("a", String.class).key(Key.self()).build().rules().declared());
    }

    private static void applied() {
        equal(SHIP.key(), RESERVE.key());
        var definition = ApplicationDefinition.of(
                "b", Workflow.builder("fulfill", CARTS, String.class).maintains(RESERVE).build());
        // Each step of the way is reached from the one before: allocation, pool, observable.
        for (Definition reached : List.of(RESERVE, SHIP, STOCK, ON_HAND)) {
            equal(true, definition.contains(reached));
        }
        var actions = Export.application(definition).getActionsList();
        equal(List.of("reserve", "ship"), actions.stream().map(ApplicationOuterClass.Action::getName).toList());
        equal("ship", actions.getFirst().getAllocation().getAppliedBy());
        equal(actions.getLast().getTarget(), actions.getFirst().getTarget());
        equal(actions.getLast().getIdentity(), actions.getFirst().getIdentity());
    }

    private static void invalidAllocations() {
        var type = IllegalArgumentException.class;
        fails(type, "action a: a key is required", () -> Action.allocation("a", Cart.class).build());
        fails(type, "the target has no field total",
                () -> Action.allocation("a", Cart.class).key(Key.field("total")).build());
        fails(type, "action a: it has the key of action ship",
                () -> Action.allocation("a", Cart.class).key(Key.field("id")).appliedBy(SHIP).build());
        fails(type, "action a: an action is required", () -> Action.allocation("a", Cart.class).appliedBy(null));
        fails(type, "action a: a definition is null",
                () -> Action.allocation("a", Cart.class).limitedBy((RuleSource) null));
    }

    private static void pages() {
        var screen = screen(new Page("carts", "id", 32));
        var exported = Export.application(ApplicationDefinition.of("b", screen)).getFunctions(0);
        equal("carts", exported.getDecision().getPage().getItems());
        equal("id", exported.getDecision().getPage().getKey());
        equal(32, exported.getDecision().getPage().getLimit());
        equal(true, exported.getResult().getRoot().getList().hasItem());

        var plain = Decision.builder("screen", PAGES, Boolean[].class);
        equal(false, Export.application(ApplicationDefinition.of("b", plain.build()))
                .getFunctions(0)
                .getDecision()
                .hasPage());

        var type = IllegalArgumentException.class;
        fails(type, "page: the limit is at least 1", () -> new Page("carts", "id", 0));
        fails(type, "page: the items field must be nonempty", () -> new Page("", "id", 1));
        fails(type, "page: the key field must be nonempty", () -> new Page("carts", null, 1));
        fails(type, "decision screen: a page is required", () -> plain.page(null));
    }

    private static void artifact() throws InvalidProtocolBufferException {
        var rate = Observable.builder("rate", String.class, Long.class).limitedBy(CALLS).build();
        var hold = Action.builder("hold", Cart.class, String.class)
                .key(Key.field("id"))
                .undoable()
                .updatable()
                .build();
        var fulfill = Workflow.builder("fulfill", CARTS, String.class)
                .observes(rate)
                .maintains(hold)
                .commits(RESERVE, SHIP)
                .build();
        var model = Model.builder("desk", "v1").limitedBy(CALLS).build();
        var definition = ApplicationDefinition.of("b", fulfill, screen(new Page("carts", "id", 32)), model);

        var artifact = ApplicationOuterClass.Application.parseFrom(definition.buildArtifact());
        equal(
                List.of("hold", "reserve", "ship"),
                artifact.getActionsList().stream().map(ApplicationOuterClass.Action::getName).toList());
        // The core writes the observable of the model.
        equal(
                List.of("desk", "on_hand", "rate"),
                artifact.getObservablesList().stream()
                        .map(ApplicationOuterClass.Observable::getName)
                        .toList());
        equal(true, artifact.getObservables(0).hasRules());
        equal("on_hand", artifact.getPools(0).getSampledBy());
        equal(64, definition.fingerprint().length());
    }

    private static void refused() {
        var kept = Observable.builder("kept", String.class, Long.class).build();
        refuses("needs an observable with a TTL and no rules", Pool.sampled("p", kept));
        var ruled = Observable.builder("ruled", String.class, Long.class)
                .ttl(Duration.ofSeconds(1))
                .limitedBy(CALLS)
                .build();
        refuses("needs an observable with a TTL and no rules", Pool.sampled("p", ruled));

        var hold = Action.builder("hold", Cart.class, String.class).key(Key.field("id")).undoable().build();
        refuses("applied_by needs a commit-only provider",
                Action.allocation("a", Cart.class).appliedBy(hold).build());
        var local = Action.allocation("local", Cart.class).key(Key.field("id")).build();
        refuses("applied_by needs a provider", Action.allocation("a", Cart.class).appliedBy(local).build());
        refuses("a provider can apply only one allocation",
                RESERVE, Action.allocation("again", Cart.class).appliedBy(SHIP).build());

        refuses("expected type list", screen(new Page("size", "id", 1)));
        refuses("expected type text", screen(new Page("carts", "units", 1)));
        refuses("expected type list", Decision.builder("screen", PAGES, String.class)
                .page(new Page("carts", "id", 1))
                .build());
        refuses("a decision with a page has no rules", Decision.builder("screen", PAGES, Boolean[].class)
                .page(new Page("carts", "id", 1))
                .limitedBy()
                .build());

        refuses("cannot depend on expiring observations", Workflow.builder("fulfill", CARTS, String.class)
                .observes(ON_HAND)
                .commits(RESERVE, SHIP)
                .build());
        // To the core a model is an observable.
        refuses("duplicate observables: kept", kept, Model.of("kept", "v1"));
    }

    private static Decision<CartPage, Boolean[]> screen(Page page) {
        return Decision.builder("screen", PAGES, Boolean[].class).page(page).build();
    }

    private static ApplicationOuterClass.Action exported(Action<?, ?> action) {
        return Export.application(declare(action)).getActions(0);
    }

    private static ApplicationDefinition declare(Definition... parts) {
        var all = new Definition[parts.length + 1];
        all[0] = Compute.builder("c", String.class, String.class).build();
        System.arraycopy(parts, 0, all, 1, parts.length);
        return ApplicationDefinition.of("b", all);
    }

    private static void refuses(String message, Definition... parts) {
        fails(IllegalArgumentException.class, message, () -> declare(parts).buildArtifact());
    }
}
