package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.Core;
import com.materialize.workflows.internal.Transport;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Idle;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.Run;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** A decision over a page gets the records that the runtime sent, in the same order. The core is a script. */
final class PageTest {
    /** Its constructor changes a field that identifies nothing. */
    public record Order(@WireName("order_id") String id, BigDecimal price) {
        public Order {
            price = price.stripTrailingZeros();
        }
    }

    public record OrderPage(String page, @WireName("orders") List<Order> items) {}

    public record Reversed(List<Order> orders) {
        public Reversed {
            orders = orders.reversed();
        }
    }

    public record Shortened(List<Order> orders) {
        public Shortened {
            orders = orders.subList(0, 1);
        }
    }

    public record Removed(List<Order> orders) {
        public Removed {
            orders = null;
        }
    }

    public record Keyless(@WireName("order_id") String id) {
        public Keyless {
            id = null;
        }
    }

    public record KeylessPage(List<Keyless> orders) {}

    public record Lowered(@WireName("order_id") String id) {
        public Lowered {
            id = id.toLowerCase(Locale.ROOT);
        }
    }

    public record LoweredPage(List<Lowered> orders) {}

    @Inline
    public record Id(String text) {}

    public record Line(@WireName("order_id") Id id) {}

    public record LinePage(Line[] orders) {}

    /** Its spelling is not canonical, one key has an escape, and a column that no record has looks like a key. */
    private static final String ROW = """
            {
              "total" : 123456789012345678901234567890,
              "other": { "orders": [ {"order_id": "X"} ] },
              "orders" : [
                { "price": 100, "nested": {"order_id": "Y"}, "order_id" : "\\u0042" },
                { "order_id":"A" , "extra": [1, {"order_id": "Z"}], "price": 2.50 }
              ],
              "page": "p"
            }
            """;

    private static final Output IDLE = Output.newBuilder().setIdle(Idle.getDefaultInstance()).build();

    private PageTest() {}

    static void register(Tests tests) {
        tests.test("a page is decided in the order of its row", PageTest::decided);
        tests.test("a page can be empty", PageTest::empty);
        tests.test("a page can be an array with inline keys", PageTest::inline);
        tests.test("a row that changes the keys of its page is not decided", PageTest::changed);
    }

    private static void decided() throws Exception {
        String result = decide(OrderPage.class, ROW, (_, page) -> {
            equal(List.of("B", "A"), page.items().stream().map(Order::id).toList());
            return Proposal.of(
                    page.items().stream().map(order -> order.id().equals("B")).toArray(Boolean[]::new));
        });
        equal("[true,false]", result);
    }

    private static void empty() throws Exception {
        String row = "{\"page\": \"p\", \"orders\": [ ]}";
        equal("[]", decide(OrderPage.class, row, (_, _) -> Proposal.of(new Boolean[0])));
    }

    private static void inline() throws Exception {
        String result = decide(LinePage.class, ROW, (_, page) -> {
            equal("B", page.orders()[0].id().text());
            return Proposal.of(new Boolean[] {true, false});
        });
        equal("[true,false]", result);
    }

    private static void changed() {
        for (Class<?> type : List.of(
                Reversed.class, Shortened.class, Removed.class, KeylessPage.class, LoweredPage.class)) {
            refuses(type);
        }
    }

    /** The decision fails and its handler never gets the row. */
    private static <P> void refuses(Class<P> type) {
        var entered = new ArrayList<P>();
        fails(
                IllegalArgumentException.class,
                type.getTypeName() + " changes the keys or the order of orders",
                () -> decide(type, ROW, (_, page) -> {
                    entered.add(page);
                    return Proposal.of(new Boolean[] {true, false});
                }));
        equal(0, entered.size());
    }

    /** Runs the decision on this row and returns its result, or throws what made it fail. */
    private static <P> String decide(Class<P> type, String row, DecisionHandler<P, Boolean[]> handler)
            throws Exception {
        var screen = Decision.builder("screen", View.of("app.pages", type, "page"), Boolean[].class)
                .page(new Page("orders", "order_id", 8))
                .build();
        var app = Application.builder(ApplicationDefinition.of("pages", screen));
        app.bind(screen).handle(handler);
        var script = new Script(row);
        try {
            new Session(app.build(), script, script, () -> false).rethrowing().run();
        } catch (IllegalStateException failed) {
            throw failed.getCause() instanceof Exception cause ? cause : failed;
        }
        equal(1, script.results.size());
        return script.results.getFirst();
    }

    /** Starts the decision once and collects what it proposes. Then the peer closes the connection. */
    private static final class Script implements Core, Transport {
        private final String row;
        private final List<String> results = new ArrayList<>();
        private boolean assigned;

        Script(String row) {
            this.row = row;
        }

        @Override
        public Output opened() {
            return IDLE;
        }

        @Override
        public Output step(Input input) {
            if (input.hasFrame()) {
                return Output.newBuilder()
                        .setRun(Run.newBuilder().setToken(1).setFn("screen").setArgs(row))
                        .build();
            }
            if (input.hasAbort()) {
                return Output.newBuilder()
                        .setClosed(Closed.newBuilder().setCode(Closed.Code.CODE_CANCELLED))
                        .build();
            }
            equal(true, input.hasDecide());
            results.add(input.getDecide().getResult());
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
