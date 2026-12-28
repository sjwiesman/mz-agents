package traces;

import com.materialize.workflows.Application;
import com.materialize.workflows.ApplicationDefinition;
import com.materialize.workflows.Compute;
import com.materialize.workflows.View;
import com.materialize.workflows.Workflow;
import com.materialize.workflows.WorkflowContext;

/** The price, total and need functions of tests/protocol/traces.py. */
public final class Traces {
    public record Order(String zone) {}

    public record Rate(long price) {}

    public static final View<Order> ORDERS = View.of("app.orders", Order.class, "id");
    public static final View<Rate> RATES = View.of("app.rates", Rate.class, "zone");

    /** The price in a zone, or zero if it has no rate. */
    public static final Compute<String, Long> PRICE =
            Compute.builder("price", String.class, Long.class).reads(RATES).build();

    public static final Workflow<Order, Long> TOTAL =
            Workflow.builder("total", ORDERS, Long.class).calls(PRICE).build();

    public static final Workflow<Order, Long> NEED =
            Workflow.builder("need", ORDERS, Long.class).reads(RATES).build();

    public static final ApplicationDefinition DEFINITION = ApplicationDefinition.of("traces", TOTAL, NEED);

    private Traces() {}

    public static Application application() {
        var app = Application.builder(DEFINITION);
        app.bind(PRICE).handle(Traces::price);
        app.bind(TOTAL).handle(Traces::total);
        app.bind(NEED).handle(Traces::need);
        return app.build();
    }

    static long price(WorkflowContext ctx, String zone) {
        return ctx.read(RATES, zone).toOptional().map(Rate::price).orElse(0L);
    }

    /** Waits for the rate. Every read of this SDK looks first. */
    static long need(WorkflowContext ctx, Order order) {
        return ctx.read(RATES, order.zone()).orElseWait().price();
    }

    /** Asks the same question twice. The core answers the second from memory. */
    static long total(WorkflowContext ctx, Order order) {
        long first = ctx.call(PRICE, order.zone());
        return Math.addExact(first, ctx.call(PRICE, order.zone()));
    }
}
