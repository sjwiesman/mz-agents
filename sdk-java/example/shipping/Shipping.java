package shipping;

import com.materialize.workflows.Action;
import com.materialize.workflows.ApplicationDefinition;
import com.materialize.workflows.Compute;
import com.materialize.workflows.Key;
import com.materialize.workflows.Pool;
import com.materialize.workflows.View;
import com.materialize.workflows.Workflow;
import java.time.Duration;

/** What the shipping application declares. Loading this class needs no carrier and no connection. */
public final class Shipping {
    public record Order(String id, String zone, long boxes) {}

    public record Rate(long price) {}

    public static final View<Order> ORDERS = View.of("app.orders", Order.class, "id");
    public static final View<Rate> RATES = View.of("app.rates", Rate.class, "zone");

    /** The trucks have room for five boxes in total. */
    public static final Pool TRUCKS = Pool.fixed("trucks", 5);

    /** The price of an order in its zone. */
    public static final Compute<Order, Long> QUOTE =
            Compute.builder("quote", Order.class, Long.class).reads(RATES).build();

    /** Books a truck. The receipt is its number. */
    public static final Action<Order, String> BOOK = Action.builder("book", Order.class, String.class)
            .key(Key.field("id"))
            .timeout(Duration.ofSeconds(5))
            .lookupEvery(Duration.ofSeconds(30))
            .limitedBy(TRUCKS)
            .build();

    public static final Workflow<Order, String> SHIP =
            Workflow.builder("ship", ORDERS, String.class).calls(QUOTE).commits(BOOK).build();

    /** The workflow brings in everything it uses. */
    public static final ApplicationDefinition DEFINITION = ApplicationDefinition.of("shipping-1", SHIP);

    private Shipping() {}
}
