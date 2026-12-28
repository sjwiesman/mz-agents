package shipping;

import static shipping.Shipping.BOOK;
import static shipping.Shipping.QUOTE;
import static shipping.Shipping.RATES;
import static shipping.Shipping.SHIP;
import static shipping.Shipping.TRUCKS;

import com.materialize.workflows.ActionContext;
import com.materialize.workflows.Application;
import com.materialize.workflows.EffectRefusedException;
import com.materialize.workflows.EffectUnknownException;
import com.materialize.workflows.WorkflowContext;
import java.io.IOException;
import java.util.List;
import shipping.Shipping.Order;

/** The code of the shipping application. */
public final class ShippingApp {
    private final Carrier carrier;

    private ShippingApp(Carrier carrier) {
        this.carrier = carrier;
    }

    /** Binds the declarations to this code and a carrier. */
    public static Application application(Carrier carrier) {
        var code = new ShippingApp(carrier);
        var app = Application.builder(Shipping.DEFINITION);
        app.bind(QUOTE).handle(ShippingApp::quote);
        app.bind(SHIP).handle(ShippingApp::ship);
        app.bind(BOOK)
                .rules(order -> List.of(TRUCKS.take("all", order.boxes())))
                .apply(code::book)
                .lookup(code::find);
        return app.build();
    }

    static long quote(WorkflowContext ctx, Order order) {
        // An order in a zone without a rate waits until there is one.
        var rate = ctx.read(RATES, order.zone()).orElseWait();
        return Math.multiplyExact(rate.price(), order.boxes());
    }

    static String ship(WorkflowContext ctx, Order order) throws EffectUnknownException {
        long price = ctx.call(QUOTE, order);
        try {
            String truck = ctx.commit(BOOK, order).await();
            return truck + "/" + price;
        } catch (EffectRefusedException refused) {
            return "declined";
        }
    }

    /** An IOException leaves the outcome unknown, because the carrier may have the booking. */
    String book(ActionContext request, Order order) throws IOException, EffectRefusedException {
        try {
            return carrier.reserve(request.id(), request.key(), order.zone(), order.boxes());
        } catch (Carrier.Declined declined) {
            throw new EffectRefusedException(declined.getMessage(), declined);
        }
    }

    /** A missing booking proves nothing, because the request can still arrive. */
    String find(ActionContext request, Order order) throws IOException, EffectUnknownException {
        return carrier.find(request.id(), request.key()).orElseThrow(() -> new EffectUnknownException("not listed yet"));
    }
}
