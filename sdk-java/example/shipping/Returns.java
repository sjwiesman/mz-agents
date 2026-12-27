package shipping;

import com.materialize.workflows.Action;
import com.materialize.workflows.Application;
import com.materialize.workflows.ApplicationDefinition;
import com.materialize.workflows.EffectRefusedException;
import com.materialize.workflows.Iteration;
import com.materialize.workflows.Key;
import com.materialize.workflows.Loop;
import com.materialize.workflows.Saga;
import com.materialize.workflows.View;
import com.materialize.workflows.WorkerProcess;
import com.materialize.workflows.Workflow;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

/** Count items in a loop. Reverse the pick if the carrier refuses shipment. */
public final class Returns {
    public record Order(String id) {}

    private static final View<Order> ORDERS = View.of("app.orders", Order.class, "id");
    private static final Loop<Long, Long> ITEMS = Loop.builder("items", Long.class, Long.class).build();
    private static final Workflow<Order, Long> COUNT =
            Workflow.builder("count", ORDERS, Long.class).loops(ITEMS).build();
    private static final Action<Order, String> PICK = reversible("pick");
    private static final Action<Order, String> SEND = reversible("send");
    private static final Saga<Order, String> PACK =
            Saga.builder("pack", ORDERS, String.class).commits(PICK, SEND).build();
    private static final ApplicationDefinition DEFINITION =
            ApplicationDefinition.of("returns-1", COUNT, PACK);

    private Returns() {}

    private static Action<Order, String> reversible(String name) {
        return Action.builder(name, Order.class, String.class)
                .key(Key.field("id"))
                .timeout(Duration.ofSeconds(10))
                .compensable()
                .build();
    }

    public static void main(String[] args) throws Exception {
        var path = Path.of(args[0]);
        if (args.length == 1) {
            Files.write(path, DEFINITION.buildArtifact());
            return;
        }
        var app = Application.builder(DEFINITION);
        app.bind(ITEMS).step((ctx, position, state, limit) ->
                position + 1 == limit ? Iteration.stop(state + 1) : Iteration.next(state + 1));
        app.bind(COUNT).handle((ctx, row) -> ctx.loop(ITEMS, 0L, 3L));
        app.bind(PACK).handle((saga, row) -> {
            saga.commit(PICK, row);
            return saga.commit(SEND, row);
        });
        app.bind(PICK).apply((request, order) -> order.id()).compensate((request, receipt) -> {});
        app.bind(SEND).apply((request, order) -> {
            throw new EffectRefusedException("closed");
        }).compensate((request, receipt) -> {});
        try (var worker = WorkerProcess.create(app.build(), Files.readAllBytes(path), URI.create(args[1]))) {
            worker.run();
        }
    }
}
