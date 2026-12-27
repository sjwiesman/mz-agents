package shipping;

import com.materialize.workflows.Action;
import com.materialize.workflows.Application;
import com.materialize.workflows.ApplicationDefinition;
import com.materialize.workflows.EffectRefusedException;
import com.materialize.workflows.Key;
import com.materialize.workflows.View;
import com.materialize.workflows.WorkerProcess;
import com.materialize.workflows.Workflow;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

/** Hold a seat for as long as its request exists. */
public final class Holds {
    public record Request(String id) {}

    private static final View<Request> REQUESTS = View.of("app.requests", Request.class, "id");
    private static final Action<Request, String> RESERVE = Action.builder("reserve", Request.class, String.class)
            .key(Key.field("id"))
            .timeout(Duration.ofSeconds(10))
            .undoable()
            .build();
    private static final Workflow<Request, String> HOLD =
            Workflow.builder("hold", REQUESTS, String.class).maintains(RESERVE).build();
    private static final ApplicationDefinition DEFINITION = ApplicationDefinition.of("holds-1", HOLD);

    private Holds() {}

    public static void main(String[] args) throws Exception {
        var path = Path.of(args[0]);
        if (args.length == 1) {
            Files.write(path, DEFINITION.buildArtifact());
            return;
        }
        var app = Application.builder(DEFINITION);
        app.bind(HOLD).handle((ctx, row) -> {
            try {
                return ctx.maintain(RESERVE, row).await();
            } catch (EffectRefusedException refused) {
                return "refused";
            }
        });
        app.bind(RESERVE).apply((request, row) -> "seat-" + row.id()).undo((request, receipt) -> {
            if (!receipt.equals("seat-" + request.key())) {
                throw new IllegalStateException("the receipt is for another seat");
            }
        });
        try (var worker = WorkerProcess.create(app.build(), Files.readAllBytes(path), URI.create(args[1]))) {
            worker.run();
        }
    }
}
