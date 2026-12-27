package shipping;

import com.materialize.workflows.Application;
import com.materialize.workflows.ApplicationDefinition;
import com.materialize.workflows.Decision;
import com.materialize.workflows.Pool;
import com.materialize.workflows.Proposal;
import com.materialize.workflows.View;
import com.materialize.workflows.WorkerProcess;
import com.materialize.workflows.Workflow;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

/** A durable reminder and a decision that reserves a truck. */
public final class Reminders {
    public record Request(String id) {}

    private static final View<Request> REQUESTS = View.of("app.requests", Request.class, "id");
    private static final Pool TRUCKS = Pool.fixed("trucks", 5);
    private static final Workflow<Request, Long> REMIND =
            Workflow.builder("remind", REQUESTS, Long.class).build();
    private static final Decision<Request, String> APPROVE =
            Decision.builder("approve", REQUESTS, String.class).limitedBy(TRUCKS).build();
    private static final ApplicationDefinition DEFINITION =
            ApplicationDefinition.of("reminders-1", REMIND, APPROVE);

    private Reminders() {}

    public static void main(String[] args) throws Exception {
        var path = Path.of(args[0]);
        if (args.length == 1) {
            Files.write(path, DEFINITION.buildArtifact());
            return;
        }
        var app = Application.builder(DEFINITION);
        app.bind(REMIND).handle((ctx, row) -> {
            ctx.sleepUntil(Instant.ofEpochSecond(2));
            return ctx.readAt().toEpochMilli();
        });
        app.bind(APPROVE)
                .rules(row -> List.of(TRUCKS.take("all", 1)))
                .handle((ctx, row) -> Proposal.of("yes").otherwise("no"));
        try (var worker = WorkerProcess.create(app.build(), Files.readAllBytes(path), URI.create(args[1]))) {
            worker.run();
        }
    }
}
