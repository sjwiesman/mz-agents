package shipping;

import com.materialize.workflows.Action;
import com.materialize.workflows.Agent;
import com.materialize.workflows.AgentRun;
import com.materialize.workflows.Application;
import com.materialize.workflows.ApplicationDefinition;
import com.materialize.workflows.Key;
import com.materialize.workflows.Model;
import com.materialize.workflows.ModelReply;
import com.materialize.workflows.Scripted;
import com.materialize.workflows.Tool;
import com.materialize.workflows.View;
import com.materialize.workflows.WorkerProcess;
import com.materialize.workflows.Workflow;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

/** Ask for a suggestion. A proposal leaves the action for a human to approve. */
public final class Advice {
    public record Case(String id) {}

    public record Answer(String message) {}

    private static final View<Case> CASES = View.of("app.cases", Case.class, "id");
    private static final Action<Case, String> REFUND = Action.builder("refund", Case.class, String.class)
            .key(Key.field("id"))
            .timeout(Duration.ofSeconds(10))
            .build();
    private static final Tool<Case, Case> SUGGEST =
            Tool.proposing("suggest", "Suggest a refund.", Case.class, REFUND);
    private static final Model MODEL = Model.of("desk", "scripted-1");
    private static final Agent<Case, Answer> ADVISOR =
            Agent.builder("advisor", Case.class, Answer.class)
                    .model(MODEL)
                    .instructions("Help the customer.")
                    .tools(SUGGEST)
                    .build();
    private static final Workflow<Case, String> ADVISE =
            Workflow.builder("advise", CASES, String.class).agents(ADVISOR).build();
    private static final ApplicationDefinition DEFINITION = ApplicationDefinition.of("advice-1", ADVISE);

    private Advice() {}

    public static void main(String[] args) throws Exception {
        var path = Path.of(args[0]);
        if (args.length == 1) {
            Files.write(path, DEFINITION.buildArtifact());
            return;
        }
        var app = Application.builder(DEFINITION);
        app.bind(REFUND).apply((request, target) -> {
            throw new AssertionError("a proposal must never issue a refund");
        });
        app.bind(MODEL).reply(request -> request.history().isEmpty()
                ? ModelReply.calls(new ModelReply.ToolCall("first", "suggest", "{\"id\":\"A\"}"))
                : Scripted.answer(new Answer("check")));
        app.bind(ADVISOR).tool(SUGGEST, (ctx, subject, given) -> subject);
        app.bind(ADVISE).handle((ctx, row) -> switch (ctx.run(ADVISOR, row, "Where is my order?")) {
            case AgentRun.Answered<Answer> answered -> answered.output().message();
            case AgentRun.Stopped<Answer> _ -> "unanswered";
        });
        try (var worker = WorkerProcess.create(app.build(), Files.readAllBytes(path), URI.create(args[1]))) {
            worker.run();
        }
    }
}
