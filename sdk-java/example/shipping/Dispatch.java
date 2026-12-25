package shipping;

import com.materialize.workflows.Action;
import com.materialize.workflows.Agent;
import com.materialize.workflows.Application;
import com.materialize.workflows.ApplicationDefinition;
import com.materialize.workflows.DefaultJson;
import com.materialize.workflows.Key;
import com.materialize.workflows.Measured;
import com.materialize.workflows.Model;
import com.materialize.workflows.ModelReply;
import com.materialize.workflows.ModelRequest;
import com.materialize.workflows.Pool;
import com.materialize.workflows.Scripted;
import com.materialize.workflows.Title;
import com.materialize.workflows.Tool;
import com.materialize.workflows.View;
import com.materialize.workflows.Worker;
import com.materialize.workflows.WorkflowContext;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/** Let an agent hold a dock for each load. The account of the load pays for the tokens. */
public final class Dispatch {
    public record Load(String id, String account, String notes) {}

    public record Slot(String load, String dock) {}

    @Title
    public record Dock(@DefaultJson("\"north\"") String text) {}

    @Title
    public record Answer(String message) {}

    private static final View<Load> LOADS = View.of("app.loads", Load.class, "id");
    private static final Pool DOCKS = Pool.fixed("docks", 2);
    private static final Pool TOKENS = Pool.fixed("tokens", 100_000);
    private static final Action<Slot, Slot> RESERVE = Action.allocation("reserve", Slot.class)
            .key(Key.fields("load", "dock"))
            .limitedBy(DOCKS)
            .build();
    private static final Tool<Dock, String> HOLD_DOCK = Tool.builder(
                    "hold_dock", "Hold the dock with this name.", Dock.class, String.class)
            .maintains(RESERVE)
            .build();
    private static final Scripted SCRIPT = Scripted.measured(Dispatch::reply);
    private static final Model MODEL =
            Model.builder("model", SCRIPT).limitedBy(TOKENS).build();
    private static final Agent<Load, Answer> DISPATCHER = Agent.over("dispatcher", LOADS, Answer.class)
            .model(MODEL)
            .instructions("Hold one dock and report it.")
            .tools(HOLD_DOCK)
            .maintains(RESERVE)
            .build();
    private static final ApplicationDefinition DEFINITION = ApplicationDefinition.of("dispatch-1", DISPATCHER);

    private Dispatch() {}

    private static Measured<ModelReply> reply(ModelRequest request) {
        if (request.history().isEmpty()) {
            return new Measured<>(Scripted.call("hold_dock", Map.of()), 30);
        }
        // The tool returned text, so its JSON is also that of the message.
        var told = request.history().getLast().results().getFirst().contentJson();
        return new Measured<>(ModelReply.answer("{\"message\":" + told + "}"), 50);
    }

    private static String hold(WorkflowContext ctx, Load load, Dock dock) throws Exception {
        var held = ctx.maintain(RESERVE, new Slot(load.id(), dock.text())).await();
        return held.load() + " holds " + held.dock();
    }

    public static void main(String[] args) throws Exception {
        var path = Path.of(args[0]);
        if (args.length == 1) {
            Files.write(path, DEFINITION.buildArtifact());
            return;
        }
        var app = Application.builder(DEFINITION);
        app.bind(RESERVE).rules(slot -> List.of(DOCKS.take(slot.dock(), 1)));
        app.bind(MODEL)
                .adapter(SCRIPT)
                .rules(turn -> List.of(TOKENS.estimate(turn.account(), turn.bound())));
        app.bind(DISPATCHER)
                .prompt(load -> "Find a dock. " + load.notes())
                .account(Load::account)
                .tool(HOLD_DOCK, Dispatch::hold);
        try (var worker = Worker.create(app.build(), Files.readAllBytes(path), URI.create(args[1]))) {
            worker.run();
        }
    }
}
