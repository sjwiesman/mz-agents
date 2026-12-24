package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.host.Agent;
import com.materialize.workflows.internal.host.BuildResult;
import com.materialize.workflows.internal.host.Expansion;
import com.materialize.workflows.internal.host.Loop;
import com.materialize.workflows.internal.host.Model;
import com.materialize.workflows.internal.host.Saga;
import com.materialize.workflows.internal.host.Tool;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import mz_workflows_contracts.SchemaOuterClass;
import mz_workflows_contracts.SchemaOuterClass.Schema;
import mz_workflows_contracts.SchemaOuterClass.Type;
import shipping.Shipping;

/** Registers the shipping application with a loop, a saga and an agent, and writes the artifact. */
public final class RegistrationTest {
    private static final Schema TEXT = Schema.newBuilder()
            .setRoot(Type.newBuilder().setText(SchemaOuterClass.Text.getDefaultInstance()))
            .build();
    private static final Schema INTEGER = Schema.newBuilder()
            .setRoot(Type.newBuilder().setInteger(SchemaOuterClass.Integer.getDefaultInstance()))
            .build();

    private RegistrationTest() {}

    public static void main(String[] args) throws IOException {
        BuildResult built = expand(declarations());
        equal(false, built.getArtifact().isEmpty());
        equal(64, built.getFingerprint().length());

        var twice = declarations();
        rejects("duplicate functions: climb", twice.addLoops(twice.getLoops(0)));

        var malformed = declarations();
        malformed.getAgentsBuilder(0).setOutputJsonSchema("{");
        rejects("agent buyer: output schema: ", malformed);

        var missing = declarations();
        missing.getSagasBuilder(0).setActions(0, "missing");
        rejects("action missing$compensate: an inverse needs an action", missing);

        var unknown = declarations();
        unknown.getApplicationBuilder().getFunctionsBuilderList().stream()
                .filter(function -> function.getName().equals("ship"))
                .forEach(ship -> ship.addCalls("missing"));
        rejects("function ship: unknown calls: missing", unknown);

        Files.write(Path.of(args[0]), built.getArtifact().toByteArray());
    }

    private static BuildResult expand(Expansion.Builder declarations) {
        return NativeCore.expand(declarations.build().toByteArray());
    }

    private static void rejects(String message, Expansion.Builder declarations) {
        fails(IllegalArgumentException.class, message, () -> expand(declarations));
    }

    private static Expansion.Builder declarations() {
        var application = Export.application(Shipping.DEFINITION).toBuilder();
        // A saga only takes actions that can be compensated, and the Java API cannot declare that.
        application.getActionsBuilder(0).getProviderBuilder().setCompensate(true);
        var suggest = Tool.newBuilder()
                .setName("suggest")
                .setDescription("Suggest a booking.")
                .setParametersJsonSchema("{\"type\":\"object\",\"properties\":{},\"additionalProperties\":false}")
                .setProposes("book");
        return Expansion.newBuilder()
                .setApplication(application)
                .addModels(Model.newBuilder().setName("model").setVersion("scripted"))
                .addLoops(Loop.newBuilder().setName("climb").setState(INTEGER).setInputs(TEXT))
                .addSagas(Saga.newBuilder().setName("sell").setOver("app.orders").setValue(TEXT).addActions("book"))
                .addAgents(Agent.newBuilder()
                        .setName("buyer")
                        .setOver("app.orders")
                        .setModel("model")
                        .setInstructions("Suggest a booking.")
                        .setOutput(TEXT)
                        .setOutputJsonSchema("{\"type\":\"string\"}")
                        .addTools(suggest));
    }
}
