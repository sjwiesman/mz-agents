package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Input;
import java.net.URI;
import java.security.MessageDigest;
import java.util.HexFormat;
import mz_workflows_contracts.ApplicationOuterClass;
import shipping.Shipping;
import traces.Traces;

/** What a worker rejects before it connects, and the native core if there is a build of it. */
final class WorkerTest {
    private static final URI NOWHERE = URI.create("ws://127.0.0.1:1/connect");
    private static final byte[] INVALID = {(byte) 0xff};

    private WorkerTest() {}

    static void register(Tests tests) {
        tests.test("a worker rejects what it cannot run yet", WorkerTest::unsupported);
        tests.test("a closed worker does not connect", WorkerTest::closed);
        if (System.getProperty(NativeCore.LIBRARY) == null) {
            System.out.println("skip  the native core, because sdk-core has no release build");
        } else {
            tests.test("the native core refuses an invalid artifact", WorkerTest::refused);
            tests.test("the native core builds an artifact from declarations alone", WorkerTest::built);
            tests.test("the native core says why it refuses declarations", WorkerTest::unbuildable);
        }
    }

    private static void unsupported() {
        var unsupported = UnsupportedOperationException.class;
        var weigh = Action.builder("weigh", String.class, Double.class).key(Key.self()).build();
        var echo = Compute.builder("echo", String.class, String.class).commits(weigh).build();
        var scale = Application.builder(ApplicationDefinition.of("b", echo));
        scale.bind(echo).handle((_, text) -> text);
        scale.bind(weigh).apply((_, _) -> 1.5);
        fails(unsupported, "action weigh: receipt", () -> Worker.create(scale.build(), INVALID, NOWHERE));

        var half = Compute.builder("half", Long.class, Double.class).build();
        var app = Application.builder(ApplicationDefinition.of("b", half));
        app.bind(half).handle((_, whole) -> whole / 2.0);
        fails(unsupported, "compute half: output", () -> Worker.create(app.build(), INVALID, NOWHERE));
    }

    private static void closed() throws Exception {
        var worker = Worker.create(Traces.application(), INVALID, NOWHERE);
        worker.close();
        worker.close();
        worker.run();
    }

    private static void refused() {
        try (var core = new NativeCore(INVALID)) {
            equal(Closed.Code.CODE_INVALID_ARTIFACT, core.opened().getClosed().getCode());
            fails(IllegalStateException.class, "status 1", () -> core.step(Input.getDefaultInstance()));
        }
        var worker = Worker.create(Traces.application(), INVALID, NOWHERE);
        fails(IllegalStateException.class, "CODE_INVALID_ARTIFACT", worker::run);
        fails(IllegalStateException.class, "runs once", worker::run);
    }

    private static void built() throws Exception {
        byte[] artifact = Shipping.DEFINITION.buildArtifact();
        // A definition is sorted already, so the core has nothing to change.
        equal(Export.application(Shipping.DEFINITION), ApplicationOuterClass.Application.parseFrom(artifact));
        var hex = HexFormat.of();
        String digest = hex.formatHex(MessageDigest.getInstance("SHA-256").digest(artifact));
        equal(digest, Shipping.DEFINITION.fingerprint());

        var same = ApplicationDefinition.of("shipping-1", Shipping.BOOK, Shipping.SHIP);
        equal(hex.formatHex(artifact), hex.formatHex(same.buildArtifact()));
        var other = ApplicationDefinition.of("shipping-2", Shipping.SHIP);
        equal(false, digest.equals(other.fingerprint()));

        try (var core = new NativeCore(Traces.DEFINITION.buildArtifact())) {
            equal(false, core.opened().hasClosed());
        }
    }

    private static void unbuildable() {
        var type = IllegalArgumentException.class;
        fails(type, "not an application", () -> NativeCore.build(INVALID));
        var unnamed = Export.application(Shipping.DEFINITION).toBuilder().clearBuild().build();
        fails(type, "build", () -> NativeCore.build(unnamed.toByteArray()));
    }
}
