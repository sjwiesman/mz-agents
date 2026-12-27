package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Input;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import mz_workflows_contracts.ApplicationOuterClass;
import mz_workflows_contracts.protocol.Runtime.Frame;
import shipping.Shipping;
import traces.Traces;

/** What a worker checks before it connects, and the native core if there is a build of it. */
final class WorkerTest {
    private static final URI NOWHERE = URI.create("ws://127.0.0.1:1/connect");
    private static final byte[] INVALID = {(byte) 0xff};

    private WorkerTest() {}

    static void register(Tests tests) {
        tests.test("a worker takes numbers, decimals and timestamps", WorkerTest::scalars);
        tests.test("a process needs an application, an endpoint and workers", WorkerTest::incomplete);
        tests.test("a closed process does not connect", WorkerTest::closed);
        tests.test("a process that was stopped before it ran does not connect", WorkerTest::stopped);
        if (System.getProperty(NativeCore.LIBRARY) == null) {
            System.out.println("skip  the native core, because sdk-core has no release build");
        } else {
            tests.test("a worker that stops says so once, after its hello", WorkerTest::leaving);
            tests.test("the native core refuses an invalid artifact", WorkerTest::refused);
            tests.test("the native core builds an artifact from declarations alone", WorkerTest::built);
            tests.test("the native core says why it refuses declarations", WorkerTest::unbuildable);
        }
    }

    private static void scalars() {
        var weigh = Action.builder("weigh", String.class, Double.class).key(Key.self()).build();
        var price = Compute.builder("price", Instant.class, BigDecimal.class).commits(weigh).build();
        var app = Application.builder(ApplicationDefinition.of("b", price));
        app.bind(price).handle((_, _) -> BigDecimal.ONE);
        app.bind(weigh).apply((_, _) -> 1.5);
        WorkerProcess.create(app.build(), INVALID, NOWHERE).close();
    }

    private static void incomplete() {
        var type = NullPointerException.class;
        fails(type, "app", () -> WorkerProcess.create(null, INVALID, NOWHERE));
        fails(type, "endpoint", () -> WorkerProcess.create(Traces.application(), INVALID, null));
        for (int invalid : new int[] {0, 1025}) {
            fails(
                    IllegalArgumentException.class,
                    "from 1 to 1024",
                    () -> WorkerProcess.create(Traces.application(), INVALID, NOWHERE, invalid));
        }
    }

    private static void closed() throws Exception {
        var process = WorkerProcess.create(Traces.application(), INVALID, NOWHERE);
        process.close();
        process.close();
        process.run();
    }

    private static void stopped() throws Exception {
        var process = WorkerProcess.create(Traces.application(), INVALID, NOWHERE);
        process.stop();
        process.run();
    }

    private static void leaving() throws Exception {
        var sent = new ArrayList<Frame.MessageCase>();
        var running = new AtomicReference<Worker>();
        var connection = new Connection() {
            @Override
            public void send(byte[] message) throws IOException {
                sent.add(Frame.parseFrom(message).getMessageCase());
            }

            @Override
            public byte[] receive() {
                // The worker waits for a job. The runtime closes the connection once it has read the message.
                running.get().stop();
                running.get().stop();
                return null;
            }

            @Override
            public void close() {}
        };
        try (var worker = Worker.over(Traces.application(), Traces.DEFINITION.buildArtifact(), connection)) {
            running.set(worker);
            worker.run();
        }
        equal(List.of(Frame.MessageCase.HELLO, Frame.MessageCase.LEAVE), sent);
    }

    private static void refused() {
        try (var core = new NativeCore(INVALID)) {
            equal(Closed.Code.CODE_INVALID_ARTIFACT, core.opened().getClosed().getCode());
            fails(IllegalStateException.class, "status 1", () -> core.step(Input.getDefaultInstance()));
        }
        var process = WorkerProcess.create(Traces.application(), INVALID, NOWHERE);
        fails(IllegalStateException.class, "CODE_INVALID_ARTIFACT", process::run);
        fails(IllegalStateException.class, "runs once", process::run);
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
