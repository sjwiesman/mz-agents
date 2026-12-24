package com.materialize.workflows;

import static com.materialize.workflows.Tests.equal;
import static com.materialize.workflows.Tests.fails;

import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Input;
import java.net.URI;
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
        }
    }

    private static void unsupported() {
        var ship = Application.builder(Shipping.DEFINITION);
        ship.bind(Shipping.QUOTE).handle((_, _) -> 1L);
        ship.bind(Shipping.SHIP).handle((_, _) -> "");
        ship.bind(Shipping.BOOK).rules(_ -> java.util.List.of()).apply((_, _) -> "").lookup((_, _) -> "");
        var unsupported = UnsupportedOperationException.class;
        fails(unsupported, "does not support actions", () -> Worker.create(ship.build(), INVALID, NOWHERE));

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
}
