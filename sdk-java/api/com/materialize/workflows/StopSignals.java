package com.materialize.workflows;

import java.lang.reflect.Proxy;

/**
 * Lets a worker finish its job when somebody stops the process with SIGTERM or Ctrl+C.
 *
 * <p>A shutdown hook would not do. It also runs when a handler calls {@link System#exit}, and would then wait for
 * that handler. The signals of the JDK are in a module that a runtime image can lack, and the compiler
 * warns about every direct use. So this goes through reflection. Without them the first signal ends the process.
 */
final class StopSignals {
    private StopSignals() {}

    /** Runs the action on the first signal of each kind. The next one ends the process as usual. */
    static void onFirst(Runnable action) {
        for (String name : new String[] {"TERM", "INT"}) {
            try {
                Class<?> type = Class.forName("sun.misc.Signal");
                Class<?> handler = Class.forName("sun.misc.SignalHandler");
                Object signal = type.getConstructor(String.class).newInstance(name);
                var handle = type.getMethod("handle", type, handler);
                var usual = new Object[1];
                Object first = Proxy.newProxyInstance(
                        StopSignals.class.getClassLoader(), new Class<?>[] {handler}, (self, method, arguments) -> {
                            if (method.getName().equals("handle")) {
                                handle.invoke(null, signal, usual[0]);
                                action.run();
                            }
                            return null;
                        });
                usual[0] = handle.invoke(null, signal, first);
            } catch (ReflectiveOperationException | IllegalArgumentException unavailable) {
                return;
            }
        }
    }
}
