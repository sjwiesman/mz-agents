package com.materialize.workflows;

/** Runs every test. A plain main needs no test framework. */
public final class Tests {
    private int passed;
    private int failed;

    private Tests() {}

    interface Body {
        void run() throws Exception;
    }

    public static void main(String[] args) {
        var tests = new Tests();
        DefinitionTest.register(tests);
        BindingTest.register(tests);
        CompileTest.register(tests);
        JsonTest.register(tests);
        tests.test("portable records, containers, unions and constraints", ValuesTest::run);
        tests.test("rule declarations, sources, policies and core normalization", RuleTest::run);
        if (System.getProperty(com.materialize.workflows.internal.NativeCore.LIBRARY) != null) {
            tests.test("the core canonicalizes, checks and identifies values", PortableValuesTest::run);
        }
        SessionTest.register(tests);
        HigherTest.register(tests);
        HoldTest.register(tests);
        WebSocketTest.register(tests);
        WorkerTest.register(tests);
        WorkerProcessTest.register(tests);
        ServingTest.register(tests);
        ArgumentsTest.register(tests);
        DeclarationTest.register(tests);
        AdaptersTest.register(tests);
        ContextTest.register(tests);
        ProviderTest.register(tests);
        AgentTest.register(tests);
        OutputTest.register(tests);
        PageTest.register(tests);
        ModelSchemaTest.register(tests);
        StructuralTest.register(tests);
        SchemaJsonTest.register(tests);
        TokenBoundTest.register(tests);
        NullDecisionTest.register(tests);
        WorkerTestKitTest.register(tests);
        System.out.println(tests.passed + " passed, " + tests.failed + " failed");
        if (tests.failed > 0 || tests.passed == 0) {
            System.exit(1);
        }
    }

    void test(String name, Body body) {
        try {
            body.run();
            passed++;
            System.out.println("ok    " + name);
        } catch (Exception | AssertionError problem) {
            failed++;
            System.out.println("FAIL  " + name);
            problem.printStackTrace(System.out);
        }
    }

    static void equal(Object expected, Object actual) {
        if (!expected.equals(actual)) {
            throw new AssertionError("expected " + expected + "\n but got " + actual);
        }
    }

    static void fails(Class<? extends Exception> type, String message, Body body) {
        try {
            body.run();
        } catch (Exception problem) {
            if (type.isInstance(problem) && String.valueOf(problem.getMessage()).contains(message)) {
                return;
            }
            throw new AssertionError("expected " + type.getSimpleName() + " with: " + message, problem);
        }
        throw new AssertionError("expected " + type.getSimpleName() + " with: " + message);
    }
}
