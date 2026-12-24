/** The worker of the recorded trace and the live check in sdk-core/integration. */
module example.traces {
    requires transitive com.materialize.workflows;

    exports traces;
}
