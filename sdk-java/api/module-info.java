/** Durable workflows as typed definitions, with the code that runs them bound separately. */
module com.materialize.workflows {
    exports com.materialize.workflows;

    requires com.fasterxml.jackson.core;
    requires com.google.protobuf;
    requires java.net.http;
    // The protobuf library uses both, but it is an automatic module and cannot say so.
    requires java.logging;
    requires jdk.unsupported;
}
