/** A consumer of the SDK. It exports its package so that the SDK can read the records. */
module example.shipping {
    requires transitive com.materialize.workflows;

    exports shipping;
}
