package com.materialize.workflows;

/**
 * What the handler of an action can learn about its request.
 *
 * @param id identifies this request. Send it to the service as the idempotency key or reference. A lookup
 *     gets the id that the request was sent with
 * @param owner the workflow row that asked
 * @param key the key of the action
 */
public record ActionContext(String id, String owner, String key) {}
