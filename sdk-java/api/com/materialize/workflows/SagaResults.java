package com.materialize.workflows;

/** Reads the result that {@link Sagas#run} writes. */
final class SagaResults {
    private SagaResults() {}

    static <O> SagaResult<O> read(String json, Class<O> type) {
        var result = Json.members(json);
        String status = Json.text(result.get("status"));
        return switch (status) {
            case "succeeded" -> new SagaResult.Succeeded<>(Json.read(result.get("value"), type));
            case "compensated" ->
                new SagaResult.Compensated<>(Json.text(result.get("failed_action")), Json.text(result.get("reason")));
            case "blocked" ->
                new SagaResult.Blocked<>(
                        Json.text(result.get("failed_action")),
                        Json.text(result.get("compensation")),
                        Json.text(result.get("reason")));
            default -> throw new IllegalArgumentException("a saga does not end as " + status);
        };
    }
}
