package com.materialize.workflows;

import java.util.List;

/**
 * Everything a model gets to see in one turn. Components whose name ends in {@code Json} are JSON text, for
 * a provider's client to embed.
 *
 * @param agent the name of the agent, which a provider does not need
 * @param account who pays, which a provider does not need
 * @param instructions the instructions of the agent
 * @param prompt what this run is about
 * @param tools the tools it can call
 * @param outputSchemaJson the JSON Schema of the final answer
 * @param history the turns so far, the oldest first
 */
public record ModelRequest(
        String agent,
        String account,
        String instructions,
        String prompt,
        List<ToolSpec> tools,
        String outputSchemaJson,
        List<Exchange> history) {
    /** Copies the lists. */
    public ModelRequest {
        tools = List.copyOf(tools);
        history = List.copyOf(history);
    }

    /**
     * Describes a tool to the model.
     *
     * @param name the name that a call uses
     * @param description when to use it
     * @param parametersSchemaJson the JSON Schema of its arguments
     */
    public record ToolSpec(String name, String description, String parametersSchemaJson) {}

    /**
     * One past turn.
     *
     * @param reply what the model answered
     * @param results one result for each call, in order
     * @param note what was wrong with an answer, or empty. Send it to the model as the next message
     */
    public record Exchange(ModelReply reply, List<ToolResult> results, String note) {
        /** Copies the results. */
        public Exchange {
            results = List.copyOf(results);
        }
    }

    /**
     * What the model is told about one of its calls.
     *
     * @param id the ID of the call
     * @param tool the name of the tool
     * @param contentJson what it returned, or a JSON string that says what went wrong
     * @param error whether the call failed
     */
    public record ToolResult(String id, String tool, String contentJson, boolean error) {
        /**
         * Reads the content. That of a failed call is text, so check {@link #error} before you read another
         * type.
         *
         * @param type the result type of the tool, or {@code String} for a failed call
         * @param <T> the content
         * @return the content, which is null only if it is a JSON null and the type is {@code Void} or
         *     {@code Object}
         * @throws IllegalArgumentException if the content is not valid JSON or does not have this type, or if
         *     the type has no portable form
         */
        public <T> T content(Class<T> type) {
            return Json.read(contentJson, type);
        }
    }

    /** Reads the canonical arguments of a question, an array with the request. */
    static ModelRequest read(String arguments) {
        var request = Json.members(Json.items(arguments).getFirst());
        return new ModelRequest(
                Json.text(request.get("agent")),
                Json.text(request.get("account")),
                Json.text(request.get("instructions")),
                Json.text(request.get("prompt")),
                Json.items(request.get("tools")).stream().map(ModelRequest::tool).toList(),
                request.get("output"),
                Json.items(request.get("history")).stream()
                        .map(ModelRequest::exchange)
                        .toList());
    }

    /** Writes the request as {@link #read} takes it, but outside of the array. */
    String write() {
        return Json.object(
                "account", Json.quote(account),
                "agent", Json.quote(agent),
                "history", Json.array(history.stream().map(ModelRequest::write).toArray(String[]::new)),
                "instructions", Json.quote(instructions),
                "output", Json.valid(outputSchemaJson),
                "prompt", Json.quote(prompt),
                "tools", Json.array(tools.stream().map(ModelRequest::write).toArray(String[]::new)));
    }

    private static String write(Exchange exchange) {
        return Json.object(
                "note", Json.quote(exchange.note()),
                "reply", exchange.reply().json(),
                "results",
                        Json.array(exchange.results().stream()
                                .map(ModelRequest::write)
                                .toArray(String[]::new)));
    }

    private static String write(ToolResult result) {
        return Json.object(
                "content", Json.valid(result.contentJson()),
                "error", Boolean.toString(result.error()),
                "id", Json.quote(result.id()),
                "tool", Json.quote(result.tool()));
    }

    private static String write(ToolSpec tool) {
        return Json.object(
                "description", Json.quote(tool.description()),
                "name", Json.quote(tool.name()),
                "parameters", Json.valid(tool.parametersSchemaJson()));
    }

    private static ToolSpec tool(String json) {
        var tool = Json.members(json);
        return new ToolSpec(Json.text(tool.get("name")), Json.text(tool.get("description")), tool.get("parameters"));
    }

    private static Exchange exchange(String json) {
        var exchange = Json.members(json);
        return new Exchange(
                ModelReply.read(exchange.get("reply")),
                Json.items(exchange.get("results")).stream()
                        .map(ModelRequest::result)
                        .toList(),
                Json.text(exchange.get("note")));
    }

    private static ToolResult result(String json) {
        var result = Json.members(json);
        return new ToolResult(
                Json.text(result.get("id")),
                Json.text(result.get("tool")),
                result.get("content"),
                Json.read(result.get("error"), boolean.class));
    }
}
