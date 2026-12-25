package com.materialize.workflows;

import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

/**
 * The code of one application by portable name. A host uses it to run what the core asks for by name. No
 * definition refers to it. To the core a model is an observable, so both are observers. A worker runs the
 * starts before it connects.
 */
record Callbacks(
        Map<String, Function<?, ?>> functions,
        Map<String, Decider<?, ?>> decisions,
        Map<String, Provider<?, ?>> actions,
        Map<String, Generated> generated,
        Map<String, Observer<?, ?, ?>> observers,
        List<Runnable> starts) {
    Callbacks {
        functions = Map.copyOf(functions);
        decisions = Map.copyOf(decisions);
        actions = Map.copyOf(actions);
        generated = Map.copyOf(generated);
        observers = Map.copyOf(observers);
        starts = List.copyOf(starts);
    }

    /** Runs every startup hook, in the order of the definitions. The first failure ends it. */
    void start() {
        starts.forEach(Runnable::run);
    }

    /** A function that the core wrote for a loop, a saga or an agent. Its arguments and its result are JSON. */
    @FunctionalInterface
    interface Generated {
        String run(Host host, String arguments) throws EffectUnknownException;
    }

    /** A compute or workflow, with the native types that a host converts to and from. */
    record Function<I, O>(
            Definition definition, Class<I> input, Class<O> output, WorkflowHandler<I, O> handler) {}

    /** Code that can have a policy. The policy is null exactly if the definition declares no rules. */
    sealed interface Ruled<T> {
        Definition definition();

        /** Reads what the policy judges from the JSON of the core. */
        T subject(String payload);

        /** What the definition declares about the policy. */
        RuleSet declared();

        Policy<T> policy();

        /** Evaluates the policy and rejects what the definition does not grant. */
        default List<Rule> rules(T subject) {
            List<Rule> rules = List.copyOf(policy().rules(subject));
            declared().check(definition(), rules);
            return rules;
        }
    }

    /** A decision. Its policy judges the row that its handler gets. */
    record Decider<I, O>(Decision<I, O> definition, DecisionHandler<I, O> handler, Policy<I> policy)
            implements Ruled<I> {
        @Override
        public I subject(String payload) {
            return Json.read(payload, definition.over().row());
        }

        @Override
        public RuleSet declared() {
            return definition.rules();
        }
    }

    /**
     * An action. The update, the lookup, the compensation and the undo are null exactly if the definition
     * declares none. The engine carries out an allocation, so that has a policy and no handler.
     */
    record Provider<T, R>(
            Action<T, R> definition,
            MeasuredActionHandler<T, R> create,
            MeasuredUpdateHandler<T, R> update,
            ActionHandler<T, R> lookup,
            CompensationHandler<R> compensate,
            UndoHandler<R> undo,
            Policy<T> policy)
            implements Ruled<T> {
        /** The code that makes the change, without its usage. */
        ActionHandler<T, R> apply() {
            return (request, target) -> create.handle(request, target).value();
        }

        /** What reverses the action for a saga, or null if nothing does. */
        CompensationHandler<R> reversal() {
            return compensate != null || undo == null ? compensate : undo::handle;
        }

        @Override
        public T subject(String payload) {
            return Json.read(payload, definition.target());
        }

        @Override
        public RuleSet declared() {
            return definition.rules();
        }
    }

    /**
     * Code that answers a question and changes nothing.
     *
     * @param <I> the question
     * @param <T> what the policy judges
     * @param <R> the answer
     */
    sealed interface Observer<I, T, R> extends Ruled<T> {
        I question(String arguments);

        Measured<R> answer(I question) throws Exception;

        /** Whether this is an answer for the caller. Otherwise it is a failure like any other exception. */
        boolean isAnswer(EffectRefusedException refused);

        /** Writes the canonical answer. A model needs the planner of the core for that. */
        String write(R answer, UnaryOperator<byte[]> planner);
    }

    /** An observable. Its policy judges the question. */
    record Asked<I, R>(Observable<I, R> definition, MeasuredObservationHandler<I, R> handler, Policy<I> policy)
            implements Observer<I, I, R> {
        @Override
        public I question(String arguments) {
            return Json.readArguments(arguments, definition.input());
        }

        @Override
        public Measured<R> answer(I question) throws Exception {
            return handler.handle(question);
        }

        @Override
        public boolean isAnswer(EffectRefusedException refused) {
            return refused instanceof ObservationFailedException;
        }

        @Override
        public String write(R answer, UnaryOperator<byte[]> planner) {
            return Json.write(answer, definition.output());
        }

        @Override
        public I subject(String payload) {
            return question(payload);
        }

        @Override
        public RuleSet declared() {
            return definition.rules();
        }
    }

    /** A model. Its policy judges who asks and how much the turn can use, and not what it says. */
    record Consulted(Model definition, MeasuredModelHandler handler, Policy<Turn> policy)
            implements Observer<ModelRequest, Turn, ModelReply> {
        @Override
        public ModelRequest question(String arguments) {
            return ModelRequest.read(arguments);
        }

        @Override
        public Measured<ModelReply> answer(ModelRequest question) throws Exception {
            return handler.reply(question);
        }

        @Override
        public boolean isAnswer(EffectRefusedException refused) {
            return true;
        }

        @Override
        public String write(ModelReply answer, UnaryOperator<byte[]> planner) {
            return answer.write(planner);
        }

        @Override
        public Turn subject(String payload) {
            String request = Json.items(payload).getFirst();
            var fields = Json.members(request);
            return new Turn(
                    Json.text(fields.get("account")),
                    Json.text(fields.get("agent")),
                    TokenBound.of(definition, request));
        }

        @Override
        public RuleSet declared() {
            return definition.rules();
        }
    }
}
