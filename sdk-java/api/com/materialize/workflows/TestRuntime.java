package com.materialize.workflows;

import com.google.protobuf.ByteString;
import com.materialize.workflows.WorkerTestKit.End;
import com.materialize.workflows.WorkerTestKit.Outcome;
import com.materialize.workflows.WorkerTestKit.Reply;
import com.materialize.workflows.WorkerTestKit.Request;
import com.materialize.workflows.WorkerTestKit.Responder;
import com.materialize.workflows.WorkerTestKit.Run;
import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.Transport;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import mz_workflows_contracts.protocol.Runtime;
import mz_workflows_contracts.protocol.Runtime.Act;
import mz_workflows_contracts.protocol.Runtime.Answer;
import mz_workflows_contracts.protocol.Runtime.AssignmentId;
import mz_workflows_contracts.protocol.Runtime.Batch;
import mz_workflows_contracts.protocol.Runtime.Declaration;
import mz_workflows_contracts.protocol.Runtime.Fact;
import mz_workflows_contracts.protocol.Runtime.Fetch;
import mz_workflows_contracts.protocol.Runtime.Final;
import mz_workflows_contracts.protocol.Runtime.Found;
import mz_workflows_contracts.protocol.Runtime.Frame;
import mz_workflows_contracts.protocol.Runtime.Invoke;
import mz_workflows_contracts.protocol.Runtime.Lookup;
import mz_workflows_contracts.protocol.Runtime.Observe;
import mz_workflows_contracts.protocol.Runtime.Query;
import mz_workflows_contracts.protocol.Runtime.Reference;
import mz_workflows_contracts.protocol.Runtime.Until;
import mz_workflows_contracts.protocol.Runtime.Values;

/**
 * The runtime's side of one job for {@link WorkerTestKit}, in memory. The session and the native core on the
 * other side are those of a worker.
 */
final class TestRuntime {
    /** Which handler of an action to call. */
    enum Change {
        APPLY,
        UPDATE,
        LOOKUP,
        UNDO
    }

    private static final String OPERATION = "test-operation";
    private static final String OWNER = "test-owner";

    private TestRuntime() {}

    static <R> Outcome<R> change(
            Application app,
            byte[] artifact,
            Action<?, ?> action,
            String target,
            Change change,
            String receipt,
            Class<R> result) {
        String key =
                PortableValues.identify(target, Schemas.schema(action.targetType()), action.key().identity());
        var act = Act.newBuilder()
                .setOwner(OWNER)
                .setAction(action.name())
                .setKey(key)
                .setOperation(OPERATION);
        if (change != Change.UNDO) {
            act.setTarget(target);
        }
        if (change == Change.UPDATE) {
            // Its presence is what makes this an update. The handler does not get it.
            act.setPrevious(target);
        }
        if (receipt != null) {
            act.setReceipt(receipt);
        }
        var job = frame(1);
        return handle(app, artifact, change == Change.LOOKUP ? job.setInquire(act) : job.setAct(act), result);
    }

    /** A reversal has a new operation ID. Its key identifies the successful request. */
    static Outcome<Void> compensate(
            Application app, byte[] artifact, Action<?, ?> action, String target, String receipt) {
        String acquired = Json.object(
                "operation", Json.quote(OPERATION),
                "receipt", Json.quote(receipt),
                "target", Json.quote(target));
        var reversal = Act.newBuilder()
                .setOwner(OWNER)
                .setAction(action.name() + Session.COMPENSATE)
                .setOperation("test-reversal")
                .setKey(OPERATION)
                .setTarget(acquired);
        return handle(app, artifact, frame(1).setAct(reversal), Void.class);
    }

    static <R> Outcome<R> observe(
            Application app, byte[] artifact, Observable<?, ?> observable, String arguments, Class<R> result) {
        var query = Query.newBuilder().setName(observable.name()).setArgs(arguments);
        return handle(app, artifact, frame(1).setObserve(Observe.newBuilder().setQuery(query)), result);
    }

    /** Assigns one provider job and reads the outcome that the core reports. */
    private static <R> Outcome<R> handle(Application app, byte[] artifact, Frame.Builder job, Class<R> result) {
        var peer = new Transport() {
            private ByteString assignment = job.build().toByteString();
            private Runtime.Outcome outcome;

            @Override
            public void send(ByteString message) throws IOException {
                var frame = Frame.parseFrom(message);
                if (frame.hasOutcome()) {
                    outcome = frame.getOutcome();
                }
            }

            @Override
            public ByteString receive() {
                ByteString next = assignment;
                assignment = null;
                return next;
            }

            @Override
            public void close() {}
        };
        try {
            serve(app, artifact, peer);
        } catch (IOException malformed) {
            throw new UncheckedIOException(malformed);
        }
        Runtime.Outcome outcome = peer.outcome;
        return switch (outcome.getStatusCase()) {
            case RESULT ->
                new Outcome.Returned<>(
                        Json.read(outcome.getResult(), result),
                        outcome.hasUsage() ? OptionalLong.of(outcome.getUsage()) : OptionalLong.empty());
            case REFUSAL -> new Outcome.Refused<>(outcome.getRefusal());
            case RETRYABLE -> new Outcome.Retryable<>(outcome.getRetryable());
            case UNKNOWN -> new Outcome.Unknown<>(outcome.getUnknown());
            case STATUS_NOT_SET -> throw new IllegalStateException("the core reported no outcome");
        };
    }

    private static void serve(Application app, byte[] artifact, Transport peer) throws IOException {
        try (var core = new NativeCore(artifact)) {
            new Session(app, core, peer, () -> false, Worker.MAX_CALL_BUDGET)
                    .rethrowing()
                    .run();
        }
    }

    private static Frame.Builder frame(long epoch) {
        return Frame.newBuilder()
                .setId("test")
                .setAssignment(AssignmentId.newBuilder().setSlot(1).setEpoch(epoch));
    }

    /**
     * Runs one function and what it calls. If the function freezes an answer or uses up the call budget, the
     * core ends the job there. This then assigns it again, as the runtime does, with the answers so far.
     */
    static final class Function implements Transport {
        private record Call(String function, String arguments) {}

        /** Reads the result of the function from its JSON. */
        interface Result<O> {
            O read(String json);
        }

        private final Application app;
        private final byte[] artifact;
        private final long epoch;
        private final Responder responder;
        private final Call root;

        /** Each distinct request by its kind, name and JSON, in order. */
        private final Map<List<String>, Request> requests = new LinkedHashMap<>();

        private final Map<List<String>, Reply> replies = new HashMap<>();
        private final Map<Call, String> answers = new HashMap<>();

        /** The declarations of the current job by ordinal. */
        private final Map<Integer, List<String>> declared = new HashMap<>();

        /** The running calls of the current job. */
        private final Deque<Call> stack = new ArrayDeque<>();

        /** The fact that waits for a reply, or null. */
        private Fact question;
        private int position;

        /** Whether to assign the function, for the first time or again. */
        private boolean assign = true;

        /** How many answers there were when the function was last assigned. */
        private int known = -1;

        /** The reads of the current job by the ID that the core repeats them under, and the latest of them. */
        private final Map<Integer, Request.Read> reads = new HashMap<>();

        private Request.Read latest;

        /** The read whose row the function cannot do without. */
        private Optional<Request.Read> missing = Optional.empty();

        private boolean paused;
        private Instant wakes;

        /** How the function itself ended in the latest job. */
        private Runtime.End end;

        /** What failed on this side of the connection. */
        private Throwable failure;

        Function(
                Application app,
                byte[] artifact,
                long epoch,
                Responder responder,
                String function,
                String arguments) {
            this.app = app;
            this.artifact = artifact;
            this.epoch = epoch;
            this.responder = responder;
            root = new Call(function, arguments);
        }

        <O> Run<O> run(Result<O> result) {
            serve();
            End<O> how = end.hasResult() ? new End.Finished<>(result.read(end.getResult())) : stopped();
            return ended(how);
        }

        <O> Run<Proposal<O>> decide(Decision<?, O> decision) {
            serve();
            End<Proposal<O>> how =
                    end.hasFinal() ? new End.Finished<>(proposal(decision.output(), end.getFinal())) : stopped();
            return ended(how);
        }

        private void serve() {
            try {
                TestRuntime.serve(app, artifact, this);
            } catch (IOException lost) {
                switch (failure) {
                    case RuntimeException problem -> throw problem;
                    case Error problem -> throw problem;
                    case InterruptedException interrupted -> {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("the responder was interrupted", interrupted);
                    }
                    case null, default -> throw new IllegalStateException("the responder failed", failure);
                }
            }
        }

        private <O> Run<O> ended(End<O> how) {
            return new Run<>(how, List.copyOf(requests.values()));
        }

        private <O> End<O> stopped() {
            if (paused) {
                return new End.Paused<>();
            }
            return wakes == null ? new End.Waiting<>(missing) : new End.Sleeping<>(wakes);
        }

        private <O> Proposal<O> proposal(Class<O> type, Final last) {
            var proposal = Proposal.of(Json.read(last.getResult(), type));
            if (last.hasOtherwise()) {
                proposal = proposal.otherwise(Json.read(last.getOtherwise(), type));
            }
            if (last.hasDeadlineMs()) {
                proposal = proposal.deadline(Instant.ofEpochMilli(last.getDeadlineMs()));
            }
            if (last.hasPending()) {
                Until until = last.getPending();
                var release = new HashMap<String, O>();
                until.getReleaseMap().forEach((outcome, json) -> release.put(outcome, Json.read(json, type)));
                View<?> view = named(app.definition().views(), until.getSource());
                var review = Review.of(view, until.getAccept(), release);
                proposal = proposal.review(
                        until.hasTimeoutMs() ? review.timeout(Duration.ofMillis(until.getTimeoutMs())) : review);
            }
            return proposal;
        }

        @Override
        public void send(ByteString message) throws IOException {
            try {
                var frame = Frame.parseFrom(message);
                if (frame.hasBatch()) {
                    take(frame.getBatch());
                }
            } catch (Exception | Error problem) {
                throw failed(problem);
            }
        }

        @Override
        public ByteString receive() throws IOException {
            try {
                Frame.Builder next = frame(epoch);
                if (question != null) {
                    Fact asked = question;
                    question = null;
                    if (asked.hasLookup()) {
                        next.setFound(found(asked.getLookup()));
                    } else {
                        next.setValues(values(asked.getFetch()).setReadId(position + 1));
                    }
                } else if (assign) {
                    next.setInvoke(assignment());
                } else {
                    return null;
                }
                return next.build().toByteString();
            } catch (Exception | Error problem) {
                throw failed(problem);
            }
        }

        @Override
        public void close() {}

        /** Ends the session as if the connection were lost, so no handler can catch the problem. */
        private IOException failed(Throwable problem) {
            failure = problem;
            return new IOException("the test failed", problem);
        }

        private Invoke.Builder assignment() {
            if (known == answers.size()) {
                throw new IllegalStateException(
                        root.function() + " nests more than " + Worker.MAX_CALL_BUDGET + " unfinished calls");
            }
            known = answers.size();
            assign = false;
            declared.clear();
            reads.clear();
            stack.push(root);
            return Invoke.newBuilder().setOwner(OWNER).setFn(root.function()).setArgs(root.arguments());
        }

        /** Takes facts in order. The position of a declaration in the job is its ID. */
        private void take(Batch batch) {
            int ordinal = Math.toIntExact(batch.getFirst());
            for (Fact fact : batch.getFactsList()) {
                switch (fact.getSiteCase()) {
                    case DECLARE -> declared.put(ordinal, declare(fact.getDeclare()));
                    case COMPENSATE -> declared.put(ordinal, reverse(declared.get(fact.getCompensate())));
                    case FETCH, LOOKUP -> {
                        question = fact;
                        position = ordinal;
                    }
                    case END -> end(fact.getEnd());
                    case REREAD -> latest = reads.get(fact.getReread());
                    // It repeats a call that the core has the answer to.
                    case REPEAT -> {}
                    case SITE_NOT_SET -> throw new IllegalStateException("the core sent an unknown fact");
                }
                ordinal++;
            }
        }

        private List<String> declare(Declaration declaration) {
            Action<?, ?> action = named(app.definition().actions(), declaration.getAction());
            Object target = Json.read(declaration.getPayload(), action.target());
            Request request;
            if (declaration.getKind().equals("commit")) {
                request = new Request.Commit(action, target);
            } else {
                Optional<Duration> promoteAfter = declaration.hasPromoteAfterMs()
                        ? Optional.of(Duration.ofMillis(declaration.getPromoteAfterMs()))
                        : Optional.empty();
                request = new Request.Hold(action, target, promoteAfter);
            }
            return add(List.of(declaration.getKind(), action.name(), declaration.getPayload()), request);
        }

        private List<String> reverse(List<String> step) {
            var commit = (Request.Commit) requests.get(step);
            return add(
                    List.of("reverse", step.get(1), step.get(2)),
                    new Request.Reversal(commit.action(), commit.target()));
        }

        private List<String> add(List<String> id, Request request) {
            requests.putIfAbsent(id, request);
            return id;
        }

        /** Ends the innermost call. A call that stops takes its callers with it. */
        private void end(Runtime.End how) {
            Call call = stack.pop();
            switch (how.getOutcomeCase()) {
                case RESULT -> answers.put(call, how.getResult());
                case DEADLINE_MS -> wakes = Instant.ofEpochMilli(how.getDeadlineMs());
                case PAUSED -> paused = true;
                case MISSING -> missing = Optional.of(latest);
                case STEP, GAP -> assign = true;
                case SUSPENDED, FINAL -> {}
                case OUTCOME_NOT_SET -> throw new IllegalStateException("the core ended a call without an outcome");
            }
            if (stack.isEmpty()) {
                end = how;
            }
        }

        /** Gives the answer to a call. Without one the core runs the call next. */
        private Found.Builder found(Lookup lookup) {
            var call = new Call(lookup.getFn(), lookup.getArgs());
            var found = Found.newBuilder();
            String answer = answers.get(call);
            if (answer == null) {
                stack.push(call);
            } else {
                found.setResult(answer);
                if (lookup.getStep()) {
                    return found.setSealed(true);
                }
            }
            // The core cites this if the function repeats the call. Nothing here reads it.
            return found.setReference(Reference.newBuilder().setPosition(position).setOccurrence("test-" + position));
        }

        /** Answers a read, or a wait for declarations and questions. */
        private Values.Builder values(Fetch fetch) throws Exception {
            if (!fetch.getSource().isEmpty()) {
                var read = new Request.Read(source(fetch.getSource()), fetch.getKey());
                latest = read;
                reads.put(position + 1, read);
                return row(read, reply(add(List.of("read", fetch.getSource(), fetch.getKey()), read)));
            }
            var values = Values.newBuilder();
            for (int ordinal : fetch.getEffectsList()) {
                values.addAnswers(answer(declared.get(ordinal)));
            }
            for (Query query : fetch.getObservationsList()) {
                values.addObservations(answer(ask(query.getName(), query.getArgs())));
            }
            return values;
        }

        private static Values.Builder row(Request.Read read, Reply reply) {
            var values = Values.newBuilder();
            return switch (reply.kind()) {
                case VALUE, JSON -> values.setPayload(encode(read, reply));
                case ABSENT -> values;
                case PENDING -> values.setBlocked(true);
                case REFUSED, UNKNOWN -> throw unfit(read, reply);
            };
        }

        /** An answer without a terminal is pending. */
        private Answer.Builder answer(List<String> id) throws Exception {
            Request request = requests.get(id);
            Reply reply = reply(id);
            var answer = Answer.newBuilder();
            return switch (reply.kind()) {
                // Only a saga looks at what it acquired. It reverses just those steps.
                case VALUE, JSON ->
                    answer.setResult(encode(request, reply)).setAcquired(request instanceof Request.Commit);
                case REFUSED -> answer.setRefusal((String) reply.content());
                case UNKNOWN -> answer.setUnknown((String) reply.content());
                case PENDING -> answer;
                case ABSENT -> throw unfit(request, reply);
            };
        }

        private List<String> ask(String name, String arguments) {
            Optional<Model> model = find(app.definition().models(), name);
            Request request;
            if (model.isPresent()) {
                request = new Request.Question(model.get(), ModelRequest.read(arguments));
            } else {
                Observable<?, ?> observable = named(app.definition().observables(), name);
                request = new Request.Question(observable, Json.readArguments(arguments, observable.input()));
            }
            return add(List.of("observe", name, arguments), request);
        }

        private Reply reply(List<String> id) throws Exception {
            Reply reply = replies.get(id);
            if (reply == null) {
                Request request = requests.get(id);
                reply = Objects.requireNonNull(
                        responder.answer(request), () -> "the responder returned null for " + request);
                replies.put(id, reply);
            }
            return reply;
        }

        /** The core writes the source of a result with this prefix, and a view without it. */
        private Definition source(String name) {
            return name.startsWith("@")
                    ? named(app.definition().functions(), name.substring(1))
                    : named(app.definition().views(), name);
        }

        private static String encode(Request request, Reply reply) {
            if (reply.kind() == Reply.Kind.JSON) {
                return PortableValues.canonical((String) reply.content());
            }
            Object value = reply.content();
            return switch (request) {
                case Request.Read read -> write(request, value, type(read));
                case Request.Commit commit -> write(request, value, commit.action().receipt());
                case Request.Hold hold -> write(request, value, hold.action().receipt());
                case Request.Reversal _ -> write(request, value, Void.class);
                case Request.Question asked -> {
                    if (asked.source() instanceof Observable<?, ?> observable) {
                        yield write(request, value, observable.output());
                    }
                    if (value instanceof ModelReply turn) {
                        yield turn.write(NativeCore::plan);
                    }
                    throw unfit(request, reply);
                }
            };
        }

        private static Class<?> type(Request.Read read) {
            return switch (read.source()) {
                case View<?> view -> view.row();
                case Workflow<?, ?> workflow -> workflow.output();
                case Decision<?, ?> decision when decision.page() != null ->
                    decision.output().getComponentType();
                case Decision<?, ?> decision -> decision.output();
                default -> throw new IllegalArgumentException(read + ": use Reply.json for its result");
            };
        }

        /** A responder returns Object, so check its declared type before reflecting on a record. */
        private static String write(Request request, Object value, Class<?> type) {
            try {
                if (!type.isPrimitive()) {
                    type.cast(value);
                }
                return Json.write(value, type);
            } catch (RuntimeException wrong) {
                throw new IllegalArgumentException(request + " needs a " + type.getTypeName(), wrong);
            }
        }

        private static IllegalArgumentException unfit(Request request, Reply reply) {
            return new IllegalArgumentException("the reply " + reply + " does not fit " + request);
        }
    }

    private static <D extends Definition> Optional<D> find(Collection<D> definitions, String name) {
        return definitions.stream()
                .filter(definition -> definition.name().equals(name))
                .findFirst();
    }

    private static <D extends Definition> D named(Collection<D> definitions, String name) {
        return find(definitions, name).orElseThrow();
    }
}
