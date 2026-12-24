package com.materialize.workflows;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.Core;
import com.materialize.workflows.internal.Transport;
import com.materialize.workflows.internal.host.Abort;
import com.materialize.workflows.internal.host.Call;
import com.materialize.workflows.internal.host.Clock;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Complete;
import com.materialize.workflows.internal.host.Decide;
import com.materialize.workflows.internal.host.Declare;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.Pause;
import com.materialize.workflows.internal.host.PolicyResult;
import com.materialize.workflows.internal.host.ProviderResult;
import com.materialize.workflows.internal.host.Read;
import com.materialize.workflows.internal.host.Rejected;
import com.materialize.workflows.internal.host.Resume;
import com.materialize.workflows.internal.host.Run;
import com.materialize.workflows.internal.host.RunPolicy;
import com.materialize.workflows.internal.host.RunProvider;
import com.materialize.workflows.internal.host.Sleep;
import com.materialize.workflows.internal.host.Unwound;
import com.materialize.workflows.internal.host.Wait;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

/**
 * Drives one session of the core: it sends the frames, waits for replies and runs the callbacks that the
 * core asks for. The core makes every decision about the protocol.
 *
 * <p>One thread does all of this. A callback is a plain method call on it, and a compute that a callback
 * asks for is a nested call. So the Java stack is the stack of suspended callbacks. The core is never
 * active while a callback runs, because each step returns first.
 *
 * <p>Only the handler of an action has a thread of its own. It does I/O, and the session has to go on once
 * the timeout has passed.
 *
 * <p>{@link Stop} unwinds the callbacks. The core hears of the end of a session before that, so nothing
 * that runs during the unwinding can ask it for more.
 */
final class Session {
    private static final System.Logger LOG = System.getLogger(Session.class.getName());

    /** On the thread of an action handler, the thread of its session. That one waits for the handler. */
    static final ThreadLocal<Thread> SERVED = new ThreadLocal<>();

    /** Unwinds a callback. It is an Error so that {@code catch (Exception)} in a handler lets it pass. */
    private static final class Stop extends Error {
        private static final long serialVersionUID = 1L;

        Stop() {
            super("the invocation has ended", null, false, false);
        }
    }

    private final Application app;
    private final Core core;
    private final Transport transport;
    private final BooleanSupplier cancelled;
    private Thread owner;

    /** Has one thread for each run of an action handler. */
    private ExecutorService handlers;

    /** No step follows once this is set. */
    private boolean over;

    /** Why the session ended, or null after a cancellation. An IOException or a RuntimeException. */
    private Exception failure;

    /** Another thread cancels by making {@code cancelled} true and then interrupting the thread of this session. */
    Session(Application app, Core core, Transport transport, BooleanSupplier cancelled) {
        this.app = app;
        this.core = core;
        this.transport = transport;
        this.cancelled = cancelled;
    }

    /**
     * Serves assignments until the peer closes the connection between two of them or the session is
     * cancelled. Every handler has ended when it returns.
     *
     * @throws IOException if the connection is lost
     * @throws IllegalStateException if a callback or the core failed
     */
    void run() throws IOException {
        owner = Thread.currentThread();
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            handlers = threads;
            Output output = deliver(core.opened());
            while (true) {
                output = switch (output.getTransferCase()) {
                    case IDLE -> {
                        ByteString frame = receive();
                        if (frame == null) {
                            throw end(Abort.Reason.REASON_CANCELLED, null);
                        }
                        yield step(frame(frame));
                    }
                    case RUN -> invoke(output.getRun());
                    case PROVIDER -> provide(output.getProvider());
                    default -> throw defect(output);
                };
            }
        } catch (Stop stop) {
            switch (failure) {
                case null -> {}
                case IOException lost -> throw lost;
                default -> throw (RuntimeException) failure;
            }
        }
    }

    static IllegalStateException closed(Closed closed) {
        return new IllegalStateException("the core ended the session with " + closed.getCode() + ": " + closed.getMessage());
    }

    /** Asks the core for something and waits for the answer, which can take nested callbacks and a policy. */
    private Resume request(Reader context, Input input) {
        Output output = step(input);
        if (output.hasRejected()) {
            if (output.getRejected().getCode() == Rejected.Code.CODE_STOPPED) {
                context.stopped = true;
                throw new Stop();
            }
            // Nothing has changed, so the handler can catch this and go on.
            throw rejection(output);
        }
        while (true) {
            switch (output.getTransferCase()) {
                case AWAIT_REPLY -> {
                    ByteString frame = receive();
                    if (frame == null) {
                        throw end(
                                Abort.Reason.REASON_CANCELLED,
                                new IOException("the peer closed the connection during a job"));
                    }
                    output = step(frame(frame));
                }
                case RUN -> output = invoke(output.getRun());
                case POLICY -> output = authorize(output.getPolicy());
                case RESUME -> {
                    if (output.getResume().getToken() != context.token) {
                        throw defect(output);
                    }
                    return output.getResume();
                }
                case UNWIND -> {
                    if (output.getUnwind().getToken() != context.token) {
                        throw defect(output);
                    }
                    context.stopped = true;
                    throw new Stop();
                }
                default -> throw defect(output);
            }
        }
    }

    /** Runs a callback to its end, tells the core and returns its answer. */
    private Output invoke(Run run) {
        Callbacks.Function<?, ?> function = app.callbacks().functions().get(run.getFn());
        if (function != null) {
            var context = new Context(run.getToken());
            return finish(run, context, () -> complete(run, context, function));
        }
        Callbacks.Decider<?, ?> decision = app.callbacks().decisions().get(run.getFn());
        if (decision != null) {
            return decide(run, decision);
        }
        throw unbound("function " + run.getFn());
    }

    private static <I, O> Input complete(Run run, Context context, Callbacks.Function<I, O> function)
            throws EffectUnknownException {
        I input = function.definition() instanceof Compute
                ? Json.readArguments(run.getArgs(), function.input())
                : Json.read(run.getArgs(), function.input());
        String result = Json.write(function.handler().handle(context, input), function.output());
        return Input.newBuilder()
                .setComplete(Complete.newBuilder().setToken(run.getToken()).setResult(result))
                .build();
    }

    /** Runs a decision and then its policy, if the core asks for one. That ends the job. */
    private Output decide(Run run, Callbacks.Decider<?, ?> decision) {
        var context = new Reader(run.getToken());
        Output output = finish(run, context, () -> propose(run, context, decision));
        if (output.hasRejected()) {
            // The handler has returned, so it cannot catch this and propose something else.
            throw failed(run.getFn(), rejection(output));
        }
        if (!output.hasPolicy()) {
            return output;
        }
        RunPolicy policy = output.getPolicy();
        if (!policy.getDecision() || !policy.getName().equals(run.getFn()) || decision.policy() == null) {
            throw defect(output);
        }
        return evaluate(policy, decision);
    }

    private <I, O> Input propose(Run run, Reader context, Callbacks.Decider<I, O> decision) {
        Proposal<O> proposal = decision.handler().decide(context, Json.read(run.getArgs(), decision.subject()));
        Class<O> type = decision.definition().output();
        var end = Decide.newBuilder().setToken(run.getToken()).setResult(Json.write(proposal.result(), type));
        proposal.otherwise().ifPresent(other -> end.setOtherwise(Json.write(other, type)));
        proposal.deadline().ifPresent(time -> end.setDeadlineMs(Checks.epochMilliseconds("the deadline", time)));
        proposal.review().ifPresent(review -> {
            declared(review.view());
            var pending = end.getPendingBuilder()
                    .setSource(review.view().name())
                    .setAccept(review.accept());
            review.release().forEach((outcome, result) -> pending.putRelease(outcome, Json.write(result, type)));
            review.timeout().ifPresent(timeout -> pending.setTimeoutMs(timeout.toMillis()));
        });
        return Input.newBuilder().setDecide(end).build();
    }

    /** Runs a callback, which returns the input that ends it, and tells the core how it ended. */
    private Output finish(Run run, Reader context, Callable<Input> callback) {
        Input end = null;
        Throwable thrown = null;
        try {
            end = callback.call();
        } catch (Throwable any) {
            thrown = any;
        }
        // The state decides, and not what the handler threw. It can catch Stop, return or throw something else.
        if (over) {
            throw new Stop();
        }
        if (context.stopped) {
            if (thrown != null && !(thrown instanceof Stop)) {
                LOG.log(System.Logger.Level.WARNING, "cleanup in " + run.getFn() + " failed", thrown);
            }
            return step(Input.newBuilder()
                    .setUnwound(Unwound.newBuilder().setToken(run.getToken()))
                    .build());
        }
        if (thrown instanceof EffectUnknownException) {
            Output output = step(Input.newBuilder()
                    .setPause(Pause.newBuilder().setToken(run.getToken()))
                    .build());
            // The core rejects this if no await of the callback had an unknown outcome. Then it is a failure.
            if (!output.hasRejected()) {
                return output;
            }
        }
        if (thrown != null) {
            throw failed(run.getFn(), thrown);
        }
        return step(end);
    }

    /** Evaluates the policy for a request that the suspended callback has declared. */
    private Output authorize(RunPolicy run) {
        Callbacks.Provider<?, ?> provider = app.callbacks().actions().get(run.getName());
        if (run.getObservation() || run.getDecision() || provider == null || provider.policy() == null) {
            throw unbound("policy for " + run.getName());
        }
        return evaluate(run, provider);
    }

    /** Runs a policy on a fresh decoding, whatever a callback did to its own objects. */
    private Output evaluate(RunPolicy run, Callbacks.Ruled<?> ruled) {
        String what = "the policy of " + ruled.definition();
        ByteString rules;
        try {
            rules = rules(ruled, run.getPayload());
        } catch (Throwable thrown) {
            throw failed(what, thrown);
        }
        Output output = step(Input.newBuilder()
                .setPolicyResult(PolicyResult.newBuilder().setToken(run.getToken()).setRules(rules))
                .build());
        if (output.hasRejected()) {
            // The core still waits for valid rules, and a second evaluation would return the same ones.
            throw failed(what, rejection(output));
        }
        return output;
    }

    private static <T> ByteString rules(Callbacks.Ruled<T> ruled, String payload) {
        return Export.rules(ruled.rules(Json.read(payload, ruled.subject()))).toByteString();
    }

    /** Runs the handler of an action and reports how it ended. The core decides what that means. */
    private Output provide(RunProvider run) {
        Callbacks.Provider<?, ?> provider = app.callbacks().actions().get(run.getName());
        if (provider == null) {
            throw unbound("action " + run.getName());
        }
        return step(Input.newBuilder().setProviderResult(perform(run, provider)).build());
    }

    private <T, R> ProviderResult.Builder perform(RunProvider run, Callbacks.Provider<T, R> provider) {
        ActionHandler<T, R> handler = switch (run.getKind()) {
            case APPLY -> provider.apply();
            case LOOKUP -> provider.lookup();
            default -> null;
        };
        if (handler == null) {
            throw unbound(run.getKind() + " handler for " + run.getName());
        }
        T target;
        try {
            target = Json.read(run.getTarget(), provider.definition().target());
        } catch (RuntimeException unreadable) {
            // The handler has not started, so the outcome is not unknown.
            throw failed("the target of action " + run.getName(), unreadable);
        }
        var request = new ActionContext(run.getOperation(), run.getOwner(), run.getKey());
        var event = ProviderResult.newBuilder().setToken(run.getToken());
        Future<R> pending = handlers.submit(() -> {
            SERVED.set(owner);
            return handler.handle(request, target);
        });
        R receipt;
        try {
            receipt = pending.get(run.getTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException late) {
            pending.cancel(true);
            return event.setTimedOut(true);
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            throw interrupted(interrupted);
        } catch (ExecutionException ended) {
            return switch (ended.getCause()) {
                case EffectRefusedException refused -> event.setRefusal(reason(refused));
                case EffectUnknownException unknown -> event.setUnknown(reason(unknown));
                case Throwable other -> {
                    // The message could hold anything, so only the log gets it.
                    LOG.log(System.Logger.Level.WARNING, "the handler of action " + run.getName() + " failed", other);
                    yield event.setFailed(true);
                }
            };
        }
        try {
            return event.setReturned(Json.write(receipt, provider.definition().receipt()));
        } catch (RuntimeException invalid) {
            LOG.log(System.Logger.Level.WARNING, "action " + run.getName() + " returned an invalid receipt", invalid);
            return event.setInvalid(true);
        }
    }

    private static String reason(Exception problem) {
        return problem.getMessage() == null ? "" : problem.getMessage();
    }

    private Output step(Input input) {
        if (over) {
            throw new Stop();
        }
        if (cancelled.getAsBoolean()) {
            throw end(Abort.Reason.REASON_CANCELLED, null);
        }
        Output output;
        try {
            output = core.step(input);
        } catch (RuntimeException broken) {
            over = true;
            failure = broken;
            throw new Stop();
        }
        return deliver(output);
    }

    /** Sends the frames of an output in order. An output that ends the session does not come back. */
    private Output deliver(Output output) {
        if (output.hasClosed()) {
            over = true;
            failure = closed(output.getClosed());
        }
        try {
            for (ByteString frame : output.getFramesList()) {
                transport.send(frame);
            }
        } catch (IOException lost) {
            throw end(Abort.Reason.REASON_CANCELLED, lost);
        } catch (InterruptedException interrupted) {
            throw interrupted(interrupted);
        }
        if (over) {
            throw new Stop();
        }
        return output;
    }

    /** The next message, or null if the peer has closed the connection normally. */
    private ByteString receive() {
        try {
            return transport.receive();
        } catch (IOException lost) {
            throw end(Abort.Reason.REASON_CANCELLED, lost);
        } catch (InterruptedException interrupted) {
            throw interrupted(interrupted);
        }
    }

    /**
     * Ends the session in the core and returns the signal that unwinds the callbacks. Only the first reason
     * counts.
     */
    private Stop end(Abort.Reason reason, Exception cause) {
        if (!over) {
            over = true;
            failure = cause;
            try {
                Output last = core.step(
                        Input.newBuilder().setAbort(Abort.newBuilder().setReason(reason)).build());
                for (ByteString frame : last.getFramesList()) {
                    transport.send(frame);
                }
            } catch (IOException | InterruptedException | RuntimeException late) {
                // The cause is what matters. The last frame is a courtesy to the peer.
                LOG.log(System.Logger.Level.DEBUG, "could not report the end of a session", late);
            }
        }
        return new Stop();
    }

    /** Ends the session because code of the application failed. After a cancellation that is expected. */
    private Stop failed(String what, Throwable thrown) {
        return cancelled.getAsBoolean()
                ? end(Abort.Reason.REASON_CANCELLED, null)
                : end(Abort.Reason.REASON_HOST_FAILED, new IllegalStateException(what + " failed", thrown));
    }

    /** An interrupt without a cancellation comes from a handler, and is an error. */
    private Stop interrupted(InterruptedException interrupted) {
        return end(
                Abort.Reason.REASON_CANCELLED,
                cancelled.getAsBoolean() ? null : new IllegalStateException("the session was interrupted", interrupted));
    }

    private Stop unbound(String what) {
        return end(Abort.Reason.REASON_HOST_FAILED, new IllegalStateException(app.definition() + " has no " + what));
    }

    private Stop defect(Output output) {
        return end(
                Abort.Reason.REASON_HOST_FAILED,
                output.hasRejected()
                        ? rejection(output)
                        : new IllegalStateException("the core answered with an unexpected " + output.getTransferCase()));
    }

    private static IllegalStateException rejection(Output output) {
        Rejected rejected = output.getRejected();
        return new IllegalStateException(rejected.getCode() + ": " + rejected.getMessage());
    }

    private static Input frame(ByteString frame) {
        return Input.newBuilder().setFrame(frame).build();
    }

    /** Rejects a definition that only shares its name with one of the application. */
    private void declared(Definition definition) {
        if (!app.definition().contains(definition)) {
            throw new IllegalArgumentException(
                    app.definition() + ": this " + definition + " is not part of it. Use the constant that it declares");
        }
    }

    /**
     * What a decision can do. The core checks its token and its grants. It has a class of its own, so a
     * cast cannot turn it into a {@link WorkflowContext}.
     */
    private class Reader implements ReadContext {
        final long token;

        /** The core has asked this callback to unwind. */
        boolean stopped;

        Reader(long token) {
            this.token = token;
        }

        final void usable() {
            if (Thread.currentThread() != owner) {
                throw new IllegalStateException("only the thread that runs a handler can use its context");
            }
            if (over || stopped) {
                throw new Stop();
            }
        }

        @Override
        public <R> Optional<R> read(View<R> view, String key) {
            usable();
            declared(view);
            if (!Checks.unicode(key)) {
                throw new IllegalArgumentException(view + ": a key is valid Unicode");
            }
            var read = Read.newBuilder().setToken(token).setSource(view.name()).setKey(key);
            Resume answer = request(this, Input.newBuilder().setRead(read).build());
            return answer.hasValue() ? Optional.of(Json.read(answer.getValue(), view.row())) : Optional.empty();
        }
    }

    /** What a workflow or compute can do. */
    private final class Context extends Reader implements WorkflowContext {
        Context(long token) {
            super(token);
        }

        @Override
        public <I, O> O call(Compute<I, O> compute, I input) {
            return ask(compute, input, false);
        }

        @Override
        public <I, O> O freeze(Compute<I, O> compute, I input) {
            return ask(compute, input, true);
        }

        private <I, O> O ask(Compute<I, O> compute, I input, boolean freeze) {
            usable();
            declared(compute);
            var call = Call.newBuilder()
                    .setToken(token)
                    .setFn(compute.name())
                    .setArgs(Json.writeArguments(input, compute.input()))
                    .setFreeze(freeze);
            return Json.read(request(this, Input.newBuilder().setCall(call).build()).getValue(), compute.output());
        }

        @Override
        public <T, R> Effect<R> commit(Action<T, R> action, T target) {
            usable();
            declared(action);
            var declare = Declare.newBuilder()
                    .setToken(token)
                    .setAction(action.name())
                    .setTarget(Json.write(target, action.target()));
            long handle = request(this, Input.newBuilder().setDeclare(declare).build()).getHandle();
            return new Requested<>(this, action.receipt(), handle);
        }

        @Override
        public <R> List<R> awaitAll(List<? extends Effect<? extends R>> effects)
                throws EffectRefusedException, EffectUnknownException {
            usable();
            var wait = Wait.newBuilder().setToken(token);
            var receipts = new ArrayList<Class<? extends R>>();
            for (Effect<? extends R> effect : effects) {
                if (!(effect instanceof Requested<? extends R> request) || request.context() != this) {
                    throw new IllegalArgumentException("an effect belongs to the invocation that committed it");
                }
                wait.addHandles(request.handle());
                receipts.add(request.receipt());
            }
            if (receipts.isEmpty()) {
                return List.of();
            }
            Resume answer = request(this, Input.newBuilder().setWait(wait).build());
            if (answer.hasRefusal()) {
                throw new EffectRefusedException(answer.getRefusal());
            }
            if (answer.hasUnknown()) {
                throw new EffectUnknownException(answer.getUnknown());
            }
            var results = new ArrayList<R>();
            for (int i = 0; i < receipts.size(); i++) {
                results.add(Json.read(answer.getResults(i), receipts.get(i)));
            }
            return List.copyOf(results);
        }

        @Override
        public Instant readAt() {
            usable();
            var clock = Clock.newBuilder().setToken(token);
            return Instant.ofEpochMilli(
                    request(this, Input.newBuilder().setClock(clock).build()).getReadAtMs());
        }

        @Override
        public void sleepUntil(Instant time) {
            usable();
            var sleep = Sleep.newBuilder()
                    .setToken(token)
                    .setDeadlineMs(Checks.epochMilliseconds("the time to sleep until", time));
            request(this, Input.newBuilder().setSleep(sleep).build());
        }
    }

    /** A request under the handle that the core gave it. The core remembers the outcome for a repeated await. */
    private record Requested<R>(Context context, Class<R> receipt, long handle) implements Effect<R> {
        @Override
        public R await() throws EffectRefusedException, EffectUnknownException {
            return context.<R>awaitAll(List.of(this)).getFirst();
        }
    }
}
