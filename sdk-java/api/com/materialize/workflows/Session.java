package com.materialize.workflows;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.Core;
import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.Transport;
import com.materialize.workflows.internal.host.Abort;
import com.materialize.workflows.internal.host.Answer;
import com.materialize.workflows.internal.host.Call;
import com.materialize.workflows.internal.host.Clock;
import com.materialize.workflows.internal.host.Closed;
import com.materialize.workflows.internal.host.Compensate;
import com.materialize.workflows.internal.host.Complete;
import com.materialize.workflows.internal.host.Decide;
import com.materialize.workflows.internal.host.Declare;
import com.materialize.workflows.internal.host.EnterTool;
import com.materialize.workflows.internal.host.Fail;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Inspect;
import com.materialize.workflows.internal.host.LeaveTool;
import com.materialize.workflows.internal.host.Left;
import com.materialize.workflows.internal.host.ObserveRequest;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.Pause;
import com.materialize.workflows.internal.host.PolicyResult;
import com.materialize.workflows.internal.host.ProviderResult;
import com.materialize.workflows.internal.host.Read;
import com.materialize.workflows.internal.host.Rejected;
import com.materialize.workflows.internal.host.Remembered;
import com.materialize.workflows.internal.host.Resume;
import com.materialize.workflows.internal.host.Run;
import com.materialize.workflows.internal.host.RunPolicy;
import com.materialize.workflows.internal.host.RunProvider;
import com.materialize.workflows.internal.host.Sleep;
import com.materialize.workflows.internal.host.Unwound;
import com.materialize.workflows.internal.host.Wait;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import mz_workflows_contracts.ApplicationOuterClass;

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
    private static final String LIBRARY = Session.class.getPackageName() + ".";

    /** Virtual threads share a few cores, so a handler that computes would hold up those of other workers. */
    private static final ThreadFactory HANDLERS =
            Thread.ofPlatform().daemon().name("mz-workflows-handler").factory();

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
    private final UnaryOperator<byte[]> planner;

    /** How many nested calls one assignment can run before a gap. Null leaves the number to the core. */
    private final Integer callBudget;

    private Thread owner;

    /** Has one thread for each run of an action handler. */
    private ExecutorService handlers;

    /** Whether there is a job. */
    private boolean working;

    /** No step follows once this is set. */
    private boolean over;

    /** Whether an error of a callback ends the session, so that a test in this process gets it. */
    private boolean rethrows;

    /** Why the session ended, or null after a cancellation. An IOException or a RuntimeException. */
    private Exception failure;

    /** Another thread cancels by making {@code cancelled} true and then interrupting the thread of this session. */
    Session(Application app, Core core, Transport transport, BooleanSupplier cancelled) {
        // A lambda loads the native core only once something has to be planned.
        this(app, core, transport, cancelled, request -> NativeCore.plan(request), null);
    }

    /** Gives every assignment a budget of 0 to 1024 nested calls. */
    Session(Application app, Core core, Transport transport, BooleanSupplier cancelled, int callBudget) {
        this(app, core, transport, cancelled, request -> NativeCore.plan(request), callBudget);
    }

    /** Uses another planner. It takes and returns the JSON of {@link Plan}. */
    Session(
            Application app,
            Core core,
            Transport transport,
            BooleanSupplier cancelled,
            UnaryOperator<byte[]> planner) {
        this(app, core, transport, cancelled, planner, null);
    }

    private Session(
            Application app,
            Core core,
            Transport transport,
            BooleanSupplier cancelled,
            UnaryOperator<byte[]> planner,
            Integer callBudget) {
        this.app = app;
        this.core = core;
        this.transport = transport;
        this.cancelled = cancelled;
        this.planner = planner;
        this.callBudget = callBudget;
    }

    /** Throws what a callback throws from {@link #run}. Otherwise the engine hears of it, and the session goes on. */
    Session rethrowing() {
        rethrows = true;
        return this;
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
        try (var threads = Executors.newThreadPerTaskExecutor(HANDLERS)) {
            handlers = threads;
            Output output = deliver(core.opened());
            while (true) {
                output = switch (output.getTransferCase()) {
                    case IDLE -> {
                        ByteString frame = receive();
                        if (frame == null) {
                            throw end(Abort.Reason.REASON_CANCELLED, null);
                        }
                        working = true;
                        transport.working(true);
                        yield step(callBudget == null
                                ? frame(frame)
                                : frame(frame).toBuilder().setCallBudget(callBudget).build());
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
            if (output.getRejected().getCode() == Rejected.Code.CODE_DECLINED) {
                throw new ToolException(output.getRejected().getMessage());
            }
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
        Callbacks.Generated generated = app.callbacks().generated().get(run.getFn());
        if (generated != null) {
            var context = new Context(run.getToken());
            return finish(run, context, () -> completed(run, generated.run(context, run.getArgs())));
        }
        throw unbound("function " + run.getFn());
    }

    private static <I, O> Input complete(Run run, Context context, Callbacks.Function<I, O> function)
            throws EffectUnknownException {
        I input = function.definition() instanceof Compute
                ? Json.readArguments(run.getArgs(), function.input())
                : Json.read(run.getArgs(), function.input());
        return completed(run, Json.write(function.handler().handle(context, input), function.output()));
    }

    private static Input completed(Run run, String result) {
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
            return raised(run.getToken(), run.getFn(), rejection(output));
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
        I row = decision.subject(run.getArgs());
        Page page = decision.definition().page();
        if (page != null) {
            PageKeys.check(page, run.getArgs(), row);
        }
        Proposal<O> proposal = decision.handler().decide(context, row);
        if (proposal == null) {
            throw new IllegalArgumentException(
                    decision.definition() + ": the handler returned null and not a Proposal, whose result can be null");
        }
        Class<O> type = decision.definition().output();
        var end = Decide.newBuilder().setToken(run.getToken()).setResult(Json.write(proposal.result(), type));
        proposal.otherwise().ifPresent(other -> end.setOtherwise(Json.write(other.result(), type)));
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
        return thrown == null ? step(end) : raised(run.getToken(), run.getFn(), thrown);
    }

    /**
     * Ends a callback that threw. On the same rows it would throw again, so the engine keeps the failure until one
     * of them changes, and this worker goes on with other jobs.
     */
    private Output raised(long token, String what, Throwable thrown) {
        if (rethrows || cancelled.getAsBoolean() || thrown instanceof VirtualMachineError) {
            throw failed(what, thrown);
        }
        // The message can hold data, so it stays in this process.
        LOG.log(System.Logger.Level.ERROR, what + " failed", thrown);
        return step(Input.newBuilder()
                .setFail(Fail.newBuilder().setToken(token).setReason(blame(thrown)))
                .build());
    }

    /** The type of an error and the line that threw it, without the message. */
    private static String blame(Throwable thrown) {
        String type = thrown.getClass().getSimpleName();
        for (StackTraceElement frame : thrown.getStackTrace()) {
            // Name a line of the application, even if the error comes from a library below it.
            String owner = frame.getClassName();
            if (!owner.startsWith("java.") && !owner.startsWith("jdk.") && !owner.startsWith(LIBRARY)) {
                return type + " at " + frame.getFileName() + ":" + frame.getLineNumber() + " in " + frame.getMethodName();
            }
        }
        return type;
    }

    /** Evaluates the policy for a request that the suspended callback has declared. */
    private Output authorize(RunPolicy run) {
        Callbacks.Ruled<?> ruled = run.getObservation()
                ? app.callbacks().observers().get(run.getName())
                : app.callbacks().actions().get(run.getName());
        if (run.getDecision() || ruled == null || ruled.policy() == null) {
            throw unbound("policy for " + run.getName());
        }
        return evaluate(run, ruled);
    }

    /** Runs a policy on a fresh decoding, whatever a callback did to its own objects. */
    private Output evaluate(RunPolicy run, Callbacks.Ruled<?> ruled) {
        String what = "the policy of " + ruled.definition();
        ByteString rules;
        try {
            rules = rules(ruled, run.getPayload());
        } catch (Throwable thrown) {
            return raised(run.getToken(), what, thrown);
        }
        Output output = step(Input.newBuilder()
                .setPolicyResult(PolicyResult.newBuilder().setToken(run.getToken()).setRules(rules))
                .build());
        if (output.hasRejected()) {
            // The core still waits for valid rules, and a second evaluation would return the same ones.
            return raised(run.getToken(), what, rejection(output));
        }
        return output;
    }

    private static <T> ByteString rules(Callbacks.Ruled<T> ruled, String payload) {
        return Export.rules(ruled.rules(ruled.subject(payload))).toByteString();
    }

    /** Code that does I/O, which refusals it can answer with, and how to write what it returns as JSON. */
    private record Service<R>(
            String what,
            Callable<Measured<R>> handler,
            Predicate<EffectRefusedException> refusal,
            Function<R, String> write) {}

    /** Runs the code behind a question or an action and reports how it ended. The core decides what that means. */
    private Output provide(RunProvider run) {
        return step(Input.newBuilder().setProviderResult(perform(run, service(run))).build());
    }

    private Service<?> service(RunProvider run) {
        String name = run.getName();
        if (run.getKind() == RunProvider.Kind.OBSERVE) {
            Callbacks.Observer<?, ?, ?> observer = app.callbacks().observers().get(name);
            if (observer == null) {
                throw unbound("observable or model " + name);
            }
            return question(run, observer);
        }
        Callbacks.Provider<?, ?> provider = app.callbacks().actions().get(name);
        if (provider != null) {
            return run.getKind() == RunProvider.Kind.UNDO ? undo(run, provider) : change(run, provider);
        }
        if (name.endsWith(COMPENSATE)) {
            provider = app.callbacks().actions().get(name.substring(0, name.length() - COMPENSATE.length()));
            if (provider != null && provider.reversal() != null) {
                return reversal(run, provider);
            }
        }
        throw unbound("action " + name);
    }

    private <I, R> Service<R> question(RunProvider run, Callbacks.Observer<I, ?, R> observer) {
        String what = observer.definition().toString();
        I question = decode("the request to " + what, () -> observer.question(run.getArgs()));
        return new Service<>(
                what, () -> observer.answer(question), observer::isAnswer, answer -> observer.write(answer, planner));
    }

    /** Reads what a handler gets. A failure here ends the session, because no handler has started. */
    private <V> V decode(String what, Supplier<V> value) {
        try {
            return value.get();
        } catch (RuntimeException unreadable) {
            throw failed(what, unreadable);
        }
    }

    /** A failed observation inside the handler of an action does not say that the action did nothing. */
    private static boolean isRefusal(EffectRefusedException refused) {
        return !(refused instanceof ObservationFailedException);
    }

    /** The core adds this to the name of an action for the action that reverses it. */
    static final String COMPENSATE = "$compensate";

    /** Its target has the target and the receipt of the original action, both as text. */
    private <T, R> Service<?> reversal(RunProvider run, Callbacks.Provider<T, R> provider) {
        Action<T, R> action = provider.definition();
        String what = "the reversal of " + action;
        var acquired = decode(what, () -> Json.members(run.getTarget()));
        R receipt = decode(what, () -> Json.read(Json.text(acquired.get("receipt")), action.receipt()));
        String key = decode(what, () -> PortableValues.identify(
                Json.text(acquired.get("target")), Schemas.schema(action.targetType()), action.key().identity()));
        return reversing(what, provider.reversal(), request(run, key), receipt);
    }

    /** Ends a hold. The core gives its receipt and no target. */
    private <R> Service<?> undo(RunProvider run, Callbacks.Provider<?, R> provider) {
        UndoHandler<R> handler = provider.undo();
        if (handler == null) {
            throw unbound("UNDO handler for " + run.getName());
        }
        String what = "the undo of " + provider.definition();
        R receipt = decode(what, () -> Json.read(run.getReceipt(), provider.definition().receipt()));
        return reversing(what, handler::handle, request(run, run.getKey()), receipt);
    }

    /** Code without a result, for which the core expects null. */
    private static <R> Service<Void> reversing(
            String what, CompensationHandler<R> handler, ActionContext request, R receipt) {
        return new Service<>(
                what,
                () -> {
                    handler.handle(request, receipt);
                    return Measured.unreported(null);
                },
                Session::isRefusal,
                _ -> "null");
    }

    private static ActionContext request(RunProvider run, String key) {
        return new ActionContext(run.getOperation(), run.getOwner(), key);
    }

    private <T, R> Service<R> change(RunProvider run, Callbacks.Provider<T, R> provider) {
        Object handler = switch (run.getKind()) {
            case APPLY -> provider.create();
            case UPDATE -> provider.update();
            case LOOKUP -> provider.lookup();
            default -> null;
        };
        if (handler == null) {
            throw unbound(run.getKind() + " handler for " + run.getName());
        }
        Action<T, R> action = provider.definition();
        T target = decode("the target of " + action, () -> Json.read(run.getTarget(), action.target()));
        var request = request(run, run.getKey());
        Callable<Measured<R>> call = switch (run.getKind()) {
            case UPDATE -> {
                R receipt = decode("the receipt of " + action, () -> Json.read(run.getReceipt(), action.receipt()));
                yield () -> provider.update().handle(request, receipt, target);
            }
            // The usage was settled with the call that this asks about.
            case LOOKUP -> () -> Measured.unreported(provider.lookup().handle(request, target));
            default -> () -> provider.create().handle(request, target);
        };
        return new Service<>(
                action.toString(), call, Session::isRefusal, receipt -> Json.write(receipt, action.receipt()));
    }

    private <R> ProviderResult.Builder perform(RunProvider run, Service<R> service) {
        var event = ProviderResult.newBuilder().setToken(run.getToken());
        Future<Measured<R>> pending = handlers.submit(() -> {
            SERVED.set(owner);
            return service.handler().call();
        });
        Measured<R> result;
        try {
            result = pending.get(run.getTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException late) {
            pending.cancel(true);
            return event.setTimedOut(true);
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            throw interrupted(interrupted);
        } catch (ExecutionException ended) {
            return switch (ended.getCause()) {
                case EffectRefusedException refused when service.refusal().test(refused) ->
                    event.setRefusal(reason(refused));
                case RetryableException passing -> event.setRetryable(reason(passing));
                case EffectUnknownException unknown -> event.setUnknown(reason(unknown));
                case TimeoutException _ -> event.setTimedOut(true);
                case Throwable other -> {
                    // The message could hold anything, so only the log gets it.
                    LOG.log(System.Logger.Level.WARNING, "the handler of " + service.what() + " failed", other);
                    yield event.setFailed(true);
                }
            };
        }
        try {
            // The usage counts even if the value is invalid.
            result.units().ifPresent(event::setUsage);
            return event.setReturned(service.write().apply(result.value()));
        } catch (RuntimeException invalid) {
            LOG.log(System.Logger.Level.WARNING, service.what() + " returned an invalid result", invalid);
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
        if (working && output.hasIdle()) {
            // The peer can close the connection as soon as it has the last frame. Whoever hears of the end only
            // after that would take the job for an interrupted one.
            working = false;
            transport.working(false);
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

    private static Host.Misuse rejection(Output output) {
        Rejected rejected = output.getRejected();
        return new Host.Misuse(rejected.getCode() + ": " + rejected.getMessage());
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
        public <R> Lookup<R> read(View<R> view, String key) {
            return read(view, view.name(), key, view.row());
        }

        @Override
        public <R> Lookup<R> read(Decision<?, R> decision, String key) {
            if (decision.page() != null) {
                throw new IllegalArgumentException(decision + ": it settles a page, so use readItem");
            }
            return read(decision, output(decision), key, decision.output());
        }

        @Override
        @SuppressWarnings("unchecked") // The components of an R[] have the class of R.
        public <R> Lookup<R> readItem(Decision<?, R[]> decision, String key) {
            if (decision.page() == null) {
                throw new IllegalArgumentException(decision + ": it settles no page, so use read");
            }
            var item = (Class<R>) decision.output().getComponentType();
            return read(decision, output(decision), key, item);
        }

        /** The core tells the result of a function from a view by this prefix. */
        static String output(Definition function) {
            return "@" + function.name();
        }

        final <R> Lookup<R> read(Definition from, String source, String key, Class<R> type) {
            return lookup(from, source, key, json -> Json.read(json, type));
        }

        /** Reads a row or a result now, and asks again if the handler turns out to need a missing one. */
        final <R> Lookup<R> lookup(Definition from, String source, String key, Function<String, R> decode) {
            usable();
            declared(from);
            if (!Checks.unicode(key)) {
                throw new IllegalArgumentException(from + ": a key is valid Unicode");
            }
            Resume answer = fetch(source, key, false);
            return new Lookup<>(
                    answer.hasValue(),
                    answer.hasValue() ? decode.apply(answer.getValue()) : null,
                    // The core remembers that there is none and unwinds the handler.
                    () -> decode.apply(fetch(source, key, true).getValue()));
        }

        private Resume fetch(String source, String key, boolean required) {
            usable();
            var read = Read.newBuilder()
                    .setToken(token)
                    .setSource(source)
                    .setKey(key)
                    .setRequired(required);
            return request(this, Input.newBuilder().setRead(read).build());
        }
    }

    /** What a workflow or compute can do, and the code that runs loops, sagas and agents. */
    private final class Context extends Reader implements Host {
        Context(long token) {
            super(token);
        }

        @Override
        public <R> Lookup<R> read(Workflow<?, R> workflow, String key) {
            return read(workflow, output(workflow), key, workflow.output());
        }

        @Override
        public <R> Lookup<SagaResult<R>> read(Saga<?, R> saga, String key) {
            return lookup(saga, output(saga), key, json -> SagaResults.read(json, saga.output()));
        }

        @Override
        public <R> Lookup<AgentRun<R>> read(Agent<?, R> agent, String key) {
            if (agent.over().isEmpty()) {
                throw new IllegalArgumentException(agent + ": it works on a case, so run it");
            }
            return lookup(agent, output(agent), key, json -> AgentRuns.read(json, agent.output()));
        }

        @Override
        public <I, O> O call(Compute<I, O> compute, I input) {
            return ask(compute, input, false);
        }

        @Override
        public <I, R> Effect<R> observe(Observable<I, R> observable, I input) {
            usable();
            declared(observable);
            String arguments = Json.writeArguments(input, observable.input());
            return new Requested<>(this, observable.output(), question(observable.name(), arguments));
        }

        @Override
        public <I, O> O freeze(Compute<I, O> compute, I input) {
            return ask(compute, input, true);
        }

        private <I, O> O ask(Compute<I, O> compute, I input, boolean freeze) {
            usable();
            declared(compute);
            return Json.read(
                    invoke(compute.name(), Json.writeArguments(input, compute.input()), freeze), compute.output());
        }

        private String invoke(String function, String arguments, boolean freeze) {
            var call = Call.newBuilder()
                    .setToken(token)
                    .setFn(function)
                    .setArgs(arguments)
                    .setFreeze(freeze);
            return request(this, Input.newBuilder().setCall(call).build()).getValue();
        }

        @Override
        public String invoke(String function, String arguments) {
            usable();
            return invoke(function, arguments, false);
        }

        @Override
        public <S, I> S loop(Loop<S, I> loop, S initial, I input) {
            usable();
            declared(loop);
            String state = Json.write(initial, loop.state());
            return Json.read(Loops.run(this, loop.name(), state, Json.write(input, loop.input())), loop.state());
        }

        @Override
        public <C, O> AgentRun<O> run(Agent<C, O> agent, C subject, String prompt) {
            return run(agent, subject, prompt, false);
        }

        @Override
        public <C, O> AgentRun<O> freeze(Agent<C, O> agent, C subject, String prompt) {
            return run(agent, subject, prompt, true);
        }

        private <C, O> AgentRun<O> run(Agent<C, O> agent, C subject, String prompt, boolean freeze) {
            usable();
            declared(agent);
            if (agent.over().isPresent()) {
                throw new IllegalArgumentException(agent + ": it works on a view, so read its run");
            }
            String arguments = Json.array(Json.write(subject, agent.subject()), Json.quote(prompt));
            return AgentRuns.read(invoke(agent.name(), arguments, freeze), agent.output());
        }

        @Override
        public Plan plan(String machine, String start) {
            return new Plan(machine, planner, start);
        }

        @Override
        public <T, R> Effect<R> commit(Action<T, R> action, T target) {
            return new Requested<>(this, action.receipt(), declare(action, target));
        }

        @Override
        public <T> long declare(Action<T, ?> action, T target) {
            return declare(action, target, Declare.newBuilder());
        }

        @Override
        public <T, R> Effect<R> maintain(Action<T, R> action, T target) {
            var hold = Declare.newBuilder().setMaintain(true);
            return new Requested<>(this, action.receipt(), declare(action, target, hold));
        }

        @Override
        public <T, R> Effect<R> maintain(Action<T, R> action, T target, Duration promoteAfter) {
            var hold = Declare.newBuilder()
                    .setMaintain(true)
                    .setPromoteAfterMs(Checks.milliseconds(action.toString(), "the promotion delay", promoteAfter));
            return new Requested<>(this, action.receipt(), declare(action, target, hold));
        }

        private <T> long declare(Action<T, ?> action, T target, Declare.Builder declare) {
            usable();
            declared(action);
            declare.setToken(token).setAction(action.name()).setTarget(Json.write(target, action.target()));
            return request(this, Input.newBuilder().setDeclare(declare).build()).getHandle();
        }

        @Override
        public long compensate(long handle) {
            usable();
            var compensate = Compensate.newBuilder().setToken(token).setHandle(handle);
            return request(this, Input.newBuilder().setCompensate(compensate).build())
                    .getHandle();
        }

        @Override
        public Answer settle(long handle) {
            await(handle);
            return inspect(handle);
        }

        /** What is known about a request. It has no terminal before a wait has brought one. */
        Answer inspect(long handle) {
            usable();
            var inspect = Inspect.newBuilder().setToken(token).setHandle(handle);
            return request(this, Input.newBuilder().setInspect(inspect).build()).getAnswer();
        }

        @Override
        public String observe(String name, String arguments) throws EffectRefusedException, EffectUnknownException {
            usable();
            return result(question(name, arguments));
        }

        /** Registers a question and returns its handle. The core asks it in the first wait for the handle. */
        private long question(String name, String arguments) {
            var observe = ObserveRequest.newBuilder().setToken(token).setName(name).setArgs(arguments);
            return request(this, Input.newBuilder().setObserve(observe).build()).getHandle();
        }

        /** Waits for one request. The outcome can be a failure. */
        private Resume await(long handle) {
            usable();
            var wait = Wait.newBuilder().setToken(token).addHandles(handle);
            return request(this, Input.newBuilder().setWait(wait).build());
        }

        /** Waits for one request and returns the JSON of its result. */
        private String result(long handle) throws EffectRefusedException, EffectUnknownException {
            Resume answer = await(handle);
            check(answer);
            return answer.getResults(0);
        }

        @Override
        public <R> R await(long handle, Class<R> receipt) throws EffectRefusedException, EffectUnknownException {
            return Json.read(result(handle), receipt);
        }

        private static void check(Resume answer) throws EffectRefusedException, EffectUnknownException {
            if (answer.hasRefusal()) {
                throw answer.getObservationFailed()
                        ? new ObservationFailedException(answer.getRefusal())
                        : new EffectRefusedException(answer.getRefusal());
            }
            if (answer.hasUnknown()) {
                throw new EffectUnknownException(answer.getUnknown());
            }
        }

        @Override
        public void enter(ApplicationOuterClass.Function tool, Map<String, Remembered> effects) {
            usable();
            var enter = EnterTool.newBuilder()
                    .setToken(token)
                    .setFunction(tool.toByteString())
                    .putAllEffects(effects);
            request(this, Input.newBuilder().setEnterTool(enter).build());
        }

        @Override
        public Left leave() {
            usable();
            var leave = LeaveTool.newBuilder().setToken(token);
            return request(this, Input.newBuilder().setLeaveTool(leave).build()).getLeft();
        }

        @Override
        public <R> List<R> awaitAll(List<? extends Effect<? extends R>> effects)
                throws EffectRefusedException, EffectUnknownException {
            usable();
            var wait = Wait.newBuilder().setToken(token);
            var receipts = new ArrayList<Class<? extends R>>();
            for (Effect<? extends R> effect : effects) {
                Requested<? extends R> request = own(effect);
                wait.addHandles(request.handle());
                receipts.add(request.receipt());
            }
            if (receipts.isEmpty()) {
                return List.of();
            }
            Resume answer = request(this, Input.newBuilder().setWait(wait).build());
            check(answer);
            var results = new ArrayList<R>();
            for (int i = 0; i < receipts.size(); i++) {
                results.add(Json.read(answer.getResults(i), receipts.get(i)));
            }
            // Unlike List.copyOf this takes the null of an action without a receipt.
            return results.stream().toList();
        }

        @Override
        public void awaitAll(Effect<?>... effects) throws EffectRefusedException, EffectUnknownException {
            this.<Object>awaitAll(List.of(effects));
        }

        @Override
        public <R> Optional<Effect.Outcome<R>> outcome(long handle, Class<R> receipt) {
            Answer answer = inspect(handle);
            return switch (answer.getTerminalCase()) {
                case RESULT -> Optional.of(new Effect.Returned<>(Json.read(answer.getResult(), receipt)));
                case REFUSAL -> Optional.of(new Effect.Refused<>(answer.getRefusal()));
                case UNKNOWN -> Optional.of(new Effect.Unknown<>(answer.getUnknown()));
                case TERMINAL_NOT_SET -> Optional.empty();
            };
        }

        private <R> Requested<R> own(Effect<R> effect) {
            if (effect instanceof Requested<R> request && request.host() == this) {
                return request;
            }
            throw new IllegalArgumentException("an effect belongs to the invocation that asked for it");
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

    /**
     * A request under the handle that the core gave it. The core remembers the outcome for a repeated await.
     * It also rejects a handle whose invocation is not in control.
     */
    record Requested<R>(Host host, Class<R> receipt, long handle) implements Effect<R> {
        @Override
        public R await() throws EffectRefusedException, EffectUnknownException {
            return host.await(handle, receipt);
        }

        @Override
        public Optional<Outcome<R>> outcome() {
            return host.outcome(handle, receipt);
        }
    }
}
