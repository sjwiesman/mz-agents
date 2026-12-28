package shipping;

import com.materialize.workflows.Action;
import com.materialize.workflows.ActionContext;
import com.materialize.workflows.Application;
import com.materialize.workflows.ApplicationDefinition;
import com.materialize.workflows.Arguments;
import com.materialize.workflows.Counter;
import com.materialize.workflows.EffectRefusedException;
import com.materialize.workflows.EffectUnknownException;
import com.materialize.workflows.Key;
import com.materialize.workflows.Live;
import com.materialize.workflows.Measured;
import com.materialize.workflows.Observable;
import com.materialize.workflows.ObservationFailedException;
import com.materialize.workflows.Place;
import com.materialize.workflows.Pool;
import com.materialize.workflows.RetryableException;
import com.materialize.workflows.Rule;
import com.materialize.workflows.View;
import com.materialize.workflows.WorkerProcess;
import com.materialize.workflows.Workflow;
import com.materialize.workflows.WorkflowContext;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

/** Ask for a price, book at a carrier and set a budget aside. */
public final class Providers {
    public record Request(String id, String zone, long units) {}

    public record Site(String zone, @Live long cents, @Live long price) {}

    /** The zone and the units are separate arguments on the wire. */
    @Arguments
    public record Question(String zone, long units) {}

    private static final View<Request> REQUESTS = View.of("app.requests", Request.class, "id");
    private static final View<Site> SITES = View.of("app.sites", Site.class, "zone");
    private static final Pool TOKENS =
            Pool.builder("tokens").limit(100).window(Duration.ofMinutes(1)).build();
    private static final Pool BUDGET =
            Pool.builder("budget").over(SITES).limit("cents").price("price").build();
    private static final Counter FAILURES = Counter.of("failures", Duration.ofSeconds(10));
    private static final Counter BOOKED = Counter.of("booked");

    private static final Observable<Question, Long> QUOTE = Observable.builder("quote", Question.class, Long.class)
            .version("2")
            .ttl(Duration.ofMinutes(1))
            .timeout(Duration.ofSeconds(5))
            .limitedBy(TOKENS, FAILURES)
            .place(Place.onArrival().defer(Duration.ofSeconds(1)).neverReserve())
            .build();
    private static final Action<Request, String> BOOK = Action.builder("book", Request.class, String.class)
            .key(Key.field("id"))
            .timeout(Duration.ofSeconds(5))
            .updatable()
            .undoable()
            .limitedBy(TOKENS, BOOKED)
            .build();
    private static final Action<Request, Request> RESERVE = Action.allocation("reserve", Request.class)
            .key(Key.field("id"))
            .limitedBy(BUDGET, SITES, BOOKED)
            .waitForRoom()
            .place(Place.onArrival().reserveAfter(Duration.ofSeconds(30)))
            .build();

    private static final Workflow<Request, Long> PRICE =
            Workflow.builder("price", REQUESTS, Long.class).observes(QUOTE).build();
    private static final Workflow<Request, String> INVOICE = Workflow.builder("invoice", REQUESTS, String.class)
            .reads(PRICE)
            .maintains(BOOK)
            .build();
    private static final Workflow<Request, String> STOW = Workflow.builder("stow", REQUESTS, String.class)
            .maintains(RESERVE)
            .commits(RESERVE)
            .build();
    private static final ApplicationDefinition DEFINITION =
            ApplicationDefinition.of("providers-1", PRICE, INVOICE, STOW);

    private Providers() {}

    private static Measured<Long> quote(Question question) throws ObservationFailedException, RetryableException {
        return switch (question.zone()) {
            case "closed" -> throw new ObservationFailedException("closed");
            case "busy" -> throw new RetryableException("busy");
            case "broken" -> throw new IllegalStateException("this text stays in the worker");
            default -> new Measured<>(question.units() * 4, question.units());
        };
    }

    private static Measured<String> book(ActionContext call, Request request)
            throws EffectRefusedException, RetryableException {
        return switch (request.zone()) {
            case "closed" -> throw new EffectRefusedException("closed");
            case "busy" -> throw new RetryableException("busy");
            default -> new Measured<>(call.key() + "/" + request.units(), request.units());
        };
    }

    private static Measured<String> change(ActionContext call, String receipt, Request request) {
        return new Measured<>(receipt + ">" + call.key() + "/" + request.units(), request.units());
    }

    private static void release(ActionContext call, String receipt) {
        if (!receipt.startsWith(call.key() + "/")) {
            throw new IllegalStateException("the receipt is for another booking");
        }
    }

    private static long price(WorkflowContext ctx, Request request) throws EffectUnknownException {
        try {
            return ctx.observe(QUOTE, new Question(request.zone(), request.units())).await();
        } catch (EffectRefusedException refused) {
            // Only -1 is right, because a question fails in its own way.
            return refused instanceof ObservationFailedException ? -1 : -2;
        }
    }

    private static String invoice(WorkflowContext ctx, Request request) throws EffectUnknownException {
        var cents = ctx.read(PRICE, request.id()).toOptional();
        if (cents.isEmpty()) {
            return "unpriced";
        }
        try {
            return ctx.maintain(BOOK, request).await() + "=" + cents.orElseThrow();
        } catch (EffectRefusedException refused) {
            return "refused";
        }
    }

    private static String stow(WorkflowContext ctx, Request request) throws EffectUnknownException {
        try {
            // The receipt of an allocation is its target.
            var held = ctx.maintain(RESERVE, request, Duration.ofMinutes(1)).await();
            return held.zone() + "/" + held.units();
        } catch (EffectRefusedException refused) {
            return "full";
        }
    }

    public static void main(String[] args) throws Exception {
        var path = Path.of(args[0]);
        if (args.length == 1) {
            Files.write(path, DEFINITION.buildArtifact());
            return;
        }
        var app = Application.builder(DEFINITION);
        app.bind(QUOTE)
                .rules(question -> List.of(
                        TOKENS.estimate(question.zone(), question.units() * 2),
                        Rule.waitFor(FAILURES.count(question.zone()).atMost(1)),
                        FAILURES.add(question.zone()).when("failed")))
                .handleMeasured(Providers::quote);
        app.bind(BOOK)
                .rules(request -> List.of(
                        TOKENS.estimate("book", request.units() * 2),
                        BOOKED.add(request.zone()).when("done")))
                .applyMeasured(Providers::book)
                .updateMeasured(Providers::change)
                .undo(Providers::release);
        app.bind(RESERVE)
                .rules(request -> List.of(
                        BUDGET.take(request.zone(), request.units()),
                        Rule.require(SITES.live(request.zone(), "price").atMost(100)),
                        Rule.require(BOOKED.count(request.zone()).atMost(9))));
        app.bind(PRICE).handle(Providers::price);
        app.bind(INVOICE).handle(Providers::invoice);
        app.bind(STOW).handle(Providers::stow);
        try (var worker = WorkerProcess.create(app.build(), Files.readAllBytes(path), URI.create(args[1]))) {
            worker.run();
        }
    }
}
