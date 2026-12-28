import com.materialize.workflows.*;
import com.materialize.workflows.WorkerTestKit.End;
import com.materialize.workflows.WorkerTestKit.Reply;
import com.materialize.workflows.WorkerTestKit.Request;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.time.Instant;
import java.util.List;
import java.util.StringJoiner;

/** Replay the same provider histories as the TypeScript peer, on the native worker core. */
public class SdkSimulation {
    public record Order(String id) {}

    public record Alarm(String id, long due) {}

    private static Action<Order, String> step(String name) {
        return Action.builder(name, Order.class, String.class)
                .key(Key.field("id"))
                .compensable()
                .build();
    }

    public static void main(String[] args) throws Exception {
        var orders = View.of("app.orders", Order.class, "id");
        var pick = step("pick");
        var pack = step("pack");
        var send = step("send");
        var steps = List.of(pick, pack, send);
        var sell = Saga.builder("sell", orders, String.class).commits(pick, pack, send).build();
        var alarms = View.of("app.alarms", Alarm.class, "id");
        var wake = Workflow.builder("wake", orders, String.class).reads(alarms).build();
        var need = Workflow.builder("need", orders, String.class).reads(alarms).build();
        var app = Application.builder(ApplicationDefinition.of("campaign", sell, wake, need));
        app.bind(wake).handle((ctx, order) -> {
            var alarm = ctx.read(alarms, order.id()).toOptional();
            if (alarm.isEmpty()) return "absent";
            ctx.sleepUntil(Instant.ofEpochMilli(alarm.orElseThrow().due()));
            return "awake/" + ctx.readAt().toEpochMilli();
        });
        app.bind(need).handle((ctx, order) -> {
            var due = ctx.read(alarms, order.id()).orElseWait().due();
            ctx.sleepUntil(Instant.ofEpochMilli(due));
            return "awake/" + ctx.readAt().toEpochMilli();
        });
        app.bind(sell).handle((saga, order) -> {
            saga.commit(pick, order);
            saga.commit(pack, order);
            return saga.commit(send, order);
        });
        for (var action : steps) {
            app.bind(action).apply((ctx, order) -> "").compensate((ctx, receipt) -> {});
        }
        var kit = WorkerTestKit.of(app.build());
        var input = new BufferedReader(new InputStreamReader(System.in));
        String line;
        while ((line = input.readLine()) != null) {
            var fields = line.split(" ");
            var order = new Order(fields[0]);
            if (fields.length == 4) {
                var now = Instant.ofEpochMilli(Long.parseLong(fields[1]));
                var alarm = kit.at(now).answering(request -> switch (fields[2]) {
                    case "pending" -> Reply.pending();
                    case "absent" -> Reply.absent();
                    default -> Reply.of(new Alarm(order.id(), Long.parseLong(fields[2])));
                }).run(fields[3].equals("need") ? need : wake, order);
                if (!alarm.requests().equals(List.of(new Request.Read(alarms, order.id())))) {
                    throw new AssertionError(alarm.requests());
                }
                var status = switch (alarm.end()) {
                    case End.Waiting<?> w -> w.missing()
                            .map(read -> "missing/" + read.source().name() + "/" + read.key())
                            .orElse("waiting");
                    case End.Sleeping<?> s -> "sleeping/" + s.until().toEpochMilli();
                    case End.Finished<?> f -> alarm.result();
                    default -> throw new AssertionError(alarm.end());
                };
                System.out.println("read/" + order.id() + " " + status);
                continue;
            }
            var run = kit.answering(request -> {
                var undo = request instanceof Request.Reversal;
                var action = undo ? ((Request.Reversal) request).action() : ((Request.Commit) request).action();
                int index = steps.indexOf(action) + (undo ? 3 : 0);
                return switch (fields[1].charAt(index)) {
                    case 'p' -> Reply.pending();
                    case 'u' -> Reply.unknown("lost");
                    case 'r' -> Reply.refused("closed");
                    case 's' -> Reply.of(undo ? null : action.name() + "-" + order.id());
                    default -> throw new AssertionError(fields[1]);
                };
            }).run(sell, order);
            var trace = new StringJoiner(",");
            for (var request : run.requests()) {
                switch (request) {
                    case Request.Commit(var a, var t) -> trace.add("+" + a.name() + "/" + ((Order) t).id());
                    case Request.Reversal(var a, var t) -> trace.add("-" + a.name() + "/" + ((Order) t).id());
                    default -> throw new AssertionError(request);
                }
            }
            var outcome = switch (run.end()) {
                case End.Waiting<?> w -> "waiting";
                case End.Paused<?> p -> "paused";
                case End.Finished<?> f -> switch (run.result()) {
                    case SagaResult.Succeeded(var value) -> "succeeded/" + value;
                    case SagaResult.Compensated(var failed, var reason) -> "compensated/" + failed + "/" + reason;
                    case SagaResult.Blocked(var failed, var undo, var reason) ->
                            "blocked/" + failed + "/" + undo + "/" + reason;
                };
                default -> throw new AssertionError(run.end());
            };
            System.out.println(trace + " " + outcome);
        }
    }
}
