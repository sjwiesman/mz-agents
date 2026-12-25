package com.materialize.workflows;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import mz_workflows_contracts.ApplicationOuterClass;
import mz_workflows_contracts.RulesOuterClass;

/**
 * Describes rules, and the views, pools and counters that they use, as contract messages. An amount goes
 * out as it was written. The native core normalizes and checks everything here.
 */
final class RuleCodec {
    private RuleCodec() {}

    static ApplicationOuterClass.View view(View<?> view) {
        var out = ApplicationOuterClass.View.newBuilder()
                .setName(view.name())
                .setKeyColumn(view.keyColumn())
                .setRow(Schemas.schema(view.type()))
                .addAllLiveFields(view.liveFields());
        view.readiness().ifPresent(out::setReadiness);
        return out.build();
    }

    static ApplicationOuterClass.Pool pool(Pool pool) {
        var out = ApplicationOuterClass.Pool.newBuilder()
                .setName(pool.name())
                .setWindowMs(pool.windowMillis())
                .setReusable(pool.isReusable());
        if (pool.sampler() != null) {
            out.setSampledBy(pool.sampler().name());
        } else if (pool.over() == null) {
            out.setFixed(pool.limit());
        } else {
            var live = out.getLiveBuilder().setView(pool.over().name());
            if (pool.limitField() != null) {
                live.setField(pool.limitField());
            } else {
                live.setFixed(pool.limit());
            }
            if (pool.priceField() != null) {
                live.setPriceField(pool.priceField());
            }
        }
        return out.build();
    }

    static ApplicationOuterClass.Counter counter(Counter counter) {
        return ApplicationOuterClass.Counter.newBuilder()
                .setName(counter.name())
                .setWindowMs(counter.windowMillis())
                .build();
    }

    static RulesOuterClass.Rules rules(List<? extends Rule> rules) {
        var out = RulesOuterClass.Rules.newBuilder();
        for (Rule rule : rules) {
            out.addRules(rule(rule));
        }
        return out.build();
    }

    /** Every pool, counter and view that the rules read or change, each once and in the order of first use. */
    static Set<Definition> sources(List<? extends Rule> rules) {
        var found = new LinkedHashSet<Definition>();
        collect(found, rules);
        return found;
    }

    private static void collect(Set<Definition> found, List<? extends Rule> rules) {
        for (Rule rule : rules) {
            switch (rule) {
                case Rule.Check check -> {
                    collect(found, check.condition().excess());
                    collect(found, check.otherwise());
                }
                case Rule.Take take -> {
                    found.add(take.pool());
                    collect(found, take.units());
                    collect(found, take.otherwise());
                }
                case Rule.Add add -> {
                    found.add(add.pool());
                    collect(found, add.units());
                }
                case Rule.Count count -> found.add(count.counter());
            }
        }
    }

    private static void collect(Set<Definition> found, Amount amount) {
        amount.terms().forEach(term -> found.add(term.source()));
    }

    private static RulesOuterClass.Rule rule(Rule rule) {
        var out = RulesOuterClass.Rule.newBuilder();
        switch (rule) {
            case Rule.Check check -> out.getCheckBuilder()
                    .setAmount(amount(check.condition().excess()))
                    .setOnFailure(
                            check.waits()
                                    ? RulesOuterClass.Check.Failure.WAIT
                                    : RulesOuterClass.Check.Failure.REFUSE)
                    .addAllOtherwise(changes(check.otherwise()));
            case Rule.Take take -> out.getTakeBuilder()
                    .setPool(take.pool().name())
                    .setKey(take.key())
                    .setUnits(amount(take.units()))
                    .setEstimate(take.estimate())
                    .addAllOtherwise(changes(take.otherwise()));
            case Rule.Change change -> out.setAdd(change(change));
        }
        return out.build();
    }

    private static List<RulesOuterClass.Add> changes(List<Rule.Change> changes) {
        return changes.stream().map(RuleCodec::change).toList();
    }

    private static RulesOuterClass.Add change(Rule.Change change) {
        var out = RulesOuterClass.Add.newBuilder();
        switch (change) {
            case Rule.Add add -> out.setPool(add.pool().name())
                    .setKey(add.key())
                    .setUnits(amount(add.units()));
            case Rule.Count count -> out.setCounter(count.counter().name())
                    .setKey(count.key())
                    .setUnits(amount(Amount.of(count.n())))
                    .setWhen(count.when().orElse(""));
        }
        return out.build();
    }

    private static RulesOuterClass.Amount amount(Amount amount) {
        var out = RulesOuterClass.Amount.newBuilder().setConstant(amount.constant());
        for (Amount.Term term : amount.terms()) {
            var into = out.addTermsBuilder().setTimes(term.times());
            switch (term.kind()) {
                case LIVE -> into.getLiveBuilder()
                        .setView(term.source().name())
                        .setKey(term.key())
                        .setField(term.field());
                case USED -> into.setUsed(balance(term));
                case LEFT -> into.setLeft(balance(term));
                case COUNT -> into.setCount(balance(term));
            }
        }
        return out.build();
    }

    private static RulesOuterClass.Balance balance(Amount.Term term) {
        return RulesOuterClass.Balance.newBuilder()
                .setName(term.source().name())
                .setKey(term.key())
                .build();
    }
}
