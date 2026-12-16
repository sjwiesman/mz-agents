"""Three business policies assembled from the same pair operations."""

from .plan import Plan


def collections() -> Plan:
    p = Plan()
    missed = p.input("missed", "customer", "promise")
    cures = p.input("cures", "customer", "clearance")
    prior = p.state("customer", "promise")

    # A cure clears even the misses first seen on that cut.
    strikes = prior.union(missed.entered()).without_keys(cures.entered())
    prior.set(strikes)
    p.output("review", strikes.at_least(2))
    return p


def trading() -> Plan:
    p = Plan()
    breaches = p.input("breaches", "desk", "incident")
    releases = p.input("releases", "desk", "authorization")
    links = p.input("links", "desk", "desk")
    prior = p.state("desk", "incident")

    # A live breach wins over release. Only the original desk latches.
    halted = prior.without_keys(releases.entered()).union(breaches)
    prior.set(halted)
    affected = halted.reverse().expand(links)
    p.output("blocks", affected.reverse())
    return p


def quality() -> Plan:
    p = Plan()
    facts = p.input("facts", "shipment", "trait")
    rules = p.input("rules", "trait", "trait")
    targets = p.input("targets", "trait", "test")
    dispatch = p.input("dispatch", "shipment", "lot")
    checked = p.input("checked", "shipment", "inspection")
    defects = p.input("defects", "shipment", "trait")

    scope = p.input("scope", "trait", "bulletin")

    # Trace the candidate program backwards from the test. A declared
    # source line without a path can never trigger a prediction by itself.
    covered = targets.reverse().expand(rules.reverse()).reverse()
    p.output("gaps", scope.without_keys(covered))

    # A rule's consequence may itself be the premise of another rule.
    risks = facts.expand(rules).reverse().where_keys(targets).reverse()
    p.output("live", risks)

    # Enroll once per shipment, including the shipments with no forecast.
    # Dispatch and inspection are permanent facts. A same-cut label is too late to predict.
    enrolled = p.state("shipment", "lot")
    forecasts = p.state("shipment", "trait")
    fresh = dispatch.without_keys(enrolled).without_keys(checked)
    cohort = enrolled.union(fresh)
    frozen = forecasts.union(risks.where_keys(fresh))
    enrolled.set(cohort)
    forecasts.set(frozen)

    scored = cohort.where_keys(checked)
    p.output("scored", scored)
    p.output("forecast", frozen)
    p.output("misses", defects.where_keys(scored).minus(frozen))
    p.output("false_alarms", frozen.where_keys(scored).minus(defects))
    return p
