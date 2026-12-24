package com.materialize.workflows;

/** A condition or change that the runtime applies when it admits a request. */
public sealed interface Rule {
    /**
     * Takes units from a pool.
     *
     * @param pool the pool
     * @param key the balance in the pool
     * @param units how many units
     */
    record Take(Pool pool, String key, long units) implements Rule {
        /** Checks the key and the units. */
        public Take {
            Checks.text(pool.toString(), "a key", key);
            Checks.number(pool.toString(), "the units", units);
        }
    }
}
