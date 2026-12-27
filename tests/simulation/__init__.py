"""Run the real runtime, dataflow and SDK workers in one thread on a virtual clock, and break things.

    schedule.py      what happens in one run, as data: rows, workers, faults and their times
    clock.py         an event loop whose clock jumps to the next event, and a DDIR server without tasks
    materialize.py   stands in for Materialize: commits, a subscription and one timeline
    network.py       sockets with latency, and worker processes that crash, stall and babble
    shop.py          the application under test, its provider and what each row should come to
    run.py           one schedule in, broken properties out
    search.py        enumerate, search, replay and shrink from the command line

A run depends on nothing but its schedule. The same schedule gives the same journal in every process.
"""
