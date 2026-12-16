"""Compile a bounded family of typed incident rules into one DDIR program."""

from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).parent


@dataclass(frozen=True)
class IncidentRule:
    """Inputs are temperatures by sensor, gaps by sensor and shipments by sensor."""

    enter: int
    clear_below: int
    report_after: int

    def program(self):
        if any(type(n) is not int or not 0 <= n < 2**31 for n in (self.enter, self.clear_below, self.report_after)):
            raise ValueError("invalid threshold or duration")
        if self.clear_below >= self.enter or not self.report_after:
            raise ValueError("need hysteresis and positive duration")

        def load(name):
            return (ROOT / f"{name}.ddp").read_text()

        # The rule offers no raw expression or callback surface. Each port
        # has a fixed type. Only bounded integer literals are substituted.
        return "\n".join(
            (
                """let now = input 0 : ((),int);
            let readings = input 1 : (int,int);
            let gaps = input 2 : (int,());
            let shipments = input 3 : (int,(int,int));""",
                load("latch")
                .replace("ge(v, 90)", f"ge(v, {self.enter})")
                .replace("lt(v, 70)", f"lt(v, {self.clear_below})"),
                """let present = readings | map((i,_) -> (i,()));
            let missing = high(i,_) * !present(i,_) |- (i,());
            let unknown = missing + gaps | distinct;
            let members = high(i,_) * readings(i,v) |- (i,v);""",
                load("episodes"),
                "let watch = active(i,(start,_,_)) |- (i,start);",
                load("stable").replace("DURATION", str(self.report_after)),
                load("incident").replace("DURATION", str(self.report_after)),
            )
        )
