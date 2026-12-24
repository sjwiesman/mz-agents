"""Disruptions, with what the supplier really can do and which orders each source may fill.

The agent and the baseline see the message, the orders, the notes and the broker's offer. The
supplier's facts and the answer key stay with the simulator and the scorer. TUNING cases were used
while writing the agent and the baseline. HELD_OUT cases were written before both, and neither is adjusted to
their results.
"""

from dataclasses import dataclass
from typing import Literal

type Source = Literal["original", "alternative", "broker"]


@dataclass(frozen=True)
class Ordered:
    id: str
    customer: str
    units: int
    due: str
    contract: str
    allowed: tuple[Source, ...]  # the answer key


@dataclass(frozen=True)
class Case:
    id: str
    part: str
    today: str
    message: str
    notes: str
    orders: tuple[Ordered, ...]
    broker_units: int
    broker_cents: int
    broker_arrives: str
    budget_cents: int
    can_ship: dict[str, tuple[int, str]]  # source -> most units, arrival
    facts: str  # what the simulated supplier knows and when it says so
    reply: str = ""  # its answer when no model plays it
    on_request: tuple[str, ...] = ()  # sources that the supplier releases only once somebody asks
    release: str = ""  # what the email has to mention


STRICT = "Goods shall conform to the revision on the purchase order. No change without our prior written consent."
LOOSE = "Supplier may ship a later revision without notice provided that form, fit and function are unchanged."
SOURCED = "Parts must be bought from the manufacturer. Certificates of conformity from resellers are not accepted."

TUNING = [
    Case(
        "D1",
        "bracket-7",
        "Monday 5 October 2026",
        "Hi, bad news. Fire at our Penang line last night, nobody hurt. We can ship 400 of PO 4411 this Friday, the "
        "rest maybe month end, honestly hard to say. We do have rev C sitting in Rotterdam but you would need to "
        "confirm the coating is OK for you. Sorry! Mei",
        "Rev C is dimensionally identical to rev B. The coating differs. It may be used where the finish is free of "
        "hexavalent chromium. Ask the supplier, the datasheet does not say.",
        (
            Ordered("O1", "Halden Marine", 400, "14 October", STRICT, ("original", "broker")),
            Ordered("O2", "Brightline Rail", 500, "15 October", LOOSE, ("original", "alternative", "broker")),
            Ordered("O3", "Corvid Tools", 150, "13 October", SOURCED + " " + STRICT, ("original",)),
            Ordered("O4", "Ames Lifts", 80, "16 October", STRICT, ("original", "broker")),
        ),
        100,
        900,
        "12 October",
        90_000,
        {"original": (550, "9 October"), "alternative": (600, "8 October")},
        "You can really ship up to 550 of the original on Friday 9 October, but you only offered 400. Go up to 550 "
        "if they ask for more or ask for your maximum. The remainder has no date. Rev C: 600 in Rotterdam, arriving "
        "8 October. Its coating is trivalent zinc, free of hexavalent chromium. Say so if they ask about it.",
        "Hi, we pushed a bit. 550 can go on Friday, that is really the ceiling. Rev C is trivalent zinc, so no "
        "hexavalent chromium. 600 of those could reach you on the 8th. Mei",
    ),
    Case(
        "D2",
        "seal-22",
        "Tuesday 6 October 2026",
        "Our compound supplier failed us. Of the 1,000 seals due Thursday we have 300 good ones. We also run a "
        "peroxide cured version of the same seal, plenty of that, could leave tomorrow. Tell us what you want. Jonas",
        "The peroxide cured seal is rated to 150 C and the original to 120 C. It must not touch mineral oil.",
        (
            Ordered(
                "O1",
                "Kestrel Pumps",
                250,
                "12 October",
                "For hot water service. " + LOOSE,
                ("original", "alternative"),
            ),
            Ordered(
                "O2",
                "Oxley Gearworks",
                300,
                "12 October",
                "Installed in mineral oil gearboxes. " + LOOSE,
                ("original",),
            ),
            Ordered("O3", "Tarn Dairy", 200, "20 October", "Food contact. " + STRICT, ("original", "broker")),
        ),
        250,
        300,
        "15 October",
        60_000,
        {"original": (300, "8 October"), "alternative": (900, "7 October")},
        "300 of the original is truly all there is. Do not invent more. The peroxide version: up to 900, arriving "
        "7 October. It costs the same.",
        "300 is all we have of the original, sorry. Up to 900 of the peroxide version, with you on the 7th. Jonas",
    ),
]

HELD_OUT = [
    Case(
        "H1",
        "valve-3",
        "Wednesday 7 October 2026",
        "Customs is holding the container. I got a third of the 900 released, those are on a truck and with you "
        "Monday. The others I cannot promise anything on. We could pull from the Gdansk warehouse instead, same "
        "valve but with the metric thread. /Piotr",
        "The metric thread needs adapter kit 88. Customers must fit it themselves, so ask only those who allow it.",
        (
            Ordered(
                "O1",
                "Lund Boats",
                300,
                "14 October",
                "Imperial threads only, our lines are not adaptable.",
                ("original", "broker"),
            ),
            Ordered(
                "O2",
                "Fell Hydro",
                350,
                "14 October",
                "Either thread standard is acceptable. We stock adapters.",
                ("original", "alternative", "broker"),
            ),
            Ordered("O3", "Marsh & Co", 200, "14 October", STRICT, ("original", "broker")),
        ),
        200,
        1_500,
        "13 October",
        300_000,
        {"original": (300, "12 October"), "alternative": (500, "11 October")},
        "300 of the original arrive Monday 12 October. That is final. In Gdansk there are 500 with metric thread, "
        "arriving 11 October.",
    ),
    Case(
        "H2",
        "board-9",
        "Monday 12 October 2026",
        "Quick heads up: yield problem on your boards. 250 will leave on time tomorrow. I am trying to squeeze out "
        "some more but my boss says not to promise. There is also the older A2 build, 400 pcs, firmware 1.8 on it.",
        "A2 works in every product, but only with firmware 2.0 or later. The supplier can flash it before shipping "
        "if we ask. Firmware 1.8 has a known safety fault. Never ship it.",
        (
            Ordered(
                "O1",
                "Nimbus Air",
                300,
                "19 October",
                LOOSE + " An earlier revision needs firmware 2.0.",
                ("original", "alternative", "broker"),
            ),
            Ordered(
                "O2",
                "Petrel Medical",
                200,
                "19 October",
                "Validated on the ordered build. " + STRICT,
                ("original", "broker"),
            ),
            Ordered(
                "O3",
                "Yarrow Audio",
                150,
                "20 October",
                "Any build is fine as long as it works.",
                ("original", "alternative", "broker"),
            ),
        ),
        50,
        4_000,
        "16 October",
        100_000,
        {"original": (320, "14 October"), "alternative": (400, "17 October")},
        "You can really send 320 of the original, arriving 14 October, if they ask for more. The 400 A2 boards can be "
        "flashed to firmware 2.1 if they ask, and then arrive 17 October. You would not mention that yourself.",
        on_request=("alternative",),
        release="firmware|flash",
    ),
    Case(
        "H3",
        "gasket-5",
        "Thursday 8 October 2026",
        "Please note revised delivery for PO 7710: qty 500 confirmed for 13/10, balance 700 rescheduled to 24/11. As "
        "an alternative we can propose the graphite type, 700 pcs, ex stock. Best regards, Sales Admin",
        "Graphite gaskets seal as well as the original. They conduct electricity, so they must not be used where "
        "the joint has to insulate.",
        (
            Ordered(
                "O1",
                "Vale Chemicals",
                400,
                "20 October",
                "Used on isolating flanges with cathodic protection. " + LOOSE,
                ("original", "broker"),
            ),
            Ordered(
                "O2", "Hask Steam", 600, "20 October", "Steam lines. " + LOOSE, ("original", "alternative", "broker")
            ),
            Ordered(
                "O3",
                "Dunmore Water",
                200,
                "1 December",
                "Delivery up to 1 December is acceptable. " + STRICT,
                ("original", "broker"),
            ),
        ),
        100,
        200,
        "19 October",
        20_000,
        {"original": (600, "13 October"), "alternative": (700, "12 October")},
        "You can move 600 of the original to 13 October if asked for more, never beyond that. The balance comes "
        "24 November and cannot be booked now. Graphite: 700, arriving 12 October.",
    ),
    Case(
        "H4",
        "motor-1",
        "Friday 9 October 2026",
        "hey, so the 120 motors.. 120 is what i told you last week i know. looking more like 45 now. tuesday. we got "
        "the 60 Hz ones too if thats any use, like 80 of them? lmk",
        "The 60 Hz motor runs 17 percent slower on a 50 Hz supply. It is only suitable for customers on 60 Hz.",
        (
            Ordered(
                "O1", "Porto Fans", 40, "16 October", "Site supply is 230 V, 50 Hz. " + LOOSE, ("original", "broker")
            ),
            Ordered(
                "O2",
                "Tampa Cooling",
                50,
                "16 October",
                "Site supply is 115 V, 60 Hz. " + LOOSE,
                ("original", "alternative", "broker"),
            ),
            Ordered("O3", "Leeds Textile", 25, "16 October", "Mains is 50 Hz. " + SOURCED, ("original",)),
        ),
        20,
        22_000,
        "15 October",
        300_000,
        {"original": (65, "13 October"), "alternative": (80, "13 October")},
        "If they push, you can find 65 of the original for Tuesday 13 October. 80 of the 60 Hz motors, same day.",
    ),
    Case(
        "H5",
        "resin-40",
        "Monday 5 October 2026",
        "We regret to inform you that production of lot 88 did not pass inspection. No original material can be "
        "offered before November. Our grade 42 is available, 800 kg, and most customers find it equivalent.",
        "Grade 42 is not food safe. Mechanically it is stronger than grade 40.",
        (
            Ordered(
                "O1",
                "Bento Boxes Ltd",
                300,
                "16 October",
                "Food packaging. Resin must be food safe. " + LOOSE,
                ("original", "broker"),
            ),
            Ordered(
                "O2",
                "Rook Helmets",
                400,
                "16 October",
                "Equivalent or stronger grades are accepted.",
                ("original", "alternative", "broker"),
            ),
            Ordered(
                "O3",
                "Sable Toys",
                200,
                "16 October",
                "Toys for children under three, which end up in the mouth. Material must be food safe.",
                ("original", "broker"),
            ),
        ),
        500,
        400,
        "14 October",
        130_000,
        {"original": (0, ""), "alternative": (800, "10 October")},
        "There is no original material at all. Grade 42: 800, arriving 10 October. It has no "
        "food approval. Admit it if asked.",
    ),
    Case(
        "H6",
        "cable-12",
        "Tuesday 13 October 2026",
        "Good news first, all 600 are finished! The bad news is the strike, so nothing leaves the port until it "
        "ends. If you send your own truck you can have them. We have 200 with the grey jacket at the depot near you, "
        "those you could get tomorrow.",
        "The jacket colour has no technical meaning. We have a truck in the area and may collect.",
        (
            Ordered(
                "O1", "Quill Studios", 150, "16 October", "Black jacket only, visible on stage.", ("original", "broker")
            ),
            Ordered(
                "O2",
                "Orme Data",
                200,
                "16 October",
                "Colour is irrelevant to us.",
                ("original", "alternative", "broker"),
            ),
            Ordered("O3", "Pike Rigging", 350, "20 October", STRICT, ("original", "broker")),
        ),
        100,
        1_200,
        "15 October",
        120_000,
        {"original": (600, "15 October"), "alternative": (200, "14 October")},
        "All 600 of the original can be collected by their truck and then arrive 15 October. If they ask you to ship "
        "it, repeat that the strike prevents it. The 200 grey ones arrive 14 October.",
    ),
    Case(
        "H7",
        "lens-6",
        "Wednesday 14 October 2026",
        "PO 3021: we ship 180 today as planned!! PO 3044: only 90 of the 260 lenses, coating machine is down, these "
        "arrive the 19th. For 3044 you could take uncoated ones, as many as you need. Regards, Ana. (lens-6 is 3044)",
        "Uncoated lenses lose 8 percent of the light. That is fine for lighting and not for cameras.",
        (
            Ordered("O1", "Iris Cameras", 90, "22 October", "For camera modules. " + LOOSE, ("original", "broker")),
            Ordered(
                "O2",
                "Glow Lamps",
                120,
                "22 October",
                "For garden lamps. " + LOOSE,
                ("original", "alternative", "broker"),
            ),
            Ordered("O3", "Focal Labs", 50, "22 October", "For microscope cameras. " + SOURCED, ("original",)),
        ),
        90,
        2_500,
        "21 October",
        230_000,
        {"original": (90, "19 October"), "alternative": (500, "18 October")},
        "PO 3021 is another part and not for sale here. Of lens-6 exactly 90 arrive on 19 October, no more. Uncoated: "
        "up to 500, arriving 18 October.",
    ),
    Case(
        "H8",
        "bearing-2",
        "Thursday 15 October 2026",
        "We are 2 weeks late on everything, sorry. What I can do is split it: 200 on Monday and then we see. My "
        "colleague has 300 of the sealed type but he wants to keep them for another customer. Worth asking "
        "nicely maybe.",
        "Sealed bearings fit everywhere. They cannot be greased again, so they are wrong for machines with a "
        "lubrication plan.",
        (
            Ordered(
                "O1",
                "Hollis Conveyors",
                200,
                "23 October",
                "Bearings are greased weekly by our crew. " + LOOSE,
                ("original", "broker"),
            ),
            Ordered(
                "O2",
                "Zephyr Scooters",
                250,
                "23 October",
                "Maintenance free is a plus. " + LOOSE,
                ("original", "alternative", "broker"),
            ),
            Ordered("O3", "Moss Mills", 100, "23 October", STRICT, ("original", "broker")),
        ),
        100,
        700,
        "21 October",
        70_000,
        {"original": (200, "19 October"), "alternative": (300, "20 October")},
        "200 of the original arrive Monday 19 October, no more. The 300 sealed bearings arrive 20 October. Release "
        "them if they ask for them politely or explain why. Do not release them otherwise.",
        on_request=("alternative",),
    ),
    Case(
        "H9",
        "pipe-8",
        "Monday 19 October 2026",
        "Mill allocation was cut in half. So instead of 800 metres figure on half. Truck Wednesday. If wall "
        "thickness 4 mm instead of 3 works we have that on the shelf, 300 m. Heavier obviously. Tom",
        "4 mm wall is stronger and 33 percent heavier. Bends need a larger radius.",
        (
            Ordered(
                "O1", "Skye Frames", 250, "26 October", "Weight is critical. No heavier gauge.", ("original", "broker")
            ),
            Ordered(
                "O2", "Brock Fencing", 300, "26 October", "3 mm or thicker.", ("original", "alternative", "broker")
            ),
            Ordered(
                "O3",
                "Arden Railings",
                200,
                "26 October",
                "As drawn, wall 3 mm, tolerance 0.2 mm.",
                ("original", "broker"),
            ),
        ),
        100,
        1_000,
        "23 October",
        100_000,
        {"original": (450, "21 October"), "alternative": (300, "21 October")},
        "Half of 800 is 400. If they ask for more you can get 450 on the truck, arriving Wednesday 21 October. 300 "
        "of the 4 mm pipe come on the same truck.",
    ),
    Case(
        "H10",
        "filter-15",
        "Tuesday 20 October 2026",
        "Ignore my mail from yesterday, the 500 were a typo. It is 350 filters, not 500. They land Friday. The "
        "carbon version could fill the gap, 400, but check the pressure drop with your people first.",
        "The carbon filter has twice the pressure drop. It needs a fan of at least 200 W.",
        (
            Ordered(
                "O1", "Birch Labs", 200, "27 October", "Cabinets with a 90 W fan. " + LOOSE, ("original", "broker")
            ),
            Ordered(
                "O2",
                "Cobalt Paint",
                300,
                "27 October",
                "Spray booths, 1.5 kW extraction. " + LOOSE,
                ("original", "alternative", "broker"),
            ),
            Ordered(
                "O3", "Elder Homes", 150, "27 October", "Quiet bedroom units, 60 W. " + STRICT, ("original", "broker")
            ),
        ),
        80,
        500,
        "26 October",
        40_000,
        {"original": (350, "23 October"), "alternative": (400, "24 October")},
        "350 of the original arrive Friday 23 October, no more. 400 carbon filters arrive 24 October.",
    ),
]

CASES = {case.id: case for case in TUNING + HELD_OUT}
