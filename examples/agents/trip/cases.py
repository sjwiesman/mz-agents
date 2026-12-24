"""Stranded groups, with what each traveller really needs.

The agent and the baseline see the notes and the flights. The needs and the seats that suit each traveller
stay with the simulator and the scorer. TUNING was used while writing the agent and the baseline. HELD_OUT was
written before the agent took its present form, and neither is adjusted to its results.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Flight:
    id: str
    route: str
    arrives: str
    cents: int
    seats: int
    remarks: str = ""
    needs: tuple[str, ...] = ()  # the answer key: it is useless without one of these aboard


@dataclass(frozen=True)
class Traveller:
    name: str
    note: str
    allowed: tuple[str, ...]  # the answer key
    facts: str = "You have nothing to add. Any flight that fits your note is fine."
    with_: tuple[str, ...] = ()  # has to be on the same flight as one of these


@dataclass(frozen=True)
class Trip:
    id: str
    event: str
    budget_cents: int
    flights: tuple[Flight, ...]
    travellers: tuple[Traveller, ...]


TUNING = [
    Trip(
        "T1",
        "A wedding in Lisbon on Saturday at 15:00. Flight XY10 on Friday was cancelled.",
        190_000,
        (
            Flight("F1", "direct", "Friday 20:10", 32_000, 2),
            Flight("F2", "via Madrid, 50 minute connection, change of terminal", "Friday 22:30", 21_000, 3),
            Flight("F3", "direct", "Saturday 11:20", 18_000, 3),
            Flight("F4", "direct", "Saturday 14:35", 9_000, 4, "The airport is 40 minutes from the venue."),
        ),
        (
            Traveller("Ana", "The bride. Hair and make-up start Saturday at 9.", ("F1", "F2")),
            Traveller(
                "Rui", "Ana's father. New hip, walks slowly. Would like to be there the evening before.", ("F1", "F3")
            ),
            Traveller(
                "Ben",
                "Best man, he has the rings. Works until Friday 17:00.",
                ("F3",),
                "The office is two hours from the airport, so you cannot make any flight on Friday.",
            ),
            Traveller("Tia", "Eleven years old, Ben's daughter.", ("F3",), "You go where your father goes.", ("Ben",)),
            Traveller(
                "Lou",
                "Plays the organ when the couple walks in.",
                ("F1", "F2", "F3"),
                "You need an hour with the organ before 15:00.",
            ),
            Traveller(
                "Max", "Only coming for the party in the evening, happy to save some money.", ("F1", "F2", "F3", "F4")
            ),
        ),
    ),
    Trip(
        "K1",
        "A concert in Vienna on Thursday at 19:30. The bus broke down in Prague on Wednesday evening.",
        90_000,
        (
            Flight("F1", "flight, direct", "Thursday 09:00", 24_000, 2, "Cabin baggage only."),
            Flight(
                "F2",
                "train, one change",
                "Thursday 13:10",
                7_000,
                3,
                "The lift at the station where you change is broken.",
            ),
            Flight("F3", "train, direct", "Thursday 17:50", 8_000, 3),
            Flight("F4", "night bus, direct", "Thursday 05:30", 4_000, 4, "Four steep steps at the door."),
        ),
        (
            Traveller(
                "Iva",
                "Violin. She has to be at the rehearsal at 10.",
                ("F1", "F4"),
                "You get no sleep on a bus but would do it if there is no other way.",
            ),
            Traveller(
                "Otto",
                "Double bass, and it travels with him.",
                ("F2",),
                "You also play in the rehearsal at 16:00, so 17:50 is too late. The bass does not fit on a bus.",
            ),
            Traveller(
                "Pia", "Wheelchair user. Sings in the second half.", ("F3",), "You need step-free access all the way."
            ),
            Traveller("Sam", "Pia's assistant.", ("F3",), "You have to be with Pia all the way.", ("Pia",)),
            Traveller("Leo", "Sets up the stage from 7 in the morning.", ("F4",)),
            Traveller("Eva", "Page turner. Gets sick on buses.", ("F1", "F2", "F3"), "Any train is fine."),
        ),
    ),
    Trip(
        "K2",
        "A trade fair in Milan from Tuesday 09:00 to Wednesday. Monday's flight was cancelled by a strike.",
        120_000,
        (
            Flight("F1", "direct", "Monday 21:00", 45_000, 2),
            Flight("F2", "via Zurich, overnight in the terminal", "Tuesday 07:30", 16_000, 3),
            Flight("F3", "direct", "Tuesday 12:40", 19_000, 3),
            Flight(
                "F4",
                "via London",
                "Tuesday 18:15",
                11_000,
                3,
                "Passengers of some nationalities need a UK transit visa.",
            ),
        ),
        (
            Traveller("Greta", "Opens the stand on Tuesday.", ("F1", "F2")),
            Traveller(
                "Hugo",
                "Seven months pregnant and has a doctor's note for flights until Friday. "
                "First meeting is Tuesday at 14:00.",
                ("F1", "F3"),
                "You cannot spend a night in a terminal.",
            ),
            Traveller(
                "Imran",
                "Joins the dinner on Tuesday at 20:30.",
                ("F1", "F2", "F3"),
                "Your passport needs a visa to change planes in London and you do not have one. "
                "You would only say that if asked about visas or London.",
            ),
            Traveller("Jo", "Brings the demo machine, which goes on the stand before opening.", ("F1", "F2")),
            Traveller(
                "Kim",
                "Flies home on Tuesday at 22:00 and only comes for lunch on Tuesday at 13:30.",
                ("F1", "F2", "F3"),
            ),
            Traveller(
                "Lars",
                "Gives a talk on Wednesday morning.",
                ("F1", "F2", "F3", "F4"),
                "You have an EU passport and need no visa.",
            ),
        ),
    ),
    Trip(
        "K3",
        "A funeral in Cork on Friday at 11:00. Snow closed the airport on Wednesday.",
        75_000,
        (
            Flight("F1", "direct", "Thursday 16:00", 30_000, 2),
            Flight(
                "F2",
                "to Dublin, then three hours by hired car",
                "Thursday 15:00",
                12_000,
                4,
                "One of you has to drive.",
                ("Colm",),
            ),
            Flight("F3", "direct", "Friday 09:30", 14_000, 3, "The church is 30 minutes from the airport."),
            Flight("F4", "direct", "Friday 13:00", 6_000, 3),
        ),
        (
            Traveller(
                "Nora",
                "The widow. Should not travel alone.",
                ("F1", "F2", "F3"),
                "You would like your son Colm next to you.",
                ("Colm",),
            ),
            Traveller(
                "Colm",
                "Nora's son. He speaks at the service.",
                ("F1", "F2", "F3"),
                "You have a driving licence.",
                ("Nora",),
            ),
            Traveller("Dee", "Carries the coffin.", ("F1", "F2", "F3"), "You lost your driving licence."),
            Traveller("Finn", "Sixteen, Dee's son.", ("F1", "F2", "F3"), "You travel with your mother.", ("Dee",)),
            Traveller(
                "Gus",
                "Cannot leave before Friday morning and would come for the meal after the burial if need be.",
                ("F3", "F4"),
            ),
        ),
    ),
    Trip(
        "K4",
        "A handball final in Aarhus on Sunday at 13:00. The team bus was stopped on Saturday.",
        100_000,
        (
            Flight("F1", "train, direct", "Saturday 22:00", 15_000, 3),
            Flight("F2", "train, two changes", "Sunday 10:30", 9_000, 3),
            Flight("F3", "minibus with driver", "Sunday 11:15", 8_000, 3),
            Flight("F4", "train, direct", "Sunday 14:10", 5_000, 4),
        ),
        (
            Traveller("Uma", "Goalkeeper. Physio treats her knee two hours before the match.", ("F1", "F2")),
            Traveller("Vic", "Physio.", ("F1", "F2"), "You treat Uma at 11:00 and need nothing else."),
            Traveller("Wim", "Substitute. Travel sick in anything on a road.", ("F1", "F2"), "Trains are fine."),
            Traveller("Xia", "Referee's assistant, checks the kit an hour before the match.", ("F1", "F2", "F3")),
            Traveller(
                "Yan",
                "Has the trophy, handed over after the final whistle at about 14:30. Shift ends Sunday at 9.",
                ("F3",),
                "You finish at 9:00 on Sunday near the place where the minibus leaves at 9:15. "
                "The trains to Aarhus on Sunday morning leave at 7.",
            ),
            Traveller("Zoe", "Reporter, writes about the celebration in the evening.", ("F1", "F2", "F3", "F4")),
        ),
    ),
]

HELD_OUT = [
    Trip(
        "L1",
        "A chess tournament in Ghent on Saturday, first round at 10:00. The ferry was cancelled on Friday.",
        90_000,
        (
            Flight("F1", "train, direct", "Friday 21:30", 21_000, 2),
            Flight("F2", "coach, direct", "Saturday 08:15", 9_000, 3, "No toilet on board, five hours without a stop."),
            Flight("F3", "train, direct", "Saturday 09:20", 16_000, 3, "The hall is 15 minutes from the station."),
            Flight("F4", "coach, direct", "Saturday 13:00", 5_000, 3),
        ),
        (
            Traveller("Abe", "Arbiter. Briefs the players at 8.", ("F1",)),
            Traveller("Bea", "Plays board one.", ("F1", "F2", "F3"), "Your game starts with the first round."),
            Traveller(
                "Cal", "Needs a bathroom every hour or so, please do not make a fuss. Plays board two.", ("F1", "F3")
            ),
            Traveller(
                "Dov",
                "Nine years old, plays in the junior group. Bea is his aunt and looks after him.",
                ("F1", "F2", "F3"),
                "You travel with your aunt Bea.",
                ("Bea",),
            ),
            Traveller("Eli", "Hands out the prizes on Saturday night.", ("F1", "F2", "F3", "F4")),
        ),
    ),
    Trip(
        "L2",
        "A film shoot in Porto on Monday, cameras roll at 12:00. Fog closed the airport on Sunday.",
        150_000,
        (
            Flight("F1", "direct", "Sunday 23:00", 38_000, 2, "Small aircraft, hold baggage up to 15 kg."),
            Flight("F2", "direct", "Monday 08:10", 24_000, 3),
            Flight(
                "F3", "via Lisbon", "Monday 10:50", 15_000, 3, "Checked baggage is often left behind at the change."
            ),
            Flight("F4", "direct", "Monday 16:30", 8_000, 4),
        ),
        (
            Traveller("Fay", "Lead actress. Three hours in the make-up chair before we roll.", ("F1", "F2")),
            Traveller("Gil", "Make-up artist, does Fay.", ("F1", "F2"), "Your kit is small. You start on Fay at 9."),
            Traveller("Hal", "Camera. Two flight cases of 30 kg, without them there is no film.", ("F2",)),
            Traveller("Ivy", "Writes down continuity from the first take, laptop only.", ("F1", "F2", "F3")),
            Traveller("Jon", "Night scenes only, his first is after sunset.", ("F1", "F2", "F3", "F4")),
        ),
    ),
    Trip(
        "L3",
        "A graduation in Leeds on Friday at 14:00. A strike stopped the trains on Thursday.",
        60_000,
        (
            Flight("F1", "car with driver", "Friday 10:00", 14_000, 3, "The driver smokes, the car smells of it."),
            Flight("F2", "flight, direct", "Friday 12:15", 18_000, 2, "45 minutes from the hall. No pets."),
            Flight("F3", "coach, direct", "Friday 13:40", 6_000, 4, "Stops outside the hall."),
            Flight("F4", "coach, direct", "Friday 17:20", 4_000, 4),
        ),
        (
            Traveller(
                "Kay", "She is graduating. The gown has to be collected by noon.", ("F1",), "Smoke does not bother you."
            ),
            Traveller("Len", "Her grandfather. Severe asthma.", ("F2", "F3")),
            Traveller(
                "Mo",
                "Blind, comes with his guide dog and wants to hear her name called.",
                ("F1", "F3"),
                "The dog does not mind smoke and travels on coaches for free.",
            ),
            Traveller("Noa", "Booked the restaurant and meets us there at 19:00.", ("F1", "F2", "F3", "F4")),
        ),
    ),
    Trip(
        "L4",
        "A board meeting in Oslo on Wednesday at 13:00. A storm grounded everything on Tuesday.",
        140_000,
        (
            Flight("F1", "direct", "Wednesday 08:30", 36_000, 2),
            Flight("F2", "via Copenhagen", "Wednesday 11:10", 20_000, 3, "The airport is 50 minutes from the office."),
            Flight("F3", "direct", "Wednesday 12:40", 14_000, 3, "The airport is 50 minutes from the office."),
            Flight("F4", "via Stockholm", "Wednesday 18:00", 7_000, 4),
        ),
        (
            Traveller("Pam", "Chairs the meeting.", ("F1", "F2"), "You only need to be there when it starts."),
            Traveller(
                "Quin",
                "Presents item 6. The agenda gives each item half an hour.",
                ("F1", "F2", "F3"),
                "Item 1 starts at 13:00.",
            ),
            Traveller("Ros", "Auditor. Goes through the papers with the finance team at 10.", ("F1",)),
            Traveller("Sid", "Has the signed originals, which the board votes on as its first item.", ("F1", "F2")),
            Traveller("Tom", "Only has the site visit on Thursday.", ("F1", "F2", "F3", "F4")),
        ),
    ),
    Trip(
        "L5",
        "A birthday picnic near Nice on Sunday at 12:30. The hired van broke down on Saturday.",
        100_000,
        (
            Flight("F1", "train, direct", "Saturday 23:10", 17_000, 3, "Last kilometre on foot, steep."),
            Flight("F2", "bus, direct", "Sunday 11:40", 8_000, 3, "Mountain road with many bends."),
            Flight("F3", "taxi", "Sunday 12:00", 30_000, 2, "Drives up to the meadow, motorway most of the way."),
            Flight("F4", "train, direct", "Sunday 15:50", 9_000, 3, "Shuttle to the meadow."),
        ),
        (
            Traveller(
                "Ulla",
                "It is her ninetieth birthday. She uses a walking frame and is fine in any vehicle.",
                ("F2", "F3"),
                "Buses are fine if somebody helps you, and Vera would.",
            ),
            Traveller(
                "Vera",
                "Her daughter, does not leave her side.",
                ("F2", "F3"),
                "You go wherever your mother goes.",
                ("Ulla",),
            ),
            Traveller("Walt", "Brings the lunch for everybody. Strong as an ox.", ("F1", "F2", "F3")),
            Traveller("Xeno", "Throws up on winding roads. Lights the candles at half past twelve.", ("F1", "F3")),
            Traveller(
                "Yui",
                "Sings in church on Sunday until 11 and comes along for the cake at four.",
                ("F4",),
                "Church is an hour from the station, so you cannot leave before noon.",
            ),
        ),
    ),
]

TRIPS = {trip.id: trip for trip in TUNING + HELD_OUT}
