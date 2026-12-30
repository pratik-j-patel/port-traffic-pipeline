"""Check the rules in track_ships.py on small made-up voyages.

    docker compose run --rm spark scripts/test_track_ships.py
"""

import random
import unittest

from track_ships import catch_up_to, load_zones, new_ship

ZONES = load_zones()
SEA = (33.40, -118.40)
ANCHORAGE = (33.68, -118.15)
HARBOR = (33.75, -118.25)


def pings(place, sog, start, end, every=5):
    """One position every few minutes. Times are in minutes."""
    return [{"time": m * 60, "lat": place[0], "lon": place[1], "sog": sog} for m in range(start, end + 1, every)]


def run(positions, until, ship=None):
    """Process the positions and return (minute, state) for each change, (minute, 'bad') for each rejection."""
    events = catch_up_to(ship or new_ship(), positions, until * 60, ZONES)
    return [(e["event_time"] // 60, e.get("state") or "bad") for e in events]


class TrackShips(unittest.TestCase):
    def test_visit(self):
        """Arrives, anchors, sails in, docks. Each change is dated to when it began."""
        trip = (
            pings(SEA, 12, 0, 55)
            + pings(ANCHORAGE, 0.1, 100, 300)
            + pings(ANCHORAGE, 8, 305, 340)
            + pings(HARBOR, 0.0, 365, 500)
        )
        expected = [(0, "moving"), (100, "waiting"), (305, "moving"), (365, "docked")]
        self.assertEqual(run(trip, 500), expected)

    def test_short_stop_does_not_count(self):
        trip = pings(SEA, 12, 0, 60) + pings(SEA, 0.2, 65, 90) + pings(SEA, 12, 95, 150)
        self.assertEqual(run(trip, 150), [(0, "moving")])

    def test_drifting_is_not_leaving(self):
        trip = pings(SEA, 0.5, 0, 60) + pings(SEA, 2.0, 65, 200)
        self.assertEqual(run(trip, 200), [(0, "offshore")])

    def test_silence_becomes_unknown(self):
        """A data gap: unknown from the last position, then the state is worked out again."""
        trip = pings(ANCHORAGE, 0.1, 0, 60) + pings(ANCHORAGE, 0.1, 300, 340)
        self.assertEqual(run(trip, 340), [(0, "waiting"), (60, "unknown"), (300, "waiting")])

    def test_silence_without_a_new_position(self):
        """The ship never comes back. Time passing is enough to notice."""
        ship = new_ship()
        self.assertEqual(run(pings(ANCHORAGE, 0.1, 0, 60), 90, ship), [(0, "waiting")])
        self.assertEqual(run([], 119, ship), [])
        self.assertEqual(run([], 120, ship), [(60, "unknown")])

    def test_impossible_jump(self):
        """One wild position is rejected and does not disturb the state."""
        wild = pings((34.40, -120.90), 12, 52, 52)
        self.assertEqual(run(pings(ANCHORAGE, 0.1, 0, 100) + wild, 100), [(0, "waiting"), (52, "bad")])

    def test_wrong_reference_recovers(self):
        """If the ship really is at the new place, the third position there is accepted."""
        trip = pings(SEA, 12, 0, 40) + pings((34.40, -120.90), 12, 41, 60, every=1)
        self.assertEqual(run(trip, 60), [(0, "moving"), (41, "bad"), (42, "bad")])

    def test_order_and_batches_do_not_matter(self):
        """Shuffled positions, delivered in pieces, give the same result as sorted ones."""
        trip = pings(SEA, 12, 0, 55) + pings(ANCHORAGE, 0.1, 100, 300) + pings(HARBOR, 0.1, 345, 500)
        late = random.Random(1)
        arrival = sorted(trip, key=lambda p: p["time"] + late.uniform(0, 25 * 60))
        ship, events, newest = new_ship(), [], 0
        for i in range(0, len(arrival), 7):
            events += run(arrival[i : i + 7], newest - 30, ship)  # the watermark from the previous batch
            newest = max([newest] + [p["time"] // 60 for p in arrival[i : i + 7]])
        events += run([], 500, ship)
        self.assertEqual(events, run(trip, 500))


if __name__ == "__main__":
    unittest.main()
