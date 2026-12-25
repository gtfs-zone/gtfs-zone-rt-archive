"""gtfs: schedules, service dates of observations and the live snapshot."""

import json
from datetime import date

import pytest
from helpers import LON_M, gtfs_zip, local

from gtfs_zone_rt_archive.gtfs import Gtfs, local_midnight, pick_static, seconds

D = date(2026, 11, 5)


def test_seconds_allows_hours_past_24():
    assert seconds("25:01:02") == 90062
    assert seconds("") is None


@pytest.mark.parametrize(
    ("day", "hours_after_midnight"),
    [("2026-11-01", 1), ("2026-11-05", 0), ("2027-03-14", -1)],
)
def test_schedule_counts_from_noon_minus_12h(day, hours_after_midnight):
    g = Gtfs(gtfs_zip())
    d = date.fromisoformat(day)
    start = g.service_day_start(d)
    assert start == local(day, "12:00:00") - 12 * 3600
    assert start - local_midnight(d, g.tz) == hours_after_midnight * 3600
    # After the change, so 08:00:00 in the timetable is 08:00 on the clock.
    assert g.schedule(g.trips["T1"], d)[0][1] == local(day, "08:00:00")


def test_runs_follows_calendar_and_calendar_dates():
    weekdays = ("S", 1, 1, 1, 1, 1, 0, 0, "20260101", "20261231")
    g = Gtfs(gtfs_zip(calendar=[weekdays], calendar_dates=[("S", "20261126", 2)]))
    t1 = g.trips["T1"]
    assert g.runs(t1, D)  # a Thursday
    assert not g.runs(t1, date(2026, 11, 7))  # a Saturday
    assert not g.runs(t1, date(2026, 11, 26))  # removed
    assert not g.runs(t1, date(2027, 1, 4))  # after end_date
    assert Gtfs(gtfs_zip()).runs(t1, D) is None


def test_blank_times_are_interpolated_by_distance():
    g = Gtfs(
        gtfs_zip(
            [
                ("T1", "08:00:00", "08:00:00", "A", 1),
                ("T1", "", "", "B", 2),
                ("T1", "08:20:00", "08:20:00", "C", 3),
            ]
        )
    )
    sched = g.schedule(g.trips["T1"], D)
    assert sched[1] == (local("2026-11-05", "08:10:00"),) * 2


def test_frequency_trips_shift_to_the_start_time():
    g = Gtfs(gtfs_zip(frequencies=[("T1", "06:00:00", "10:00:00", 600)]))
    trip = g.trips["T1"]
    assert trip.frequency
    sched = g.schedule(trip, D, "06:30:00")
    assert sched[0][1] == local("2026-11-05", "06:30:00")
    assert sched[2][0] == local("2026-11-05", "06:50:00")
    assert g.schedule(trip, D) is None


def test_service_date_prefers_the_instance_running_at_the_observation():
    g = Gtfs(
        gtfs_zip(
            [
                ("T1", "23:30:00", "23:30:00", "A", 1),
                ("T1", "24:10:00", "24:10:00", "B", 2),
                ("T1", "24:40:00", "24:40:00", "C", 3),
            ]
        )
    )
    trip = g.trips["T1"]
    # 00:20 on the 6th is inside the 5th's instance.
    assert g.service_date(trip, local("2026-11-06", "00:20:00"), None) == D
    assert g.service_date(trip, local("2026-11-05", "22:00:00"), None) == D
    assert g.service_date(trip, local("2026-11-06", "12:00:00"), None) == date(
        2026, 11, 6
    )


def test_pick_static_takes_the_last_check_before_else_the_first_after():
    log = "".join(
        json.dumps(line) + "\n"
        for line in [
            {"k": "static", "t": 100, "sha8": "aaaa0000"},
            {"k": "static", "t": 150, "error": "boom"},
            {"k": "static", "t": 200, "sha8": "bbbb0000"},
        ]
    ).encode()
    assert pick_static(log, 199) == "aaaa0000"
    assert pick_static(log, 250) == "bbbb0000"
    assert pick_static(log, 50) == "aaaa0000"
    assert pick_static(b"", 50) is None


# Portland, OR and Vancouver, WA, both on Pacific time.
PDX = ("PDX", 45.528724, -122.676806, "America/Los_Angeles")
VAN = ("VAN", 45.628901, -122.686544, "America/Vancouver")
KEL = ("KEL", 46.142264, -122.913016, "America/Los_Angeles")
TRAIN_500 = [
    ("T1", "9:45:00", "9:45:00", "PDX", 1),
    ("T1", "33:01:00", "33:03:00", "VAN", 2),
    ("T1", "34:36:00", "34:38:00", "KEL", 3),
]


def test_stop_zoned_against_its_location_is_retimed():
    g = Gtfs(gtfs_zip(TRAIN_500, stops=[PDX, VAN, KEL]), D)
    trip = g.trips["T1"]
    assert [(st.arrival, st.departure) for st in trip.stop_times] == [
        (seconds("09:45:00"), seconds("09:45:00")),
        (seconds("10:01:00"), seconds("10:03:00")),
        (seconds("10:36:00"), seconds("10:38:00")),
    ]
    assert not trip.day_jump
    assert g.counts == {"schedule_retimed_trips": 1, "schedule_day_jump_trips": 0}
    assert [(z.stop_id, z.declared, z.true) for z in g.rezoned] == [
        ("VAN", "America/Vancouver", "America/Los_Angeles")
    ]


def test_day_jump_without_a_miszoned_stop_is_kept():
    stop_times = [
        ("T1", "08:00:00", "08:00:00", "A", 1),
        ("T1", "21:00:00", "21:00:00", "B", 2),
        ("T1", "21:10:00", "21:10:00", "C", 3),
    ]
    g = Gtfs(gtfs_zip(stop_times), D)
    trip = g.trips["T1"]
    assert trip.day_jump
    assert trip.stop_times[1].arrival == seconds("21:00:00")
    assert g.counts == {"schedule_retimed_trips": 0, "schedule_day_jump_trips": 1}
    assert g.rezoned == []


def test_stop_timezone_matching_its_location_changes_nothing():
    van = (*VAN[:3], "America/Los_Angeles")
    stop_times = [TRAIN_500[0], ("T1", "10:01:00", "10:03:00", "VAN", 2)]
    g = Gtfs(gtfs_zip(stop_times, stops=[PDX, van]), D)
    assert g.trips["T1"].stop_times[1].arrival == seconds("10:01:00")
    assert g.counts == {"schedule_retimed_trips": 0, "schedule_day_jump_trips": 0}
    assert g.rezoned == []


# North 0.01 deg at 42 N, in metres.
LAT_M = 0.01 * 110540
STEP = 0.01 * LON_M  # A to B, B to C


def _trip(stop_ids, shapes=None):
    times = [
        ("T1", f"08:{10 * i:02d}:00", f"08:{10 * i:02d}:00", s, i + 1)
        for i, s in enumerate(stop_ids)
    ]
    return Gtfs(gtfs_zip(times, shapes=shapes)).trips["T1"]


def test_trip_line_follows_the_shape():
    # A, a detour north, B, C; listed out of sequence order.
    pts = [(42.0, -73.80), (42.01, -73.80), (42.01, -73.79), (42.0, -73.79)]
    pts.append((42.0, -73.78))
    rows = [("SH1", lat, lon, (i + 1) * 10) for i, (lat, lon) in enumerate(pts)]
    trip = _trip(["A", "B", "C"], shapes=rows[::-1])
    line = trip.line
    assert line.dists == pytest.approx([0, 2 * LAT_M + STEP, 2 * LAT_M + 2 * STEP])
    _, along, _ = line.fix(0, 42.01, -73.795)
    assert along == pytest.approx(LAT_M + STEP / 2)
    # Trips with the same shape and stops share one line.
    t2 = Gtfs(gtfs_zip(shapes=rows)).trips
    assert t2["T1"].line is t2["T2"].line


def test_trip_line_falls_back_to_the_stops_without_a_shape():
    # Trips name SH1, but shapes.txt is missing.
    assert _trip(["A", "B", "C"]).line.dists == pytest.approx([0, STEP, 2 * STEP])


def test_loop_shape_keeps_stops_in_order():
    # A, B, C, back west along 42.01 N and down to A again.
    pts = [(42.0, -73.80), (42.0, -73.79), (42.0, -73.78), (42.01, -73.78)]
    pts += [(42.01, -73.80), (42.0, -73.80)]
    rows = [("SH1", lat, lon, i) for i, (lat, lon) in enumerate(pts)]
    line = _trip(["A", "B", "C", "A"], shapes=rows).line
    assert line.dists == pytest.approx([0, STEP, 2 * STEP, 4 * STEP + 2 * LAT_M])
    assert line.dists[-1] == pytest.approx(line.line.length)


def test_out_and_back_shape_keeps_stops_in_order():
    pts = [(42.0, -73.80), (42.0, -73.79), (42.0, -73.78), (42.0, -73.79)]
    pts.append((42.0, -73.80))
    rows = [("SH1", lat, lon, i) for i, (lat, lon) in enumerate(pts)]
    line = _trip(["A", "B", "C", "B", "A"], shapes=rows).line
    assert line.dists == pytest.approx([0, STEP, 2 * STEP, 3 * STEP, 4 * STEP])
