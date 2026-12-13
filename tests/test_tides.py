"""tides: delay propagation, prediction dedup and withdrawal, performed trips."""

from collections import Counter
from datetime import date, datetime, timedelta

from google.transit import gtfs_realtime_pb2
from helpers import gtfs_zip, local, lon_at, tu_message, vp_message

from gtfs_zone_rt_archive.gtfs import Gtfs
from gtfs_zone_rt_archive.raw import Poll
from gtfs_zone_rt_archive.tides import (
    DayBuilder,
    eastern_wall_clock_fix,
    iso,
    predict,
)

D = date(2026, 11, 5)
SD = "20261105"
G = Gtfs(gtfs_zip())
T1 = G.trips["T1"]
SCHED = G.schedule(T1, D)
A, B, C = (SCHED[i][0] for i in range(3))
B_M = T1.line.dists[1]
C_M = T1.line.dists[2]
STU = gtfs_realtime_pb2.TripUpdate.StopTimeUpdate


def _tu(build):
    tu = gtfs_realtime_pb2.TripUpdate()
    tu.trip.trip_id = "T1"
    build(tu)
    return tu


def test_delay_propagates_to_later_stops_and_not_before_the_first_update():
    def build(tu):
        tu.stop_time_update.add(stop_sequence=2).arrival.delay = 120

    states = predict(T1, SCHED, _tu(build))
    assert 0 not in states
    assert states[1] == (B + 120, B + 120, "Scheduled")
    assert states[2] == (C + 120, C + 120, "Scheduled")


def test_absolute_times_set_the_delay_and_match_by_stop_id():
    def build(tu):
        stu = tu.stop_time_update.add(stop_id="B")
        stu.arrival.time = B + 60
        stu.departure.time = B + 90

    states = predict(T1, SCHED, _tu(build))
    assert states[1] == (B + 60, B + 90, "Scheduled")
    assert states[2] == (C + 90, C + 90, "Scheduled")


def test_skipped_and_no_data_stops():
    def build(tu):
        tu.stop_time_update.add(stop_sequence=1).departure.delay = 60
        tu.stop_time_update.add(stop_sequence=2, schedule_relationship=STU.SKIPPED)
        tu.stop_time_update.add(stop_sequence=3, schedule_relationship=STU.NO_DATA)

    states = predict(T1, SCHED, _tu(build))
    assert states[0] == (A + 60, A + 60, "Scheduled")
    assert states[1] == (None, None, "Skipped")
    assert 2 not in states


def test_stop_sequence_and_stop_id_that_agree_match_by_sequence():
    def build(tu):
        tu.stop_time_update.add(stop_sequence=2, stop_id="B").arrival.delay = 60

    states = predict(T1, SCHED, _tu(build))
    assert 0 not in states
    assert states[1] == (B + 60, B + 60, "Scheduled")


def test_a_stop_sequence_shifted_by_one_matches_by_stop_id():
    def build(tu):
        tu.stop_time_update.add(stop_sequence=3, stop_id="B").arrival.delay = 60
        tu.stop_time_update.add(stop_sequence=4, stop_id="C").arrival.delay = 120

    states = predict(T1, SCHED, _tu(build))
    assert 0 not in states
    assert states[1] == (B + 60, B + 60, "Scheduled")
    assert states[2] == (C + 120, C + 120, "Scheduled")


def test_a_stop_id_not_in_the_trip_drops_the_update():
    skipped = Counter()

    def build(tu):
        tu.stop_time_update.add(stop_sequence=2, stop_id="X").arrival.delay = 60
        tu.stop_time_update.add(stop_sequence=4, stop_id="C").arrival.delay = 120

    states = predict(T1, SCHED, _tu(build), skipped)
    assert 1 not in states
    assert states[2] == (C + 120, C + 120, "Scheduled")
    assert skipped["stop_id_mismatch"] == 1


def _vp_stop(seq, stop_id):
    msg = vp_message(A, [("bus1", "T1", SD, lon_at(0), A)])
    msg.entity[0].vehicle.current_stop_sequence = seq
    msg.entity[0].vehicle.stop_id = stop_id
    b = _builder()
    b.add(Poll(A, msg, None, None))
    pkg = b.finish()
    (row,) = pkg.tables["vehicle_locations"]
    return row["scheduled_stop_sequence"], row["trip_stop_sequence"], pkg.counts


def test_vehicle_stop_sequence_is_checked_against_its_stop_id():
    assert _vp_stop(2, "B")[:2] == (2, 2)
    assert _vp_stop(3, "B")[:2] == (2, 2)
    seq, idx, counts = _vp_stop(2, "X")
    assert (seq, idx) == (None, None)
    assert counts["skipped_stop_id_mismatch"] == 1


def test_canceled_trip_skips_every_stop():
    def build(tu):
        tu.trip.schedule_relationship = gtfs_realtime_pb2.TripDescriptor.CANCELED

    assert set(predict(T1, SCHED, _tu(build)).values()) == {(None, None, "Skipped")}


def _builder():
    return DayBuilder(G, D, "test")


def _poll(c, vehicles=(), updates=(), resumed_after=None):
    return Poll(
        c,
        vp_message(c, list(vehicles)),
        tu_message(c, list(updates)),
        resumed_after,
    )


def _drive(b, start, until, step=30, vid="bus1", trip="T1", updates=None, leaves=A):
    """One poll every `step` s, the bus moving 830 m per 10 min from A, which
    it leaves at `leaves`."""
    for c in range(start, until, step):
        m = (c - leaves) / 600 * B_M
        ups = updates(c) if updates else []
        b.add(_poll(c, [(vid, trip, SD, lon_at(m), c)], ups))


def _predictions(pkg, seq):
    return [
        (r["prediction_timestamp"], r["predicted_arrival_time"])
        for r in pkg.tables["stop_time_predictions"]
        if r["trip_stop_sequence"] == seq
    ]


def test_unchanged_predictions_are_written_once():
    b = _builder()
    _drive(b, A - 60, C + 60, updates=lambda c: [("T1", SD, [(3, 60)])])
    pkg = b.finish()
    assert _predictions(pkg, 3) == [(iso(A - 60), iso(C + 60))]


def test_predictions_carry_the_gtfs_stop_sequence_of_their_visit():
    b = _builder()
    _drive(b, A - 60, C + 60, updates=lambda c: [("T1", SD, [(2, 0), (3, 60)])])
    pkg = b.finish()
    visits = {
        r["trip_stop_sequence"]: r["scheduled_stop_sequence"]
        for r in pkg.tables["stop_visits"]
    }
    preds = pkg.tables["stop_time_predictions"]
    assert preds
    for r in preds:
        assert r["scheduled_stop_sequence"] == visits[r["trip_stop_sequence"]]


def test_a_stop_leaving_the_feed_before_its_actual_is_withdrawn():
    b = _builder()

    def ups(c):
        return [("T1", SD, [(3, 60)])] if c < A + 300 else [("T1", SD, [])]

    _drive(b, A - 60, C + 60, updates=ups)
    assert _predictions(b.finish(), 3) == [
        (iso(A - 60), iso(C + 60)),
        (iso(A + 300), None),
    ]


def test_a_recording_gap_withdraws_open_predictions():
    b = _builder()
    b.add(_poll(A, [("bus1", "T1", SD, lon_at(0), A)], [("T1", SD, [(3, 0)])]))
    b.add(
        _poll(
            A + 400,
            [("bus1", "T1", SD, lon_at(B_M), A + 400)],
            [("T1", SD, [(3, 0)])],
            resumed_after=A,
        )
    )
    assert _predictions(b.finish(), 3) == [
        (iso(A), iso(C)),
        (iso(A + 1), None),
        (iso(A + 400), iso(C)),
    ]


def test_stop_visits_and_trips_performed_use_the_gps():
    b = _builder()
    _drive(b, A - 60, C + 120)
    pkg = b.finish()
    (trip,) = pkg.tables["trips_performed"]
    assert trip["trip_id_performed"] == "T1"
    assert trip["vehicle_id"] == "bus1"
    assert trip["route_type"] == "Bus"
    assert trip["schedule_trip_start"] == iso(A)
    visits = pkg.tables["stop_visits"]
    assert [v["trip_stop_sequence"] for v in visits] == [1, 2, 3]
    assert visits[0]["actual_arrival_time"] is None
    assert visits[1]["schedule_arrival_time"] == iso(B)
    assert visits[1]["actual_arrival_time"] is not None
    assert all(v["service_date"] == "2026-11-05" for v in visits)


def test_stop_visits_record_how_actuals_were_derived():
    # Fixes 330 m apart: at A, interpolated past B, C never reached.
    b = _builder()
    _drive(b, A, B + 300, step=240)
    pkg = b.finish()
    visits = pkg.tables["stop_visits"]
    assert [v["actual_source"] for v in visits] == ["Observed", "Interpolated", None]
    assert visits[1]["dwell"] is None
    assert visits[2]["actual_departure_time"] is None
    assert pkg.counts["stop_visits_observed"] == 1
    assert pkg.counts["stop_visits_interpolated"] == 1


def test_two_vehicles_on_a_trip_the_one_with_more_fixes_owns_it():
    b = _builder()
    _drive(b, A - 60, B, vid="bus1")
    b.add(_poll(A + 30, [("bus2", "T1", SD, lon_at(C_M), A + 30)]))
    pkg = b.finish()
    assert pkg.tables["trips_performed"][0]["vehicle_id"] == "bus1"
    pings = {r["vehicle_id"]: r for r in pkg.tables["vehicle_locations"]}
    assert pings["bus1"]["trip_id_performed"] == "T1"
    assert "trip_id_performed" not in pings["bus2"]


def test_trips_of_other_dates_and_without_gps_are_left_out():
    b = _builder()
    day_before = A - 86400
    b.add(
        _poll(
            day_before,
            [("bus9", "T1", "20261104", lon_at(0), day_before)],
            [("T1", "20261104", [(1, 0)])],
        )
    )
    b.add(_poll(A, updates=[("T2", SD, [(1, 0)])]))
    pkg = b.finish()
    assert pkg.tables["trips_performed"] == []
    assert pkg.tables["vehicle_locations"] == []
    assert pkg.counts["trips_without_vehicle_locations"] == 1


def test_vehicle_locations_are_deduped_by_vehicle_and_timestamp():
    b = _builder()
    for c in (A, A + 15):
        b.add(_poll(c, [("bus1", "T1", SD, lon_at(0), A)]))
    (ping,) = b.finish().tables["vehicle_locations"]
    assert ping["location_ping_id"] == f"bus1:{A}"


def test_a_later_poll_reassigning_a_fix_moves_it_to_the_new_trip():
    b = _builder()
    b.add(_poll(A, [("bus1", "T1", SD, lon_at(0), A)]))
    b.add(_poll(A + 15, [("bus1", "T2", SD, lon_at(0), A)]))
    pkg = b.finish()
    (ping,) = pkg.tables["vehicle_locations"]
    assert ping["trip_id_scheduled"] == "T2"
    assert ping["trip_id_performed"] == "T2"
    assert b.trips["T1"].fixes == {}
    assert [r["trip_id_performed"] for r in pkg.tables["trips_performed"]] == ["T2"]
    assert pkg.counts["skipped_ping_trip_conflict"] == 1


def test_unassigned_fixes_are_kept_on_their_local_date():
    b = _builder()
    noon = local("2026-11-05", "12:00:00")
    late = local("2026-11-06", "01:00:00")
    b.add(_poll(noon, [("bus1", None, None, lon_at(0), noon)]))
    b.add(_poll(late, [("bus1", None, None, lon_at(0), late)]))
    (ping,) = b.finish().tables["vehicle_locations"]
    assert ping["event_timestamp"] == iso(noon)


def test_an_update_older_than_a_withdrawal_comes_back_after_it():
    b = _builder()
    fix = [("bus1", "T1", SD, lon_at(0), A)]
    tu = tu_message(A, [("T1", SD, [(3, 0)])])
    tu.entity[0].trip_update.timestamp = A - 5
    b.add(Poll(A, vp_message(A, fix), tu))
    b.add(Poll(A + 15, vp_message(A + 15, fix), tu_message(A + 15, [])))
    late = tu_message(A + 30, [("T1", SD, [(3, 60)])])
    late.entity[0].trip_update.timestamp = A + 10  # stamped before the withdrawal
    b.add(Poll(A + 30, vp_message(A + 30, fix), late))
    assert _predictions(b.finish(), 3) == [
        (iso(A - 5), iso(C)),
        (iso(A + 15), None),
        (iso(A + 16), iso(C + 60)),
    ]


def test_two_values_at_one_timestamp_keep_the_newer():
    b = _builder()
    fix = [("bus1", "T1", SD, lon_at(0), A)]
    for c, delay in ((A, 0), (A + 15, 60)):
        tu = tu_message(c, [("T1", SD, [(3, delay)])])
        tu.entity[0].trip_update.timestamp = A
        b.add(Poll(c, vp_message(c, fix), tu))
    assert _predictions(b.finish(), 3) == [(iso(A), iso(C + 60))]


# Klamath Falls area at 42 N: Pacific time.
PACIFIC_LON = -121.0
H3 = 3 * 3600


def test_eastern_wall_clock_fix_rereads_in_the_local_zone():
    bad = local("2026-11-13", "10:16:40")  # 10:16:40 read as Eastern
    assert eastern_wall_clock_fix(bad, PACIFIC_LON, 42.0, bad + H3 + 30) == bad + H3
    assert eastern_wall_clock_fix(bad, -73.8, 42.0, bad + 30) == bad


def test_eastern_wall_clock_fix_keeps_an_eastern_stamp_in_the_west():
    ts = local("2026-11-13", "13:25:40")
    assert eastern_wall_clock_fix(ts, PACIFIC_LON, 42.0, ts + 30) == ts


def test_fixes_before_the_cutoff_are_reread_and_later_ones_kept():
    bad = local("2026-11-05", "09:00:00")
    cutoff = bad + H3 + 60
    b = DayBuilder(G, D, "test", eastern_wall_clock_until=cutoff)
    b.add(_poll(bad + H3 + 30, [("t1", None, None, PACIFIC_LON, bad)]))
    b.add(_poll(cutoff + 30, [("t2", None, None, PACIFIC_LON, cutoff)]))
    rows = {r["vehicle_id"]: r for r in b.finish().tables["vehicle_locations"]}
    assert rows["t1"]["event_timestamp"] == iso(bad + H3)
    assert rows["t2"]["event_timestamp"] == iso(cutoff)


def test_a_reread_fix_moves_to_its_service_date():
    late = local("2026-11-04", "23:00:00")  # true 02:00 Eastern on the 5th
    early = local("2026-11-05", "23:00:00")  # true 02:00 Eastern on the 6th
    b = DayBuilder(G, D, "test", eastern_wall_clock_until=early + H3 + 60)
    b.add(_poll(late + H3 + 30, [("t1", None, None, PACIFIC_LON, late)]))
    b.add(_poll(early + H3 + 30, [("t2", None, None, PACIFIC_LON, early)]))
    (ping,) = b.finish().tables["vehicle_locations"]
    assert ping["event_timestamp"] == iso(late + H3)


def test_trip_update_timestamps_follow_their_vehicle_fix():
    bad = A - H3 - 60  # T1 is due at A; the fix is a minute before
    c = bad + H3 + 30
    b = DayBuilder(G, D, "test", eastern_wall_clock_until=c + 60)
    tu = tu_message(c, [("T1", SD, [(3, 60)])])
    tu.entity[0].trip_update.vehicle.id = "t1"
    tu.entity[0].trip_update.timestamp = bad
    b.add(Poll(c, vp_message(c, [("t1", "T1", SD, PACIFIC_LON, bad)]), tu, None))
    assert _predictions(b.finish(), 3) == [(iso(bad + H3), iso(C + 60))]


def _desc(start_date=""):
    desc = gtfs_realtime_pb2.TripDescriptor(trip_id="T1")
    if start_date:
        desc.start_date = start_date
    return desc


def test_a_start_date_whose_instance_is_not_running_falls_back():
    earlier = D - timedelta(days=2)
    b = DayBuilder(G, earlier, "test")
    perf, d = b._resolve(_desc(SD), A - 2 * 86400 + 300)
    assert d == earlier
    assert perf is not None
    assert b.skipped["start_date_outside_span"] == 1


def test_a_start_date_whose_instance_is_running_is_kept():
    b = _builder()
    perf, d = b._resolve(_desc(SD), A + 300)
    assert d == D
    assert perf is not None
    assert not b.skipped


def test_without_a_start_date_the_service_date_is_inferred():
    b = _builder()
    assert b._resolve(_desc(), A + 300)[1] == D
    assert not b.skipped


DAILY = [("S", 1, 1, 1, 1, 1, 1, 1, "20260101", "20271231")]
G_CAL = Gtfs(gtfs_zip(calendar=DAILY))
A2 = A + 3600  # T2 leaves A at 09:00


def _actual(pkg, trip, seq):
    (v,) = (
        v
        for v in pkg.tables["stop_visits"]
        if v["trip_id_performed"] == trip and v["trip_stop_sequence"] == seq
    )
    return v["actual_arrival_time"] or v["actual_departure_time"]


def test_a_correctly_tagged_trip_is_unchanged_with_a_calendar():
    pkgs = []
    for g in (G, G_CAL):
        b = DayBuilder(g, D, "test")
        _drive(b, A - 60, C + 120)
        pkgs.append(b.finish())
    plain, cal = pkgs
    for t in ("trips_performed", "stop_visits", "vehicle_locations"):
        assert cal.tables[t] == plain.tables[t]
    assert cal.counts["trips_performed_untagged"] == 0


def test_a_trip_run_under_the_previous_trip_tag_is_recovered():
    b = DayBuilder(G_CAL, D, "test")
    _drive(b, A - 60, C + 60)
    # Back to A, then T2 at 09:00, all still tagged T1.
    for c in range(C + 60, A2 - 120, 30):
        m = C_M * max(0.0, 1 - (c - C - 60) / 1500)
        b.add(_poll(c, [("bus1", "T1", SD, lon_at(m), c)]))
    _drive(b, A2 - 120, A2 + 1260, leaves=A2)
    pkg = b.finish()
    trips = {t["trip_id_performed"]: t for t in pkg.tables["trips_performed"]}
    assert trips.keys() == {"T1", "T2"}
    assert trips["T2"]["vehicle_id"] == "bus1"
    assert abs(_ts(_actual(pkg, "T1", 2)) - B) <= 60
    assert abs(_ts(_actual(pkg, "T2", 2)) - (B + 3600)) <= 60
    assert pkg.counts["trips_performed_untagged"] == 1
    at_b2 = next(
        r
        for r in pkg.tables["vehicle_locations"]
        if r["event_timestamp"] == iso(B + 3600)
    )
    assert at_b2["trip_id_performed"] == at_b2["trip_id_scheduled"] == "T2"
    assert at_b2["trip_stop_sequence"] is None


def test_two_vehicles_on_a_trip_the_one_that_ran_it_owns_it():
    b = _builder()
    for c in range(A - 60, C + 120, 15):
        # bus1 is tagged T1 but parked 1 km off the route.
        b.add(_poll(c, [("bus1", "T1", SD, lon_at(B_M), c, 42.01)]))
    _drive(b, A - 60, C + 120, step=60, vid="bus2")
    pkg = b.finish()
    (trip,) = pkg.tables["trips_performed"]
    assert trip["vehicle_id"] == "bus2"
    assert all(v["actual_departure_time"] for v in pkg.tables["stop_visits"])


# A loop A -> B -> C -> D -> A, 5 min per side: L1 at 08:00, L2 at 08:25.
LOOP_STOPS = [
    ("A", 42.0, -73.80, ""),
    ("B", 42.0, -73.79, ""),
    ("C", 42.007, -73.79, ""),
    ("D", 42.007, -73.80, ""),
]
CORNERS = [(lat, lon) for _, lat, lon, _ in LOOP_STOPS]


def _loop_times(trip, start):
    hms = [f"08:{start + 5 * i:02d}:00" for i in range(5)]
    return [
        (trip, t, t, s, i + 1)
        for i, (t, s) in enumerate(zip(hms, "ABCDA", strict=True))
    ]


def _on_loop(f):
    """(lat, lon) a fraction `f` of the way round the loop."""
    side, part = min(int(f * 4), 3), f * 4 - min(int(f * 4), 3)
    (la0, lo0), (la1, lo1) = CORNERS[side], CORNERS[(side + 1) % 4]
    return la0 + part * (la1 - la0), lo0 + part * (lo1 - lo0)


def test_laps_of_a_loop_under_one_tag_go_to_their_own_trips():
    g = Gtfs(
        gtfs_zip(
            _loop_times("L1", 0) + _loop_times("L2", 25),
            stops=LOOP_STOPS,
            calendar=DAILY,
        )
    )
    b = DayBuilder(g, D, "test")
    t0, t2 = local("2026-11-05", "08:00:00"), local("2026-11-05", "08:25:00")
    for c in range(t0 - 120, t2 + 1260, 15):
        lap = 0 if c < t2 else t2
        f = min(max((c - (lap or t0)) / 1200, 0.0), 1.0)
        lat, lon = _on_loop(f)
        b.add(_poll(c, [("bus1", "L1", SD, lon, c, lat)]))
    pkg = b.finish()
    assert {t["trip_id_performed"] for t in pkg.tables["trips_performed"]} == {
        "L1",
        "L2",
    }
    assert abs(_ts(_actual(pkg, "L1", 5)) - (t0 + 1200)) <= 60
    assert abs(_ts(_actual(pkg, "L2", 1)) - t2) <= 60
    assert abs(_ts(_actual(pkg, "L2", 3)) - (t2 + 600)) <= 60
    assert abs(_ts(_actual(pkg, "L2", 5)) - (t2 + 1200)) <= 60


def _ts(s):
    return int(datetime.fromisoformat(s).timestamp())
