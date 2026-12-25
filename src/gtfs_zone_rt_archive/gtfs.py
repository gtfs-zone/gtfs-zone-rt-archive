"""Static GTFS snapshots: which one was live on a date, schedules and trip paths."""

from __future__ import annotations

import csv
import io
import json
import logging
import math
import zipfile
from bisect import bisect_right
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from functools import cached_property
from itertools import pairwise
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from shapely.geometry import LineString, Point
from tzfpy import get_tz

if TYPE_CHECKING:
    from collections.abc import Iterator

log = logging.getLogger(__name__)

# GTFS route_type to the TIDES trips_performed.route_type label.
ROUTE_TYPES = {
    "0": "Tram / Streetcar / Light rail",
    "1": "Subway / Metro",
    "2": "Rail",
    "3": "Bus",
    "4": "Ferry",
    "5": "Cable tram",
    "6": "Aerial lift",
    "7": "Funicular",
    "11": "Trolleybus",
    "12": "Monorail",
}
# A trip instance whose window holds an observation +- this many seconds is
# preferred over one that merely starts closer to it.
SLACK = 3600
DAY = 86400
# Consecutive stops this far apart mark a trip as having a day jump.
DAY_JUMP = 12 * 3600
# Metres within the closest pass of a shape that an earlier pass may be, and
# still be taken as the stop's position (out-and-back legs share a road).
PASS_TOLERANCE = 25


def seconds(t: str) -> int | None:
    """GTFS HH:MM:SS (hours may pass 24) to seconds after `service_day_start`."""
    if not t:
        return None
    h, m, s = t.strip().split(":")
    return int(h) * 3600 + int(m) * 60 + int(s)


def metric(lat: float, lon: float, cos_lat: float) -> tuple[float, float]:
    """Equirectangular metres, good enough over one trip."""
    return lon * cos_lat * 111320, lat * 110540


@dataclass(frozen=True)
class StopTime:
    stop_id: str
    stop_sequence: int
    arrival: int | None
    departure: int | None
    timepoint: bool | None
    lat: float
    lon: float


@dataclass(frozen=True)
class Trip:
    trip_id: str
    route_id: str
    shape_id: str | None
    direction_id: int | None
    block_id: str | None
    stop_times: tuple[StopTime, ...]
    frequency: bool
    # A day jump between consecutive stops, left as published.
    day_jump: bool = False
    shape: Shape | None = field(default=None, compare=False)
    service_id: str | None = None

    @cached_property
    def line(self) -> TripLine | None:
        if len(self.stop_times) < 2:
            return None
        if self.shape is not None:
            return self.shape.line(self.stop_times)
        return TripLine(self.stop_times)

    @cached_property
    def offsets(self) -> list[tuple[int, int]] | None:
        """(arrival, departure) seconds per stop, gaps interpolated by distance."""
        known = [
            (i, st.arrival if st.arrival is not None else st.departure)
            for i, st in enumerate(self.stop_times)
            if st.arrival is not None or st.departure is not None
        ]
        if not known:
            return None
        dist = self.line.dists if self.line else [0.0] * len(self.stop_times)
        out: list[tuple[int, int]] = []
        for i, st in enumerate(self.stop_times):
            if st.arrival is not None or st.departure is not None:
                arr = st.arrival if st.arrival is not None else st.departure
                dep = st.departure if st.departure is not None else st.arrival
                assert arr is not None and dep is not None
                out.append((arr, dep))
                continue
            before = [k for k in known if k[0] < i]
            after = [k for k in known if k[0] > i]
            if not before or not after:
                edge = (before or after)[-1 if before else 0][1]
                out.append((edge, edge))
                continue
            (i0, t0), (i1, t1) = before[-1], after[0]
            span = dist[i1] - dist[i0]
            share = (dist[i] - dist[i0]) / span if span > 0 else (i - i0) / (i1 - i0)
            t = round(t0 + share * (t1 - t0))
            out.append((t, t))
        return out

    @cached_property
    def index_of_sequence(self) -> dict[int, int]:
        return {st.stop_sequence: i for i, st in enumerate(self.stop_times)}


class Shape:
    """A shapes.txt shape, shared by its trips, with their lines by stop pattern."""

    def __init__(self, points: tuple[tuple[float, float], ...]) -> None:
        self.points = points
        self._lines: dict[tuple[str, ...], TripLine] = {}

    def line(self, stops: tuple[StopTime, ...]) -> TripLine:
        key = tuple(s.stop_id for s in stops)
        if key not in self._lines:
            self._lines[key] = TripLine(stops, self.points)
        return self._lines[key]


class TripLine:
    """A trip's path in metres: its shape, else the polyline through its stops."""

    def __init__(
        self,
        stops: tuple[StopTime, ...],
        shape: tuple[tuple[float, float], ...] | None = None,
    ) -> None:
        self.cos_lat = math.cos(math.radians(stops[0].lat))
        self.xy = [metric(s.lat, s.lon, self.cos_lat) for s in stops]
        path = (
            [metric(lat, lon, self.cos_lat) for lat, lon in shape]
            if shape and len(shape) > 1
            else self.xy
        )
        self.line = LineString(path)
        cum = [0.0]
        for a, b in pairwise(path):
            cum.append(cum[-1] + math.dist(a, b))
        # Each stop is placed on the path after the previous one, so loops and
        # out-and-back trips keep their order.
        self.dists: list[float] = []
        for c in self.xy:
            prev = self.dists[-1] if self.dists else 0.0
            self.dists.append(max(prev, _along(path, cum, c, prev)))

    def fix(
        self, ts: int, lat: float, lon: float
    ) -> tuple[int, float, tuple[float, float]]:
        """(ts, distance along the line, metric xy) of one GPS fix."""
        xy = metric(lat, lon, self.cos_lat)
        return ts, self.line.project(Point(xy)), xy


def _along(
    path: list[tuple[float, float]],
    cum: list[float],
    p: tuple[float, float],
    start: float,
) -> float:
    """Distance along `path` of point `p`, at or after `start`.

    Takes the first pass within PASS_TOLERANCE of the closest pass, at its
    nearest point.
    """
    first = min(max(bisect_right(cum, start) - 1, 0), len(path) - 2)
    passes: list[tuple[float, float]] = []  # (offset, along) per segment
    for k in range(first, len(path) - 1):
        (ax, ay), (bx, by) = path[k], path[k + 1]
        seg = cum[k + 1] - cum[k]
        t = 0.0
        if seg > 0:
            t = ((p[0] - ax) * (bx - ax) + (p[1] - ay) * (by - ay)) / seg**2
            t = min(max(t, (start - cum[k]) / seg, 0.0), 1.0)
        x, y = ax + t * (bx - ax), ay + t * (by - ay)
        passes.append((math.dist(p, (x, y)), cum[k] + t * seg))
    best = min(o for o, _ in passes)
    i = next(i for i, (o, _) in enumerate(passes) if o <= best + PASS_TOLERANCE)
    while i + 1 < len(passes) and passes[i + 1][0] < passes[i][0]:
        i += 1
    return passes[i][1]


def _rows(z: zipfile.ZipFile, name: str) -> Iterator[dict[str, str]]:
    if name not in z.namelist():
        return
    with z.open(name) as f:
        yield from csv.DictReader(io.TextIOWrapper(f, "utf-8-sig"))


_DAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")


def _date(v: str) -> date:
    return datetime.strptime(v.strip(), "%Y%m%d").date()


def _calendar(
    z: zipfile.ZipFile,
) -> dict[str, tuple[tuple[bool, ...], date, date]]:
    """calendar.txt: service_id to (runs by weekday, start date, end date)."""
    out = {}
    for r in _rows(z, "calendar.txt"):
        try:
            days = tuple(r[k].strip() == "1" for k in _DAYS)
            out[r["service_id"]] = (days, _date(r["start_date"]), _date(r["end_date"]))
        except (KeyError, AttributeError, ValueError):
            continue
    return out


def _calendar_dates(z: zipfile.ZipFile) -> dict[tuple[str, date], bool]:
    """calendar_dates.txt: (service_id, date) to added (True) or removed."""
    out = {}
    for r in _rows(z, "calendar_dates.txt"):
        try:
            out[(r["service_id"], _date(r["date"]))] = (
                r["exception_type"].strip() == "1"
            )
        except (KeyError, AttributeError, ValueError):
            continue
    return out


def _int(v: str | None) -> int | None:
    return int(v) if v not in (None, "") else None


@dataclass(frozen=True)
class Rezoned:
    stop_id: str
    declared: str
    true: str
    # Seconds to add to the stop's times: declared minus true UTC offset.
    shift: int


def _offset(zone: str, d: date) -> int | None:
    try:
        off = datetime(d.year, d.month, d.day, 12, tzinfo=ZoneInfo(zone)).utcoffset()
    except (ZoneInfoNotFoundError, ValueError):
        return None
    return int(off.total_seconds()) if off is not None else None


def _rezoned(
    stop_id: str, declared: str, lat: float, lon: float, d: date
) -> Rezoned | None:
    """The stop, if its stop_timezone has another UTC offset than the zone at
    its coordinates on `d`."""
    true = get_tz(lon, lat)
    if not true or true.startswith("Etc/") or true == declared:
        return None
    declared_off, true_off = _offset(declared, d), _offset(true, d)
    if declared_off is None or true_off is None or declared_off == true_off:
        return None
    return Rezoned(stop_id, declared, true, declared_off - true_off)


def _times(st: StopTime) -> list[int]:
    return [t for t in (st.arrival, st.departure) if t is not None]


def _shift(st: StopTime, by: int) -> StopTime:
    return replace(
        st,
        arrival=st.arrival + by if st.arrival is not None else None,
        departure=st.departure + by if st.departure is not None else None,
    )


def _has_day_jump(sts: list[StopTime]) -> bool:
    timed = [t for t in (_times(st) for st in sts) if t]
    return any(min(b) - max(a) >= DAY_JUMP for a, b in pairwise(timed))


def _remove_day_jumps(sts: list[StopTime]) -> list[StopTime]:
    """Take whole days out wherever consecutive stops are a day or more apart."""
    out: list[StopTime] = []
    previous: int | None = None
    back = 0
    for st in sts:
        st = _shift(st, -back)
        times = _times(st)
        if times and previous is not None:
            days = (min(times) - previous) // DAY
            if days > 0:
                back += days * DAY
                st = _shift(st, -days * DAY)
                times = _times(st)
        if times:
            previous = max(times)
        out.append(st)
    return out


class Gtfs:
    def __init__(self, data: bytes, on: date | None = None) -> None:
        """Load a snapshot; `on` is the service date used for UTC offsets when
        retiming stops whose stop_timezone disagrees with their location."""
        on = on or date.today()
        z = zipfile.ZipFile(io.BytesIO(data))
        agencies = list(_rows(z, "agency.txt"))
        self.tz = ZoneInfo(agencies[0]["agency_timezone"])
        self.agency = agencies[0].get("agency_name") or None
        self.route_type = {
            r["route_id"]: ROUTE_TYPES.get(r.get("route_type", ""))
            for r in _rows(z, "routes.txt")
        }
        stops: dict[str, tuple[float, float]] = {}
        shifts: dict[str, Rezoned] = {}
        for r in _rows(z, "stops.txt"):
            if not (r.get("stop_lat") and r.get("stop_lon")):
                continue
            lat, lon = float(r["stop_lat"]), float(r["stop_lon"])
            stops[r["stop_id"]] = (lat, lon)
            if r.get("stop_timezone"):
                rz = _rezoned(r["stop_id"], r["stop_timezone"], lat, lon, on)
                if rz is not None:
                    shifts[rz.stop_id] = rz
        frequency = {r["trip_id"] for r in _rows(z, "frequencies.txt")}
        self._calendar = _calendar(z)
        self._calendar_dates = _calendar_dates(z)
        shape_rows: dict[str, list[tuple[int, float, float]]] = {}
        for r in _rows(z, "shapes.txt"):
            try:
                pt = (
                    int(r["shape_pt_sequence"]),
                    float(r["shape_pt_lat"]),
                    float(r["shape_pt_lon"]),
                )
            except (KeyError, TypeError, ValueError):
                continue
            shape_rows.setdefault(r["shape_id"], []).append(pt)
        shapes = {
            sid: Shape(tuple((lat, lon) for _, lat, lon in sorted(pts)))
            for sid, pts in shape_rows.items()
            if len(pts) > 1
        }
        by_trip: dict[str, list[StopTime]] = {}
        for r in _rows(z, "stop_times.txt"):
            pos = stops.get(r["stop_id"])
            if pos is None:
                continue
            tp = r.get("timepoint", "")
            by_trip.setdefault(r["trip_id"], []).append(
                StopTime(
                    stop_id=r["stop_id"],
                    stop_sequence=int(r["stop_sequence"]),
                    arrival=seconds(r.get("arrival_time", "")),
                    departure=seconds(r.get("departure_time", "")),
                    timepoint={"0": False, "1": True}.get(tp.strip()),
                    lat=pos[0],
                    lon=pos[1],
                )
            )
        self.trips: dict[str, Trip] = {}
        self._dates: dict[tuple[str, str | None, int], date | None] = {}
        used: set[str] = set()
        retimed = jumped = 0
        for r in _rows(z, "trips.txt"):
            sts = by_trip.get(r["trip_id"])
            if not sts:
                continue
            sts.sort(key=lambda s: s.stop_sequence)
            day_jump = _has_day_jump(sts)
            hit = {st.stop_id for st in sts if st.stop_id in shifts}
            if day_jump and hit:
                sts = _remove_day_jumps(
                    [
                        _shift(st, shifts[st.stop_id].shift)
                        if st.stop_id in hit
                        else st
                        for st in sts
                    ]
                )
                used |= hit
                retimed += 1
                day_jump = False
            elif day_jump:
                jumped += 1
            self.trips[r["trip_id"]] = Trip(
                trip_id=r["trip_id"],
                route_id=r["route_id"],
                shape_id=r.get("shape_id") or None,
                direction_id=_int(r.get("direction_id")),
                block_id=r.get("block_id") or None,
                stop_times=tuple(sts),
                frequency=r["trip_id"] in frequency,
                day_jump=day_jump,
                shape=shapes.get(r.get("shape_id") or ""),
                service_id=r.get("service_id") or None,
            )
        self.rezoned = [shifts[s] for s in sorted(used)]
        self.counts = {
            "schedule_retimed_trips": retimed,
            "schedule_day_jump_trips": jumped,
        }
        if retimed or jumped:
            log.info(
                "re-zoned stops %s; retimed %d trips; kept %d trips with day jumps",
                ", ".join(f"{z.stop_id} {z.declared} -> {z.true}" for z in self.rezoned)
                or "none",
                retimed,
                jumped,
            )

    def runs(self, trip: Trip, d: date) -> bool | None:
        """Whether `trip` runs on service date `d`; None without a calendar."""
        if not (self._calendar or self._calendar_dates) or trip.service_id is None:
            return None
        exception = self._calendar_dates.get((trip.service_id, d))
        if exception is not None:
            return exception
        cal = self._calendar.get(trip.service_id)
        return cal is not None and cal[1] <= d <= cal[2] and cal[0][d.weekday()]

    def service_day_start(self, d: date) -> int:
        """Epoch that GTFS times of service day `d` count from: noon minus 12 h.

        An hour off local midnight on the days the clocks change.
        """
        return int(local_noon(d, self.tz)) - DAY // 2

    def schedule(
        self, trip: Trip, d: date, start_time: str | None = None
    ) -> list[tuple[int, int]] | None:
        """(arrival, departure) epochs per stop of one trip instance.

        A frequency-based trip is shifted so its first departure is `start_time`.
        """
        offsets = trip.offsets
        if offsets is None:
            return None
        base = self.service_day_start(d)
        if trip.frequency:
            start = seconds(start_time or "")
            if start is None:
                return None
            base += start - offsets[0][1]
        return [(base + a, base + dep) for a, dep in offsets]

    @staticmethod
    def in_span(sched: list[tuple[int, int]], t: float) -> bool:
        """Whether epoch `t` is within SLACK of a schedule's first departure to
        last arrival."""
        return sched[0][1] - SLACK <= t <= sched[-1][0] + SLACK

    def service_date(self, trip: Trip, t: float, start_time: str | None) -> date | None:
        """The service date of the instance of `trip` observed at epoch `t`.

        Prefers instances whose scheduled span (+- SLACK) holds `t`, then the
        one whose first departure is closest to it. Memoized per 5 minutes.
        """
        memo = (trip.trip_id, start_time, int(t) // 300)
        if memo not in self._dates:
            self._dates[memo] = self._service_date(trip, t, start_time)
        return self._dates[memo]

    def _service_date(
        self, trip: Trip, t: float, start_time: str | None
    ) -> date | None:
        local = datetime.fromtimestamp(t, self.tz).date()
        best: tuple[bool, float, date] | None = None
        for back in range(-1, 4):
            d = local - timedelta(days=back)
            sched = self.schedule(trip, d, start_time)
            if sched is None:
                return None
            key = (not self.in_span(sched, t), abs(sched[0][1] - t), d)
            if best is None or key < best:
                best = key
        return best[2] if best else None


def pick_static(static_log: bytes, at: float) -> str | None:
    """sha8 of the snapshot live at epoch `at`: the last check at or before it,
    else the first one after."""
    checks: list[tuple[float, str]] = []
    for text in static_log.decode().splitlines():
        try:
            line: dict[str, Any] = json.loads(text)
        except ValueError:
            continue
        if line.get("sha8"):
            checks.append((float(line["t"]), line["sha8"]))
    checks.sort()
    before = [sha8 for t, sha8 in checks if t <= at]
    if before:
        return before[-1]
    return checks[0][1] if checks else None


def local_noon(d: date, tz: ZoneInfo) -> float:
    return datetime(d.year, d.month, d.day, 12, tzinfo=tz).timestamp()


def local_midnight(d: date, tz: ZoneInfo) -> int:
    """Where calendar day `d` begins on the local clock."""
    return int(datetime(d.year, d.month, d.day, tzinfo=tz).timestamp())
