"""Fixtures shared by the publish and replay tests."""

import pytest
from helpers import (
    gtfs_zip,
    local,
    lon_at,
    put_polls,
    put_static,
    tu_message,
    vp_message,
)
from obstore.store import MemoryStore

from gtfs_zone_rt_archive.gtfs import Gtfs

SD = "20261105"


@pytest.fixture
def stores():
    """(raw, tides): feed `f` recorded on 2026-11-05, nothing published yet."""
    raw_store, tides_store = MemoryStore(), MemoryStore()
    data = gtfs_zip()
    put_static(raw_store, "f", data, local("2026-11-04", "20:00:00"))
    line = Gtfs(data).trips["T1"].line
    a = local("2026-11-05", "08:00:00")
    polls = []
    for c in range(a - 120, a + 1500, 15):
        m = max(0.0, (c - a) / 600 * line.dists[1])
        vp = vp_message(c, [("bus1", "T1", SD, lon_at(m), c)])
        tu = tu_message(c, [("T1", SD, [(2, 60 if c < a + 300 else 90)])])
        polls.append((c, vp, tu))
    put_polls(raw_store, "f", polls)
    return raw_store, tides_store
