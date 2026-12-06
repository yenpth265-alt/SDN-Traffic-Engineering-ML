"""TC-I01: SDN lấy lịch sử demand tăng dần từ Data (chỉ bin mới) khi tick liên tiếp.

Yêu cầu: kết quả ghép phải giống hệt lấy đủ cửa sổ; mọi trường hợp bất thường quay về lấy đủ.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlparse

from sdn.adapters.data_demand_history_provider import (
    DataAPIDemandHistoryProvider,
    DataDemandHistoryConfig,
)
from sdn.controller.state_manager import format_utc_timestamp, parse_utc_timestamp

RUN_ID = "run_tci01_incremental"
MEAS_START = datetime(2026, 12, 6, 1, 0, 0, tzinfo=timezone.utc)
FLOWS = sorted((hex(s * 256 + d) for s in range(1, 9) for d in range(1, 9)
                if (s - 1) // 2 != (d - 1) // 2), key=lambda x: int(x, 16))
L = 30


def _row(flow, k, *, valid=True):
    ws = MEAS_START + timedelta(seconds=k)
    we = ws + timedelta(seconds=1)
    return {
        "run_id": RUN_ID,
        "flow_group_id": flow,
        "bin_index": k,
        "window_start_utc": format_utc_timestamp(ws),
        "window_end_utc": format_utc_timestamp(we),
        "requested_mbps": round(1.0 + FLOWS.index(flow) * 0.01 + k * 0.001, 4) if valid else None,
        "released_at_utc": format_utc_timestamp(we),
        "available_at_utc": format_utc_timestamp(we + timedelta(milliseconds=50)),
        "release_record_id": f"net:{RUN_ID}:{flow}:{k}",
        "source_kind": "RELEASED_DEMAND",
        "valid": valid,
        "reason": None if valid else "MISSING",
    }


class FakeData:
    """Trả lời GET demand-history?format=sdn như Data: lọc theo [cutoff-lookback, cutoff)."""

    def __init__(self, missing=()):
        self.missing = set(missing)  # {(flow, bin)} chưa có trong Data
        self.queries = []

    def __call__(self, url, headers, timeout_s):
        q = parse_qs(urlparse(url).query)
        cutoff = parse_utc_timestamp(q["cutoff"][0])
        lookback = int(q["lookback"][0])
        self.queries.append(lookback)
        end_bin = int((cutoff - MEAS_START).total_seconds())
        rows = [_row(f, k) for k in range(end_bin - lookback, end_bin) for f in FLOWS
                if (f, k) not in self.missing]
        return 200, json.dumps(rows)


def _provider(fake, incremental=True):
    return DataAPIDemandHistoryProvider(
        DataDemandHistoryConfig(endpoint_base_url="http://data.local:8000", api_key="k",
                                incremental_fetch=incremental),
        http_get_fn=fake,
    )


def _fetch(provider, cutoff_bin):
    cutoff = MEAS_START + timedelta(seconds=cutoff_bin)
    return provider.fetch_demand_history(
        RUN_ID,
        history_cutoff_utc=format_utc_timestamp(cutoff),
        snapshot_as_of_utc=format_utc_timestamp(cutoff + timedelta(milliseconds=300)),
        lookback_L=L,
    )


def _keyed(records):
    return [(r.flow_group_id, r.bin_index, r.requested_mbps, r.available_at_utc) for r in records]


def test_consecutive_ticks_fetch_only_the_new_bin_and_match_full_fetch():
    fake = FakeData()
    provider = _provider(fake)
    first = _fetch(provider, 30)
    assert fake.queries == [L] and len(first) == 48 * L
    for cutoff in range(31, 40):
        incremental = _fetch(provider, cutoff)
        full = _fetch(_provider(FakeData(), incremental=False), cutoff)
        assert _keyed(incremental) == _keyed(full)
    assert fake.queries == [L] + [1] * 9


def test_non_consecutive_tick_falls_back_to_full_window():
    fake = FakeData()
    provider = _provider(fake)
    _fetch(provider, 30)
    _fetch(provider, 32)  # bỏ qua tick 31
    assert fake.queries == [L, L]


def test_incomplete_new_bin_falls_back_to_full_window():
    fake = FakeData()
    provider = _provider(fake)
    _fetch(provider, 30)
    fake.missing = {(FLOWS[0], 30)}  # bin 30 của một luồng chưa có
    records = _fetch(provider, 31)
    assert fake.queries == [L, 1, L]
    assert len(records) == 48 * L - 1


def test_incomplete_previous_window_is_never_reused():
    fake = FakeData(missing={(FLOWS[3], 5)})
    provider = _provider(fake)
    _fetch(provider, 30)          # cửa sổ thiếu 1 dòng
    fake.missing = set()
    records = _fetch(provider, 31)
    assert fake.queries == [L, L]
    assert len(records) == 48 * L


def test_incremental_can_be_disabled():
    fake = FakeData()
    provider = _provider(fake, incremental=False)
    _fetch(provider, 30)
    _fetch(provider, 31)
    assert fake.queries == [L, L]
