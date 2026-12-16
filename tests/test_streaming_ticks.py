from dataclasses import replace
from datetime import date
from decimal import Decimal

from unittest.mock import Mock, patch
from types import SimpleNamespace

import pandas as pd
import pytest
from msgspec.structs import replace as replace_config

from backtests.target_model_predictions.run_backtest import DailyPlanningEvent
from backtests.target_model_predictions.run_backtest import prepare_tick_replay_depth_data
from backtests.target_model_predictions.run_backtest import prepare_tick_replay_event_data
from backtests.target_model_predictions.run_backtest import run_engine
from backtests.target_model_predictions.streaming_ticks import StreamingMarketSnapshots
from backtests.target_model_predictions.streaming_ticks import StreamingPlanningContextBuilder
from backtests.target_model_predictions.streaming_ticks import StreamingTickReplay
from backtests.time_range import BacktestTimeRange
from backtests.data_providers.historical_ticks import HistoricalTick
from strategies.target_quantities import TargetQuantityStrategy
from strategies.position_cost import CostFill, PositionCheckpoint
from nautilus_trader.model.data import CustomData, DataType
from nautilus_trader.model.enums import OrderStatus
from tests.test_opening_auction import replay_fixture, timestamp
from trading_orchestration.adapters.market_runtime import NautilusMarketRuntime
from trading_orchestration.adapters.exposure_snapshot_provider import ExposureSnapshotProvider


class MemoryTicks:
    delay_ns = 0

    def __init__(self, rows):
        self.rows = rows
        self.loads = []

    def load(self, *, start, end, symbols, allow_empty=False):
        self.loads.append((pd.Timestamp(start), pd.Timestamp(end), frozenset(symbols)))
        return self._select(start, end, symbols)

    def _select(self, start, end, symbols):
        start, end = pd.Timestamp(start).value, pd.Timestamp(end).value
        return sorted((row for row in self.rows if start <= row.ts_init < end and row.symbol in symbols),
                      key=lambda row: (row.ts_init, row.symbol, row.ts_event))

    def snapshot(self, *, start, end, symbols, first_tradable=False):
        rows = self._select(start, end, symbols)
        result = {}
        if first_tradable:
            for row in rows:
                if row.kind != "indicative":
                    result.setdefault(row.symbol, row)
        else:
            for row in rows:
                result[row.symbol] = row
        return list(result.values())


@pytest.fixture
def weekend_stream():
    host = Mock()
    window = BacktestTimeRange.parse('2026-12-11 09:20', '2026-12-14 10:30')
    stream = StreamingTickReplay(host=host, provider=Mock(), time_range=window, minutes=15,
                                 instruments={}, days=[date(2026, 12, 11), date(2026, 12, 14)],
                                 event_batch=None, planning_event=None, depth_batch=None, module=None,
                                 replay_symbols={'000001.SZ'}, cancel_ns=100_000_000)
    try:
        yield stream
    finally:
        stream._pool.shutdown()


def test_weekend_poll_resumes_before_trigger_and_preserves_pending_wakeup(weekend_stream):
    clock = weekend_stream.host.clock
    bridge = weekend_stream.host.orchestration
    due = pd.Timestamp('2026-12-12 09:24:20', tz='Asia/Shanghai')
    clock.next_time_ns.return_value = due.value - 2_000_000_000
    clock.timestamp_ns.return_value = clock.next_time_ns.return_value
    bridge.config.poll_interval_secs = 0.5
    bridge.engine.lifecycle = 'ready'
    bridge.engine.owner_task.return_value = None
    bridge.engine.snapshot.return_value = {'runs': []}
    bridge._event_pending = False
    bridge.scheduled_triggers = {'auction': SimpleNamespace(next_times={'plan': due})}
    weekend_stream.host.cache.orders_open.return_value = []
    weekend_stream.host.cache.orders_inflight.return_value = []
    weekend_stream.configure_polling()
    poll = clock.set_time_alert_ns.call_args.kwargs['callback']
    poll(None)
    assert clock.set_time_alert_ns.call_args.args[1] == due.value - 500_000_000
    bridge._event_pending = True
    bridge.scheduled_triggers.clear()
    clock.timestamp_ns.return_value = due.value
    poll(None)
    assert clock.set_time_alert_ns.call_args.args[1] == due.value + 500_000_000


def test_cancel_uses_first_observation_including_inactive_symbols(weekend_stream):
    sent = pd.Timestamp('2026-12-11 09:36:00.500', tz='Asia/Shanghai').value
    due = sent + 100_000_000
    observed = due + 11_000_000
    weekend_stream.schedule_settlement(sent, 'cancel')
    assert not weekend_stream._settlement_boundaries(sent, due)
    lookup = weekend_stream.provider.next_observation
    lookup.return_value = observed
    markers = weekend_stream._settlement_boundaries(due, observed + 1)
    assert [marker.ts_init for marker in markers] == [observed]
    assert pd.Timestamp(lookup.call_args.kwargs['start']).value == due
    assert lookup.call_args.kwargs['symbols'] == {'000001.SZ'}
    assert not weekend_stream.settlements


def replay_config(start, end, window):
    return SimpleNamespace(
        exchange_timezone="Asia/Shanghai", start=start, end=end, daily_window=window,
        tick_file=None, tick_table="ricequant_stock_tick",
    )


def install_stream(engine, strategy, ticks, config, days, *, minutes=1, universe='active'):
    engine.clear_data()
    date_range = BacktestTimeRange.parse(config.start, config.end, daily_window=config.daily_window)
    strategy.configure_replay_time_range(date_range)
    symbols = {instrument.symbol.value: instrument for instrument in engine.cache.instruments()}
    provider = MemoryTicks(ticks)
    stream = StreamingTickReplay(
        host=strategy, provider=provider, time_range=date_range, minutes=minutes, universe=universe,
        instruments=symbols, days=days, module=strategy._auction_replay_module,
        event_batch=lambda rows: prepare_tick_replay_event_data(config, rows, symbols, capture_auction=False),
        planning_event=lambda day, stamp, plan: CustomData(
            DataType(DailyPlanningEvent), DailyPlanningEvent(day, {}, {}, stamp, stamp, allow_planning=plan)),
        depth_batch=lambda rows: prepare_tick_replay_depth_data(rows, symbols, sequence_start=stream.next_sequence),
    )
    strategy.market_snapshots = StreamingMarketSnapshots(strategy.config, NautilusMarketRuntime(strategy), stream)
    strategy.planning_context_builder = StreamingPlanningContextBuilder(strategy, stream)
    strategy._auction_replay_model.bounded = True
    strategy.streaming_tick_replay = stream
    return stream, provider


@pytest.mark.parametrize('minutes', [1, 5, 15, 30, 60])
@pytest.mark.parametrize('universe', ['all', 'active'])
def test_three_way_parity_with_delayed_auction(minutes, universe):
    ticks = []
    config = replay_config('2026-07-08 09:22:58', '2026-07-08 09:25:01', '09:22:58-09:25:01')

    def run(streamed):
        engine, strategy, _, _ = replay_fixture(auction_receive_delay_ms=200,
            transform_rows=None if streamed else lambda rows: ticks.extend(rows) or rows)
        try:
            stream = None
            if streamed:
                stream, _ = install_stream(engine, strategy, ticks, config, [date(2026, 7, 8)],
                                           minutes=minutes, universe=universe)
                strategy.orchestration.publish_operator_state = False
            else:
                assert strategy.orchestration.publish_operator_state
                strategy.configure_replay_time_range(BacktestTimeRange.parse(config.start, config.end))
            run_engine(engine, config, stream=stream)
            orders = [(str(order.client_order_id), str(order.instrument_id), order.ts_init,
                       order.quantity, order.price, order.status, order.filled_qty)
                      for order in engine.cache.orders()]
            fills = engine.trader.generate_fills_report()
            assert orders and not fills.empty
            return (strategy._target_quantities, sorted(orders),
                    fills[['instrument_id', 'last_qty', 'last_px', 'ts_event', 'commission']].to_dict('records'),
                    [(row.now_ns, row.action, row.reason) for row in strategy.orchestration.engine.records])
        finally:
            engine.dispose()

    assert run(False) == run(True)


@pytest.mark.parametrize('side', ['bid', 'ask'])
@pytest.mark.parametrize('reopen', [False, True])
def test_single_side_replaces_book_without_inventing_liquidity(side, reopen):
    day = date(2026, 7, 8)
    config = replay_config('2026-07-08 14:30:00', '2026-07-08 14:30:03', None)
    first = timestamp('2026-07-08 14:30:00')
    second = first + 2_000_000_000
    restored = second + 250_000_000

    def run(mode):
        ticks = []

        def select(rows):
            for row in rows:
                if row.ts_init == first:
                    ticks.append(replace(row, last_price=row.bid_price))
                elif row.ts_init == second:
                    ticks.append(replace(row, last_price=row.bid_price - .01,
                                         bid_price=row.bid_price if side == 'bid' else 0,
                                         ask_price=row.bid_price if side == 'ask' else 0,
                                         bid_size=10000 if side == 'bid' else 0,
                                         ask_size=10000 if side == 'ask' else 0))
            if reopen:
                ticks.extend(replace(row, ts_event=restored, ts_init=restored,
                                     bid_price=row.bid_price - .01, ask_price=row.bid_price)
                             for row in rows if row.ts_init == first)
            return ticks

        engine, strategy, _, _ = replay_fixture(continuous=True, auction_enabled=False, transform_rows=select)
        try:
            strategy.configure_replay_time_range(BacktestTimeRange.parse(config.start, config.end))
            stream = None
            if mode != 'full':
                stream, _ = install_stream(engine, strategy, ticks, config, [day], universe=mode)
            run_engine(engine, config, stream=stream)
            assert strategy._last_market_data_ts_event == (restored if reopen else second)
            assert strategy._last_quote_tick_ts_event == (restored if reopen else first)
            orders = engine.cache.orders()
            assert orders
            for order in orders:
                iid = str(order.instrument_id)
                book = strategy._depth_books[iid]
                if reopen:
                    assert book.ts_event == restored and book.bids and book.asks
                    assert int(order.filled_qty) > 0 and order.ts_last == restored
                    continue
                assert book.ts_event == second
                assert bool(book.bids) == (side == 'bid')
                assert bool(book.asks) == (side == 'ask')
                assert strategy.tick_snapshot_for(iid).last_price == next(
                    row.last_price for row in ticks if row.ts_event == second and row.symbol == order.instrument_id.symbol.value)
                assert int(order.filled_qty) == 0
            return sorted((str(order.instrument_id), order.ts_init, order.status, order.filled_qty) for order in orders)
        finally:
            engine.dispose()

    baseline = run('full')
    assert run('all') == run('active') == baseline


def test_cost_pruning_keeps_partial_reduction_until_confirmed_flat():
    engine, strategy, _, _ = replay_fixture()
    try:
        days = [date(2026, 7, number) for number in [8, 9, 10, 13]]
        iid = '000001.SZ.QMT'
        strategy._backtest_position_checkpoints[iid] = {
            day: PositionCheckpoint(day, True, qty) for day, qty in zip(days, [200, 100, 0, 100])}
        strategy._stream_cost_fills[iid] = {(day, str(day)): CostFill(day, str(day), 1, side,
            Decimal(qty), Decimal(10)) for day, side, qty in zip(days, ['buy', 'sell', 'sell', 'buy'], [200, 100, 100, 100])}
        strategy.prune_stream_cost_history(days[2])
        assert len(strategy._stream_cost_fills[iid]) == 4
        strategy.prune_stream_cost_history(days[3])
        assert list(strategy._backtest_position_checkpoints[iid]) == days[2:]
        assert list(strategy._stream_cost_fills[iid]) == [(days[3], str(days[3]))]
    finally:
        engine.dispose()


def test_stream_replays_auction_with_same_targets_and_fills():
    ticks = []
    def capture(rows):
        ticks.extend(rows)
        return rows

    baseline, baseline_strategy, _, _ = replay_fixture(transform_rows=capture)
    streamed, strategy, _, _ = replay_fixture()
    config = replay_config("2026-07-08 09:22:58", "2026-07-08 09:25:01", "09:22:58-09:25:01")
    baseline_strategy.configure_replay_time_range(BacktestTimeRange.parse(config.start, config.end))
    stream, provider = install_stream(streamed, strategy, ticks, config, [date(2026, 7, 8)])
    try:
        run_engine(baseline, config)
        with (
            patch.object(strategy, "refresh_target_instruments") as refresh,
            patch.object(TargetQuantityStrategy, "_within_pre_open_quote_log_window") as quote_log,
            patch.object(TargetQuantityStrategy, "_log_depth_event_probe") as depth_probe,
            patch.object(TargetQuantityStrategy, "_should_log_order_book_depth_sample") as depth_log,
        ):
            run_engine(streamed, config, stream=stream)
        for callback in (refresh, quote_log, depth_probe, depth_log):
            callback.assert_not_called()
        expected = baseline.trader.generate_fills_report()
        actual = streamed.trader.generate_fills_report()
        fields = ["instrument_id", "order_side", "last_qty", "last_px", "ts_event"]
        assert not expected.empty
        assert expected[fields].to_dict("records") == actual[fields].to_dict("records")
        assert strategy._target_quantities == baseline_strategy._target_quantities
        first, end, _ = provider.loads[0]
        assert end - first <= pd.Timedelta(seconds=strategy.config.price_trend_window_secs)
        assert end.strftime('%H:%M:%S') >= strategy.config.auction_start_time
        assert provider.loads[1][0] >= end
    finally:
        baseline.dispose()
        streamed.dispose()


def test_target_committed_by_deferred_timer_receives_first_new_tick():
    stamp = timestamp("2026-07-08 14:30:00")
    correction = stamp + 250_000_000
    ticks = [
        HistoricalTick("000001.SZ", "quote", stamp, stamp, 10, 10.01, 10000, 10000, 10, 10),
        HistoricalTick("000002.SZ", "quote", stamp, stamp, 20, 20.01, 10000, 10000, 20, 20),
        HistoricalTick("000002.SZ", "quote", correction + 2, correction + 2, 19, 19.01, 10000, 10000, 20, 20),
    ]
    engine, strategy, _, _ = replay_fixture(auction_enabled=False)
    config = replay_config("2026-07-08 14:30:00", "2026-07-08 14:30:01", "14:30-14:31")
    stream, provider = install_stream(engine, strategy, ticks, config, [date(2026, 7, 8)])
    original = strategy.on_start
    observed = []
    original_quote = strategy.on_quote_tick
    day = date(2026, 7, 8)
    iid = "000002.SZ.QMT"

    def start():
        original()
        def wake(_):
            strategy.orchestration.wake_event()
        strategy.clock.set_time_alert_ns("scheduled:fixture", correction, callback=wake)

    event_tick = strategy.orchestration._event_tick
    def process_wake():
        event_tick()
        TargetQuantityStrategy.update_target_quantities(
            strategy, {iid: 100}, day, reason="fixture_intraday_replan",
        )

    def observe(tick):
        observed.append((str(tick.instrument_id), tick.ts_init))
        original_quote(tick)

    try:
        with (patch.object(strategy, "on_start", side_effect=start),
              patch.object(strategy, "_process_trading_day_once", return_value=False),
              patch.object(strategy, "on_quote_tick", side_effect=observe),
              patch.object(strategy.orchestration, "_event_tick", side_effect=process_wake)):
            run_engine(engine, config, stream=stream)
        assert (iid, correction + 2) in observed, provider.loads
        assert (iid, stamp) not in observed
        assert any(start.value == correction + 2 and "000002.SZ" in symbols
                   for start, _, symbols in provider.loads)
    finally:
        engine.dispose()


def test_market_callback_can_arm_a_planning_wake_between_polls():
    stamp = timestamp("2026-07-08 14:30:00")
    market = stamp + 250_000_000
    source, new_target = "000001.SZ", "000002.SZ"
    ticks = [
        HistoricalTick(source, "quote", stamp, stamp, 10, 10.01, 10000, 10000, 10, 10),
        HistoricalTick(source, "quote", market, market, 10, 10.01, 10000, 10000, 10, 10),
        HistoricalTick(new_target, "quote", market + 2, market + 2, 20, 20.01, 10000, 10000, 20, 20),
    ]
    engine, strategy, _, _ = replay_fixture(auction_enabled=False)
    config = replay_config("2026-07-08 14:30:00", "2026-07-08 14:30:01", "14:30-14:31")
    day = date(2026, 7, 8)
    stream, provider = install_stream(engine, strategy, ticks, config, [day])
    observed = []
    original = strategy.on_start
    wake = strategy.orchestration._event_tick
    armed = False

    def start():
        original()
        strategy._quote_tick_window_probe_ids.add(f"{source}.QMT")

    def observe(tick):
        nonlocal armed
        observed.append((str(tick.instrument_id), tick.ts_init))
        if tick.ts_init == market:
            armed = True
            strategy.orchestration.wake_event()

    def process_wake():
        wake()
        if armed:
            TargetQuantityStrategy.update_target_quantities(
                strategy, {f"{new_target}.QMT": 100}, day, reason="fixture_market_replan",
            )

    try:
        with (patch.object(strategy, "on_start", side_effect=start),
              patch.object(strategy, "_process_trading_day_once", return_value=False),
              patch.object(strategy, "on_quote_tick", side_effect=observe),
              patch.object(strategy.orchestration, "_event_tick", side_effect=process_wake)):
            run_engine(engine, config, stream=stream)
        assert (f"{new_target}.QMT", market + 2) in observed, provider.loads
    finally:
        engine.dispose()


def test_auction_uses_received_depth_even_without_updates_after_planning():
    ticks = []
    received = timestamp("2026-07-08 09:24:00")
    late = timestamp("2026-07-08 09:24:51")

    def sparse_auction(rows):
        for row in rows:
            if row.kind == "auction" or row.ts_init == received:
                ticks.append(row)
            elif row.ts_init == timestamp("2026-07-08 09:24:10"):
                ticks.append(replace(row, ts_init=late, bid_price=row.bid_price * 1.02,
                                     ask_price=row.ask_price * 1.02))
        return ticks

    engine, strategy, _, _ = replay_fixture(
        transform_rows=sparse_auction,
        transform_config=lambda config: replace_config(config, auction_participation_bps=(1000,) * 4),
    )
    config = replay_config("2026-07-08 09:22:58", "2026-07-08 09:25:01", "09:22:58-09:25:01")
    stream, _ = install_stream(engine, strategy, ticks, config, [date(2026, 7, 8)])
    try:
        run_engine(engine, config, stream=stream)
        reference = strategy.auction_reference("000001.SZ.QMT")
        assert reference.ts_event == reference.ts_init == received
        assert reference.price == 10
        fills = engine.trader.generate_fills_report()
        assert not fills.empty
        assert fills.ts_event.min().value >= timestamp("2026-07-08 09:25:00")
    finally:
        engine.dispose()


def test_warm_target_keeps_separate_quote_depth_and_mark_times():
    day = date(2026, 7, 8)
    now = timestamp('2026-07-08 14:30:45')
    second = 1_000_000_000
    code = '000002.SZ'
    iid = f'{code}.QMT'
    quote = HistoricalTick(code, 'quote', now - 3 * second, now - 3 * second,
                           20, 20.01, 1000, 1000, 20, 20, 20.01)
    single = replace(quote, ts_event=now - 2 * second, ts_init=now - 2 * second,
                     bid_price=0, bid_size=0, last_price=19.99)
    mark = replace(single, ts_event=now - second, ts_init=now, ask_price=0, ask_size=0, last_price=19.98)
    future = replace(quote, ts_event=now, ts_init=now + 1)
    engine, strategy, _, _ = replay_fixture(auction_enabled=False)
    config = replay_config('2026-07-08 14:30:00', '2026-07-08 14:31:00', None)
    stream, _ = install_stream(engine, strategy, [quote, single, mark, future], config, [day])
    try:
        strategy.clock.set_time(now)
        stream.warm_targets({iid: 100})
        assert strategy._last_quote_tick_ts_event == quote.ts_event
        assert strategy._last_market_data_ts_event == single.ts_event
        book = strategy._depth_books[iid]
        assert not book.bids and book.asks and book.indicative_price_without_volume is None
        assert strategy.tick_snapshot_for(iid).ts_event == mark.ts_event
        exposure = ExposureSnapshotProvider(strategy, SimpleNamespace(quote_max_age_secs=15, tolerance=Decimal('.02')))
        assert exposure._price(iid, now, {}) == Decimal('19.98')
        assert exposure._price(iid, now + 15 * second, {}) == 0
        strategy.clock.set_time(now + 1)
        stream.warm_targets({iid: 100})
        assert strategy._depth_books[iid].bids and strategy._depth_books[iid].asks
    finally:
        stream.close()
        engine.dispose()


def test_intraday_cold_candidates_use_latest_received_not_future_ticks():
    day = date(2026, 7, 8)
    now = timestamp("2026-07-08 14:30:45")
    second = 1_000_000_000
    code = "000002.SZ"
    before = HistoricalTick(code, "quote", now - 32 * second, now - 31 * second,
                            20, 20.01, 10000, 10000, 20, 20)
    after = replace(before, ts_event=now - 31 * second, ts_init=now - 29 * second,
                    bid_price=20.99, ask_price=21.01, last_price=21)
    engine, strategy, _, _ = replay_fixture(auction_enabled=False)
    config = replay_config("2026-07-08 14:30:00", "2026-07-08 14:31:00", "14:30-14:31")
    future = replace(after, ts_event=now - 1, ts_init=now + 1, bid_price=22)
    stream, provider = install_stream(engine, strategy, [before, after, future], config, [day])
    try:
        strategy.clock.set_time(now)
        strategy._target_date = day
        strategy._target_version = "committed"
        context = strategy.planning_context_builder.build(day)
        candidate = context.instruments[f"{code}.QMT"]
        assert candidate.price == 21
        assert candidate.price_ts_event == after.ts_event
        assert candidate.price_source == "full_tick_last"
        assert provider.loads == []
    finally:
        stream.close()
        engine.dispose()


def test_auction_snapshot_uses_the_actual_request_time():
    day = date(2026, 7, 8)
    engine, strategy, _, _ = replay_fixture()
    scheduled = timestamp(f"{day} {strategy.config.auction_start_time}")
    received = scheduled + 100_000_000
    request = scheduled + 500_000_000
    code = "000001.SZ"
    quote = HistoricalTick(code, "indicative", received, received, 10, 10, 1000, 1000, 10, 0)
    future = replace(quote, ts_event=request + 1, ts_init=request + 1, bid_price=11, ask_price=11)
    config = replay_config("2026-07-08 09:15:00", "2026-07-08 09:25:01", "09:15-09:25:01")
    stream, _ = install_stream(engine, strategy, [quote, future], config, [day])
    try:
        strategy.clock.set_time(request)
        fields = stream.auction_snapshot()[f"{code}.QMT"]
        assert fields["ts_event"] == received
        assert fields["last_price"] == 10
    finally:
        stream.close()
        engine.dispose()


@pytest.mark.parametrize('case', ['cold', 'indicative', 'date', 'overnight'])
def test_tick_clock_and_order_lifecycle_parity(case):
    day = date(2026, 7, 8)
    config = {
        'cold': replay_config('2026-07-08 14:30:00', '2026-07-08 14:30:05', None),
        'indicative': replay_config('2026-07-08 09:22:58', '2026-07-08 09:23:25', None),
        'date': replay_config('2026-07-08', '2026-07-08', None),
        'overnight': replay_config('2026-07-08 09:22:58', '2026-07-09 09:25:01', '09:22:58-09:25:01'),
    }[case]
    window = BacktestTimeRange.parse(config.start, config.end, daily_window=config.daily_window)

    def run(mode):
        ticks = []

        def select(rows):
            ticks.extend(row for row in rows if window.contains(row.ts_init))
            return ticks

        engine, strategy, _, _ = replay_fixture(
            continuous=case == 'cold', auction_enabled=case != 'cold', final_results=case != 'overnight',
            second_day_exit=case == 'overnight', transform_rows=select,
        )
        try:
            strategy.configure_replay_time_range(window)
            stream = None
            if mode != 'full':
                stream, _ = install_stream(engine, strategy, ticks, config, sorted({day, window.end_date}),
                                           minutes=15, universe=mode)
            run_engine(engine, config, stream=stream)
            orders = engine.cache.orders()
            if case == 'cold':
                assert min(order.ts_init for order in orders) == timestamp('2026-07-08 14:30:01.500')
            elif case == 'indicative':
                assert len(ticks) == 54 and not orders
            else:
                assert len(orders) == 2 and all(order.status == OrderStatus.EXPIRED for order in orders)
                assert {row['time_ns'] for row in strategy._auction_replay_module.expiration_events} == {
                    timestamp('2026-07-08 15:00:00') + 1}
            return (sorted((str(order.instrument_id), order.ts_init, order.status,
                            [(type(event).__name__, event.ts_event) for event in order.events]) for order in orders),
                    [(row.now_ns, row.action, row.reason) for row in strategy.orchestration.engine.records])
        finally:
            engine.dispose()

    baseline = run('full')
    assert run('all') == baseline
    assert run('active') == baseline


def test_day_orders_expire_at_close_across_short_replay_windows():
    ticks = []

    def capture(rows):
        ticks.extend(rows)
        return rows

    first, second = date(2026, 7, 8), date(2026, 7, 9)
    engine, strategy, _, _ = replay_fixture(
        final_results=False, second_day_exit=True, transform_rows=capture,
    )
    config = replay_config("2026-07-08 09:22:58", "2026-07-09 09:25:01", "09:22:58-09:25:01")
    stream, _ = install_stream(engine, strategy, ticks, config, [first, second])
    try:
        run_engine(engine, config, stream=stream)
        expirations = strategy._auction_replay_module.expiration_events
        assert expirations
        close = timestamp("2026-07-08 15:00:00") + 1
        assert {row["time_ns"] for row in expirations} == {close}
        expired = {row["order_id"] for row in expirations}
        assert {str(order.client_order_id) for order in engine.cache.orders()
                if order.status == OrderStatus.EXPIRED} == expired
        fills = engine.trader.generate_fills_report()
        assert expired.isdisjoint(fills.index)
    finally:
        engine.dispose()
