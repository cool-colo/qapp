# Live Trading Dashboard (`web/`)

A local, read-only dashboard for the live trading data this repo persists:

- **实时信息** — the live node's 持仓 table plus a 资产 sub-page: the broker 资金
  key/value card next to a **资产构成** pie of 持仓市值 / 可用资金 / 冻结资金. The
  交易 sub-page reads today's `live_trade_realtime` fills from MySQL and shows buy,
  sell, and total turnover amounts and their rates against today's
  `before_trading` `live_asset_snapshot.total_asset`. Its per-stock fill table keeps
  opening-auction fills even when the matching order has no opening price. Actual
  opening-auction prices, identified by broker trade times from 09:25 up to 09:30,
  establish the day's open for that stock: auction slippage is zero, and later fills
  use that same opening price. Conflicting auction prices leave the affected open price and slippage unavailable
  with an explicit warning; turnover and orders remain visible. **包含集合竞价成交** is checked by default. Unchecking
  it removes auction fills from the slippage rows and their amount-weighted bp
  denominator while retaining their opening prices for later fills. Turnover cards
  always cover the whole day. Missing opening prices for continuous fills still make
  the affected slippage unavailable. A separate same-day order table
  shows local order statuses, including filled, canceled, and partially filled then
  canceled (部撤), with submitted, filled, and unfilled quantities. Both tables show
  security codes and names, with names resolved from ClickHouse. They exclude
  records having only reconciliation events, so synthetic position adjustments do
  not appear as today's trading. The order-execution view applies the same filter
  to its local fill table and chart markers, including old summary rows. Actual
  trades remain included when their IDs also have reconciliation replay events.
  For a partially sold carried position, 当日盈亏
  is `(last price - previous close) × remaining shares + actual sell proceeds -
  previous close × sold shares`, before fees. Synthetic reconciliation fills are
  excluded from the sold leg. 持仓盈亏 instead compares the remaining shares with
  their cost price. The **交易估算** sub-page summarizes
  only unfinished target quantities and compares executing them at the latest price
  versus today's open, including side-aware loss amount and open/current-notional
  loss rates. It requests only those stock codes from the node's generic
  `/realtime/ticks?stock_codes=...` API, backed by the per-second strategy market
  snapshot; it does not download the whole-market snapshot. Below it, a minute-level
  **计划交易损失（bp）** curve uses the selected committed planning archive from
  `live_target_plan` (latest by default, with its planning persistence time displayed).
  Trade quantities equal the selected targets minus the holding baseline. Opening
  auction plans use `before_auction` `live_position_snapshot.volume`. Other plans
  use `inputs.actual_holdings` captured when the plan was made. Holdings absent
  from the selected targets are full sells, including stop-loss exits. The trade
  quantities stay fixed for each planning request even after fills. Each minute's
  `close` from `ricequant_stock_minute_realtime`
  is compared with the opening bar's `open`. Planned loss bp divides by the fixed
  half the gross opening buy-plus-sell notional and multiplies by 10,000. The latest whole observation is selected per minute; missing
  prices leave gaps rather than changing the book or denominator. Missing holding
  baselines are shown explicitly. An empty auction position snapshot requires a
  zero-market-value preopen asset snapshot. The curve loads independently of the
  live-node view, and the historical snapshot view uses the same holding baselines.
  Two checkboxes overlay each stock's price change bp (right axis) and its weighted,
  side-aware contribution to total loss bp (left axis). The stock picker changes
  visibility only: weights always use all planned buy and sell opening notionals.
  Weighted contributions sum to the total curve, including stop-loss exits.
  The realtime and daily snapshot charts also show **已成交延后损失** (reprice the quantity filled
  through each minute at that minute's close) and **待交易损失** (price the
  quantity still needed to reach the target at that minute's close). Both compare
  against the day's open using half of their respective gross opening notionals. Opening-auction
  plans also show four fixed-quantity curves for submitted, not submitted, filled,
  and remaining quantities. The tooltip shows the hovered series, its loss and
  denominator. Only minutes from the selected plan's commit until the next
  commit contribute to the execution curves. Actual trades for the plan's stocks are
  merged from realtime and broker records by trade ID, excluding reconciliation
  events. The daily snapshot uses historical minute bars for the selected date.
  Its planned loss curve adds the next trading session's open using the same
  planned quantities and opening denominator. It shows the change from the
  selected day's 15:00 loss when both points have complete prices. Execution
  curves use fills through the selected day's close, limited to the selected
  plan's active window. Auction curves retain their fixed quantities. Each
  opening point requires prices for the stocks in that curve.
  Both charts display amounts rounded to yuan and losses rounded to whole bp.
  In **交易估算**, clicking a curve jumps to its stock table. Tables show the
  latest minute for the selected plan's corresponding curve, with totals for
  opening execution, execution at the minute close, loss amount, and loss bp.
  The top summary uses live ticks and half of the respective gross opening or
  current notional for its two loss bp values.
- **按日快照** — asset / positions / target portfolio / orders / trades for a chosen
  date + phase. Hovering or clicking a stock code opens a menu for **个股 K 线**,
  **实时分钟 K 线**, and **信号 R 线**. The same menu supports keyboard access.
  Click the stock name to open all three charts on one page. The charts use the
  row's trading date when available and Shanghai's current date otherwise.
- **收益报表** — strategy returns and excess returns against CSI 2000
  (`932000.INDX`). Benchmark history comes from ClickHouse `ricequant_index_daily`
  using `close / prev_close - 1`. If today's daily row is not loaded, the latest
  `ricequant_index_minute_realtime.close` is compared with the previous trading
  day's daily close. Daily, weekly, period totals and return charts share this
  benchmark; unavailable prices leave benchmark/excess values blank.
- **离线报表 → 集合竞价** — opening-auction orders by account and date, with
  decision timing, the archived subscription book, open price and volume, and
  the last RiceQuant tick before the decision. All fields are visible and
  independently sortable and filterable. Fill quantities, completion, and
  statuses 全成 / 部成 / 未成 use actual trades from 09:25 up to 09:30,
  excluding 09:30 itself.
  If the current date lacks a RiceQuant opening result, the report uses the
  ODS snapshot's opening price and share volume from the 09:25 exchange tick.
  The buy and sell scatter plots follow the table filters. Switch the horizontal
  axis between opening and indicative volume, hover to inspect the inputs,
  and click a point to focus its order. A visible report that includes today
  refreshes every 30 seconds while auto-refresh is enabled.
- **离线报表 → 集合竞价计划交易损失** — select an account and inclusive date
  range to compare historical planned execution loss by Shanghai session minute.
  Each day uses its latest committed plan with planning context `opening_auction`
  and the `before_auction` position snapshot. The seven loss curves match the
  daily snapshot and include a pooled next-trading-session open. Each curve
  divides pooled loss by half its own pooled gross opening notional, using the
  valid days for that curve and time. Hover to see each curve's sample count
  and denominator, or expand the daily coverage table for planned-trade coverage.
- **随时间** — time series: pick one or more metrics from a checkbox list (asset
  columns or return-report columns) and a date range; x = date, one line per selected
  column. Rate columns move to a right-hand % axis when mixed with magnitude columns,
  so both stay readable. Default range = one month ago → today. Checking/unchecking a
  metric, switching 数据类型, or changing either date redraws immediately; **绘制** stays
  as an explicit re-fetch of the same parameters.
- **对比** — overlay multiple series on one chart, each = (source, account, metric).
  A preset plots 策略周累计收益率 vs 中证2000周累计收益率 for the current account.
- **个股 K 线** — daily candlestick from ClickHouse `dws_stock_factor_wide`, with this
  account's **buy (red ↑) / sell (green ↓)** fills overlaid as markers. Changing a date
  or the 显示买卖点 option redraws right away (as it does in **对比**, where a date change
  re-plots whenever at least one series is added).
- **实时分钟 K 线** — one-minute OHLC candles from
  `ricequant_stock_minute_realtime`, with market volume below and opening-price bp
  in the tooltip. The page defaults to today in Asia/Shanghai, supports a date
  selector and optional 15-second refresh, and is available without a live-node API.
- **委托执行** — broker-authoritative `live_order`/`live_trade` records overlaid with
  local Nautilus lifecycle events and RiceQuant minute/tick prices. A checkbox
  multi-select controls minute candles, tick/BBO, broker orders/trades, and local
  states/events independently; diagnostics flag price marketability and broker/local
  discrepancies without treating a crossed tick as proof of fill eligibility.
- **交易管理 → 任务调度** — current task and execution progress, queued candidates,
  definitions waiting for a trigger, effective configuration, execution history and
  scheduling actions with expandable reasons/evidence. Business results and order
  cleanup are displayed separately: a successful task may still own execution while
  cancellation or reconciliation is pending. Queued tasks are ordered by priority
  and enqueue order; conditional tasks are not promised future executions. This page
  sends only GET requests and refreshes every 10 seconds while visible (optional).

Every table goes through one shared renderer, which prefixes a leading **序号**
row-number column: it numbers the *visible* rows, so it follows the current sort/filter
and stays pinned to the left edge while a wide table scrolls sideways.

Hover over a **stock name for 300 ms** to open its information panel: 总市值、
流通市值、换手率、自由流通换手率、市盈率 TTM、市净率、量比、成交额、成交量、
OHLC prices, SW level 1/2/3 industries, RiceQuant concepts, non-SW industry
classifications and sectors, Eastmoney concepts and board memberships, market and
listing date. It reads daily metrics from ClickHouse
`dws_stock_factor_wide`, basic details from `stock_basic`, and classifications from
the corresponding curated `dwd_*` tables. Historical rows only use daily and
classification records available by the row/snapshot date; live tables use the
latest records available. Moving away before 300 ms cancels the panel and the query.
Moving into an open panel keeps it visible; leaving it or pressing Escape closes it.

The **变更记录** sidebar page stores manually entered operational changes in
`web/change_records.json` (next to `compare_presets.json`). Records are newest first;
they can be added and edited in place, while deletion requires the configured
`control_pin`.

Stock-name clicks still open 信号 R 线.

Both **实时信息 → 持仓** and **按日快照 → 持仓** include market-value
classification charts below the holdings table: one pie for each SW industry level;
RiceQuant non-SW industry and sector pies plus a concept histogram; and full-width
descending histograms for Eastmoney concepts and the concept, industry, and region
board memberships sourced from `dwd_dc_index`/`dwd_dc_member`.
Pie charts show every category above 3% of total held market value and roll the rest
into “其他”. Histograms show every exposure above 5% and omit the remainder without
an “其他” bar. Every bar shows its percentage of total held market value, and the
concept-board chart excludes 融资融券. Clicking any visible slice or bar focuses the
holdings table and highlights every matching stock. When more than thirty bars pass
the threshold in any histogram, the chart shows thirty at a time with a horizontal
slider; on a Mac trackpad, a two-finger horizontal gesture over the chart pans the
same window without clicking the slider. Trackpad deltas update the same continuous
percentage range as the slider and are coalesced once per animation frame for smooth
inertial movement. Histogram y-axis bounds use the complete series, so bar heights do not
rescale as high-value bars move in or out of the visible window. Bars newly entering
the window briefly highlight for 450 ms; this runs only when the visible category
range changes, for both slider and trackpad movement. A clicked slice or bar remains
selected until it is clicked again or another chart item is selected, mirroring the
persistent row highlight in the holdings table.

It is a self-contained consumer — nothing here is imported by the strategy / backtest
/ live trading code.

## Data sources

- **MySQL** `live_*` tables — asset/position/target/order/trade snapshots, plus
  `live_daily_stock_return` and `index_eod_price` used by the return report.
- **ClickHouse** (HTTP) — daily OHLCV plus RiceQuant minute/tick market context.

实盘 (real) and 模拟盘 (simulation) live in **separate MySQL databases**; each is a
named entry under `sources` in the config. Multiple accounts within one database are
distinguished by the `(account_id, trader_id)` columns and auto-discovered — you do
not list accounts in the config.

## Return / slippage report

`web/returns_report.py` is a parameterized, numeric-output port of
`scripts/weekly_slippage_return_report.sql`. The CTE logic is kept identical; only the
`SET @var` lines (now query params) and the final presentation SELECT (now raw numeric
columns) differ. **If you change the report logic, update both files in lockstep.**

Strategy daily return is `return_amount / previous after-trading net value`, where
net value is `market_value + cash + frozen_cash`, less recorded cash deposits effective
on or before each snapshot date. Account `8886569186` has cumulative deductions of
CNY 150,000 from 2026-11-19 and CNY 250,000 from 2026-12-18. These deductions apply to
the report's after-trading total asset and return-rate base. Weekly cumulative
P&L/return and the report footer also use the adjusted net-value endpoints.
`/api/returns` returns the footer as `summary`; the frontend renders it without
recomputing totals.

## Setup

```bash
# 1. install the web extra (adds fastapi, uvicorn, pymysql, pyyaml)
pip install -e '.[web]'

# 2. create the config from the template and edit it (or set the env vars it references)
cp web/config.example.yaml web/config.yaml
$EDITOR web/config.yaml     # web/config.yaml is gitignored

# 3. run (binds 127.0.0.1:8080)
bash web/run.sh
# then open http://127.0.0.1:8080
```

Config values may be literals or `${ENV}` / `${ENV:-default}` placeholders. A `.env`
file at the repo root is loaded automatically. Override the bind with
`DASHBOARD_HOST` / `DASHBOARD_PORT`.

## API

All endpoints return JSON (Decimals as floats). Interactive docs at `/api/docs`.

| Endpoint | Params |
|---|---|
| `GET /api/sources` | — |
| `GET /api/config` | — |
| `GET /api/accounts` | `source` |
| `GET /api/dates` | `source, account, trader, table` |
| `GET /api/asset` | `source, account, trader, start, end, snapshot_type` |
| `GET /api/positions` | `source, account, trader, date, snapshot_type` |
| `GET /api/target` | `source, account, trader, date, snapshot_type` |
| `GET /api/orders` | `source, account, trader, date?, stock_code?` |
| `GET /api/trades` | `source, account, trader, date?, stock_code?` |
| `GET /api/returns` | `source, account, trader, start, end, instrument_suffix?` |
| `GET /api/signal_quality` | `account, trader, start, end, holding_days=3, predictions_database?, predictions_table?` |
| `GET /api/kline` | `stock_code, start, end` |
| `GET /api/stock_info` | `stock_code, date?` (latest daily metrics on/before date; default today) |
| `GET /api/kline_with_trades` | `source, account, trader, stock_code, start, end` |
| `GET /api/order-execution` | `source, account, trader, stock_code, trade_date, start?, end?, tick_limit?` |
| `GET /api/change_records` | — |
| `POST /api/change_records` | body: `{title, details}` |
| `PUT /api/change_records/{id}` | body: `{title, details}` |
| `DELETE /api/change_records/{id}` | body: `{pin}` (required) |
| `GET /api/realtime/trade-summary` | `source, account, trader, include_auction?` (default true) |
| `GET /api/realtime/positions` | `account, trader` |
| `GET /api/realtime/pending-trades` | `account, trader` |
| `GET /api/realtime/trade-loss` | `source, account, trader` (today in Asia/Shanghai; aggregate and per-stock bp/weights) |
| `GET /api/realtime/minutes` | `stock_code, trade_date?` (default today in Asia/Shanghai) |
| `GET /api/strategy/targets` | `account, trader` |
| `GET /api/control/state` | `account, trader` |
| `GET /api/scheduler` | `account, trader, history_limit=100` (1–500) |
| `POST /api/control/suspend` | `account, trader` |
| `POST /api/control/resume` | `account, trader` |
| `POST /api/control/pause_target_updates` | `account, trader` |
| `POST /api/control/resume_target_updates` | `account, trader` |
| `POST /api/control/replan` | `account, trader` |
| `POST /api/control/auto_replan` | `account, trader, enabled` |
| `POST /api/control/sell_all` | `account, trader` |
| `POST /api/control/sell` | body: `{account, trader, stock_code}` |

`GET /api/realtime/positions` and the `control/*` endpoints proxy to the
**per-account** live-node control API. The trade-summary endpoint reads MySQL directly.
Each account (`account_id/trader_id`) runs its own live node (qapp) with
its own `--control-port`, so the node URL is configured under the top-level `node_api:`
map keyed by `"account_id/trader_id"` (**not** per source) — see `config.example.yaml`.
The node's `X-Control-Token` stays server-side. `GET /api/accounts` returns a
`has_node_api` flag per account so the UI enables the 实时信息 / 交易管理 tabs only for
accounts that have a node configured.

Realtime positions can include ranks within the active signal day's prediction
universe. On the positions tab, ClickHouse ranks model scores and percentage
returns from the session's opening price to the latest RiceQuant minute price.
Equal returns share a rank. Only the requested positions' ranks are returned. Stocks without
a valid opening and latest price for the current session have no return rank.

The scheduler page reads `/scheduler/state` and a bounded `/scheduler/actions`
journal from that node. Both read an already-published revision without acquiring
trading, scheduler, or command locks. Readers never invoke trigger evaluation,
planning, reconciliation, or execution/cache queries. Configuration is described
once when the bridge is constructed; projection and time formatting run in the web
process. Actions newer than the captured state revision are excluded. A snapshot
can lag the owner's current scheduling turn; its logical timestamp is shown.

History covers the current node process and resets on restart. Execution counts
exclude tasks that never obtained execution ownership. The page shows the latest
100 execution instances by default and 100 actions; the web projection obtains at
most 1,000 actions to derive timestamps. Older start/end timestamps outside that
window are shown as `—`, rather than inferred. Disabled orchestration, missing node
configuration and failed connections have separate empty/error states.

`GET /api/signal_quality` also reads the node's read-only `GET
/realtime/whole_market_ticks` (whole 京沪深A full-tick snapshot: `stock_code, open,
last_price, last_close`) best-effort, to approximate the label for the newest signal
date that has no offline forward window yet (`label_source = realtime_intraday`); a node
error just drops those live rows. Skipped when `predictions_table` is overridden.
The two Top50 average rank columns follow the selected prediction window (1, 3 or
5 trading sessions). Model rank uses scores on T+N. Actual return rank sorts the
signal date's prediction universe by adjusted open-to-open return from T+1 to
T+(N+1), using the live last price while waiting for the exit open. Both columns
display the average of the available ranks of the original Top50 as an integer.
Prediction-table endpoints resolve `predictions_database` and `predictions_table` from
the live node's `/strategy/info`; an explicit table override must also provide its
database.

BigQMT loads predictions at startup, at 07:00, at the configured refresh time
(default 09:15), and at 09:22 Shanghai time. Set `MODEL_BACKUP_PREDICTIONS_TABLE`
(`--backup-predictions-table`) to enable a second table on the same ClickHouse
server. `MODEL_BACKUP_PREDICTIONS_DATABASE` (`--backup-predictions-database`)
defaults to the primary prediction database. Each load tries the primary first,
then the backup if the primary fails or lacks selected signals for the previous
trading day. A failed refresh keeps the last successful selection.

For BigQMT, `/api/strategy/info` and `/api/strategy/signals` expose the selected
database and table, `signal_source` (`primary`, `backup`, or `none`), `signal_date`,
and `signal_loaded_at`. If startup has only historical data, the signal list is
empty and the configured primary table remains the default for historical reports.

In **交易管理**, **暂停今日交易** pauses automatic trading through the current
exchange-local date, including across a same-day node restart. **持续暂停交易**
stays active until **恢复交易** is pressed. Both use the existing order handling
for a trading pause. Target updates have their own controls. The live node adds
the nullable `live_control_state.trading_pause_date` column through its startup
schema initialization, so its MySQL user needs `ALTER` on existing installations.

**交易管理 → 控制 → 开启主动执行** enables the selected account's normal trading task
outside scheduled hours, using today's accepted model target. This can submit both buys
and sells. Authorization survives lunch and replanning, not a trading pause, market close
or node restart. **结束主动执行并撤单** revokes it and drains the normal task's orders.
Wait for the cleanup status, not just the HTTP acknowledgement. Reconciliation follows
the existing task-transition switches. Scheduled execution and exposure correction may
resume after cleanup; use a trading pause to stop automatic trading.

**Manual selling is opt-in.** `sell_enabled` in the config (**default false**, also settable as
`WEB_SELL_ENABLED=true`) gates every sell action: `GET /api/config` exposes the flag so
the UI renders the per-row **卖出** and 交易管理's **全部卖出** buttons grayed-out, and
`POST /api/control/sell` / `POST /api/control/sell_all` answer **403** while it is off —
the grayed buttons are courtesy, the 403 is the gate. Suspend / resume are unaffected.

## Security note

This tool has **no authentication**. Keep it on `127.0.0.1`. Database credentials must
come from `web/config.yaml` / env / `.env` — do not hardcode them. Note the repo
currently contains committed credentials in `.envs/` and `start_*.sh`; treat those as
compromised and rotate them.

Scheduler cleanup is framework-owned. `preparing` reserves a scope while validating
its state, before business execution begins; it is not counted as an executed task.
`phase` and `cleanup_kind` distinguish entry, exit, and a task's request to resume
from a clean state. Order acknowledgements continue during cleanup, but new orders
are forbidden. The dashboard reads completed-cycle snapshots and never triggers
checks inside an executor's order loop. Orchestration configuration uses schema 2,
with the shared `cleanup_component` at the top level.

Task definitions expose `skip_entry_cleanup` and `skip_exit_cleanup`, strict
booleans defaulting to false. The shipped auction execution task skips entry
cleanup; normal successful exit remains configured to clean. Skipping entry never
bypasses an earlier owner's exit cleanup. Bootstrap, preemption, pause, shutdown,
cancellation, failure, unachievable outcomes, expiry and requests for a stable state
always clean. The configuration panel displays both policies and their forced
cleanup exceptions. `CLEANUP_SKIPPED` and `cleanup_result.evidence.cleanup_skipped`
display as “清理已跳过”, without claiming the scope is stable or cleanup completed.
