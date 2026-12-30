# Target replanning

## Accepted behavior

- A strategy with an accepted target replans when an outstanding buy or sell touches
  either daily price limit. Use the latest full-tick last price; do not wait for an
  order rejection. There is no attempt cap. A continuous identical condition is
  latched; a known opening rearms it. A newly blocked instrument can trigger another
  attempt after the current attempt finishes.
- Triggers received before snapshot capture can join that attempt. Triggers received
  once capture starts are kept separately and rearmed after completion; the next
  check uses the latest targets and prices, so a stock that has opened again does
  not force another attempt.
- Automatic replanning respects trading/target-update pauses and
  `auto_replan_enabled`. Manual replanning ignores the automatic switch and may run
  while the user has paused trading or target updates. Manual requests use the
  cancellation windows for admission and result acceptance. Price-limit requests
  require the cancellation windows at admission and use their configured planning
  windows, defaulting to the execution windows. Scheduled requests use the
  continuous-session validity described below. All preserve independent pause settings.
- Manual sell/sell-all target versions suppress automatic replanning until the next
  ordinary model target refresh replaces them. An explicit manual replan may still
  replace those targets; no additional pause or resume control is required.
- `ReplanningCoordinator` reserves a temporary trading gate before scheduling work.
  The gate blocks target updates, submissions, modifications, normal cancellations
  and manual sells. Only the coordinator's cancellations and target acceptance bypass
  it. Initial planning and replanning cannot overlap.
- Cancel strategy-owned active and inflight orders, wait for terminal status, await
  fresh Nautilus execution reconciliation and a quiet callback interval, then capture
  the planning snapshot. A cancellation/reconciliation failure aborts planning.
  Reject a result if execution activity changed during optimization or the request's
  validity window/date has ended. Restore ordinary execution after completion or failure.
- Cancellation completion also finalizes requests canceled before coroutine entry.
  Cleanup is idempotent and scoped to the request, so a delayed completion cannot
  release another request's gate. For an entered coroutine, cancellation of the
  cross-thread future retains the gate until the coroutine exits. Stopping does not
  schedule trading resumption.
- Infeasible/error/missing-signal outcomes retain an accepted target, including an
  empty target. Do not generate another target or reset its execution state. Only
  when no target has been accepted use the existing `_local_safety_plan`. Disabling
  replanning retains the existing execution/freeze behavior.

## Shared business rules

Initial, automatic, scheduled and manual planning use the same request construction, candidate
and holding filters, result annotation and local-exit override code. The external
risk-manager service is unchanged; its existing `can_buy`/`can_sell` fields carry
direction restrictions.

- For `topn_openauction_qtylimits_client_g`, freeze the first nonempty opening
  optimizer request's virtual matched shares before dispatch, even if the solve
  fails. Later requests that day use current prices and the current candidate/holding
  union, without subtracting fills. Use the submitted values first, then the same
  opening batch for additional names, or zero when unavailable.
- Bootstrap restores the earliest marked `live_target_plan` input for that account,
  trader, trading day and model, independently of the latest committed target.
  Read or decoding failures block bootstrap. Without a snapshot, non-auction
  planning warns and omits both client fields so the service applies its profile.
- Actual same-day buys prohibit ordinary sells; actual same-day sells prohibit buys,
  including signal stocks that have been fully sold. Scope fills to the strategy.
  Exclude Nautilus reconciliation fills and orders tagged `RECONCILIATION` from
  callback/cache trade history. Claimed position-alignment orders can have no tag,
  so check the fill's reconciliation flag as well. Historical real trades come from
  MySQL; a real new fill on a restored venue order still counts.
- Stops compare the latest planning price, and are merged into final target quantities.
  When a stop requires an exit, calculate the residual as current quantity minus the
  existing sellable quantity. Send a positive residual to the planner locked in both
  directions, exclude that name from candidates and override its final target with
  the residual under `local_exit_authoritative`. Nothing sells before planning.
- Profit above `trailing_take_profit_start`, using the existing `entry_price` cost
  basis, prohibits adding to a holding in every planning path.
- Trailing highs retain the existing historical-close basis and span; intraday prices
  only change the stop comparison. Live intraday adjustment uses the existing
  corporate-action data and previous-session adjustment factor.
- Consecutive-limit filtering still excludes today. Keep `max_open_gap_up`, including
  its existing configuration, validation, open-price comparison and report parameter.
- Limits are evaluated at snapshot capture. An opened stock is no longer restricted
  by its earlier limit state.
  Shared limit detection allows an absolute CNY tolerance of `1e-6`, matching the
  existing entry-filter tolerance, so floating-point representations of the same
  quoted price do not bypass permissions or triggers. Ordinary execution uses that
  same detector while retaining its existing buy-up-limit/sell-down-limit rules.

## State and persistence

Accepted new versions reset the existing frozen-symbol, deferred-buy and
insufficient-funds state, and discard pending replacements from the canceled version.
An unsuccessful attempt does not call target acceptance and performs none of these
resets. Preserve actual fill history, sellable exhaustion, historical trailing state,
auction state, order audit/lineage and user pause settings.

Live infrastructure archives attempts in `live_target_plan`, including inputs,
triggers, source, parent version, status and output. A committed archive and the
replacement `live_target_portfolio` projection share one transaction. Empty targets
are complete committed records. Persist before acceptance; an initial result whose
parent target was superseded cannot replace a newer target.

Restart loads the latest committed version, including empty quantities and auction
metadata. Pending attempts become interrupted; attempt counts and latest attempt
state reload. Strategy-attributed same-day fills reload at startup and before every
planning request from the snapshot/realtime trade tables. Merge individual trade IDs
with callback and cache history, counting each once even after a live fill is saved.
Reconciliation remains in the event audit, but does not create realtime trade summaries.
When reading existing summaries, exclude IDs having only reconciliation fill events;
preserve actual broker snapshot trades and IDs having an actual fill event.
New broker-backfilled trades receive the strategy ID immediately under the current
one-strategy-per-account deployment. Existing target projections and unattributed
trades are migrated once under that deployment contract.
Transient local safety plans are archived as attempts and retain their existing
nonpersistent execution semantics.

With `--write-results`, each backtest run appends a run-specific suffix to its
planning request IDs. Reusing `BACKTEST_EXPERIMENT_ID` restores the first marked
auction snapshot without replacing its row when replay time and task IDs repeat.
All status updates for one attempt still share one ID. Use a new experiment ID
for independent inputs; live and non-persisted replay IDs remain unchanged.

Daily and opening-auction planning share the committed-target restore path. Restore
empty versions before consulting projection rows or generating targets. The auction
planning timer uses an accepted same-day target first, otherwise restores a committed
target or plans a new one from its full-tick batch, without submitting orders. A
separate execution timer prepares auction state without a whole-market request or
a batch-wide price gate. Before each physical auction order, execution compares its
cached last price with subscribed depth by each stock's exchange timestamp. A
missing reference skips only that instrument in the current convergence cycle;
other instruments continue. A later cycle may submit the skipped instrument if
its price becomes valid before the cutoff. Newer depth supplies the best-bid/best-ask midpoint (or
the only valid side); equal timestamps prefer the full-tick cache. Invalid prices or
missing/wrong-day timestamps cannot participate. Selected prices and sources are
recorded in order logs and decision context; allocation and commitments use that same
price. Planning inputs stay frozen. Target provenance and prior daily processing do not block
auction submission; existing execution gates and auction quotas still apply.
Tick replay dispatches historical depth through Nautilus subscriptions for targets
and holdings, using the same subscription refresh as live execution without its
network warm-up wait. Daily-bar replay has no depth stream and does not subscribe.
After a restart between the two alerts, execution restores the same-day committed
target before per-order price validation, including empty targets and saved
auction ranks. An accepted same-day target takes precedence. Recovery performs no
new planning and requires the normal pause, reconciliation and submission gates.

## Controls and runtime

### Per-task cleanup policy

Task definitions accept strict boolean `skip_entry_cleanup` and `skip_exit_cleanup`
in orchestration schema 2; both default to false. The shipped configuration enables
only `auction_execution.skip_entry_cleanup`. Eligible admission bypasses stabilizer
creation, cancellation, reconciliation and quiet-state waiting in the same scheduling
cycle, while the previous owner's unfinished exit cleanup still blocks admission.
Skipped cleanup does not establish a stable scope for another candidate.

Exit skipping applies only to normal `SUCCEEDED` completion. Preemption, pause,
shutdown, cancellation, failure, unachievable outcomes, expiry, bootstrap and
`Decision.requires_stable` always require actual cleanup. Even a skipped normal
exit invokes `interrupt()` and `after_cleanup_skipped()` under restricted lifecycle
capabilities. `after_stable()` is reserved for successful actual cleanup. A hook
error retains ownership and forces actual cleanup without overwriting the latched
business result. Exposure correction releases its temporary executor state through
either release hook.

Snapshots and task configuration expose both flags. Audit records use
`CLEANUP_SKIPPED` with the stage and configuration evidence, and the dashboard shows
skipping separately from completed cleanup. The shipped auction submission window
is [09:24:58, 09:25:00). Auction planning still acquires its own full-tick batch;
execution uses cached references and does not request another batch. Missing prices
skip only the affected instrument; pause/reconciliation and ownership gates still
apply to the task.

### Continuous execution windows

Normal execution uses matching local-clock and exchange-event sessions. Configure
morning and afternoon separately so a still-fresh morning quote cannot authorize
an order during lunch. The topn_003 execution windows are
`10:00-11:30,13:00-14:10`. Submission windows and their quote windows use
`[start, end)`, including exposure execution profiles, so 11:30:00 and 14:10:00
cannot start a new order. At 13:00, an afternoon market event is required. Trading
observation windows retain their existing boundary behavior; cancellation keeps
its independent exchange-session gate.

### Exposure correction

- Detection and correction estimates capture Nautilus holdings and fresh mark
  prices without computing buy/sell limit prices. Estimates ignore commissions
  and minimum fees; the removed exposure fee configuration keys now raise.
- Detection uses a separate position snapshot and values only current holdings.
  Missing prices for unheld targets cannot block exposure assessment. Planning
  starts with a new position/account snapshot, reassesses the direction, and reads
  permissions, lot rules and sellability only for candidates on that side.
  Candidate input errors are local exclusions; wait for missing inputs only when
  the fresh usable candidates cannot reach the tolerance band. Missing prices for
  actual holdings still block assessment. Mark freshness is 15 seconds in the
  shipped task configuration.
- Target validation captures a new planning snapshot. Every physical order
  captures new holdings plus the selected instrument and pending commitments,
  without depending on unrelated target stocks or reusing detection-time facts.
- A deviation outside the configured tolerance starts correction. Allocate the
  remaining formal targets toward zero deviation, choosing the nearest legal lot
  subject to cash, sellability, directional permissions, minimum buy notional and
  the opposite tolerance boundary. When the center is unreachable, reaching the
  tolerance band is acceptable; insufficient capacity to reach that band requests
  a new formal plan.
- Physical admission uses the selected order's actual limit price for minimum buy
  notional. It subtracts pending commitments from the amount needed to reach the
  center. An active correction may continue after partial fills enter the band;
  normal detection does not start a new correction within tolerance.
- Correction defaults to priority 50, below normal execution's 100, and cannot
  preempt. Normal execution may preempt correction through the existing cleanup
  and reconciliation boundary. The correction window remains independent.

### Scheduled trigger policy

`scheduled_replan_times` is an optional YAML list (default `[]`), shared by live and
backtest. For example, `["10:00", "14:00:00"]` replans the accepted same-day target
at those times in the strategy timezone. Configuration normalizes, sorts and
deduplicates HH:MM/HH:MM:SS strings; times outside [09:30,11:30) or [13:00,15:00)
are rejected. Nontrading days and missing same-day targets skip the event. Empty
accepted targets are eligible. Initial planning keeps its existing entry points.

Price-limit, manual and scheduled requests submit to the same runtime. Each attempt
carries its validity policy. Manual requests expire at the end of the current
local cancellation window. Scheduled requests expire at the end of the originating
continuous session. Active/inflight orders always require a legal cancellation
window, regardless of trigger. Without active orders, scheduled planning can proceed
outside the cancellation and execution windows; it still reconciles and waits for
stable execution state. Both runtimes reject results after expiry/date change or
execution activity changes. Successful target acceptance never widens order windows.
Scheduled planning uses the existing full-tick cache and shared input construction.

Scheduled events received during planning are queued separately from price-limit
latches, even before snapshot capture. On completion, valid queued events coalesce
into one new attempt with fresh inputs and all contributing times. Pauses, the
automatic switch and manual-liquidation protection are rechecked before starting.
An initial-planning completion wakes pending events after returning to its caller;
the next attempt does not overlap initial planning. Stop clears alerts and pending
events. Restart schedules future times without backfilling missed events or restoring
the in-memory queue.

Archives retain `source="automatic"` for both automatic policies and add trigger
`kind` and request `validity` to the existing JSON payload. No table migration is
needed. Control state adds `scheduled_replan_next_times` and
`scheduled_replan_pending`. Skipped/expired events log their reason.

The dashboard's 交易管理 tab exposes manual replanning and the automatic switch using
the existing token/PIN protection:

- Node `POST /control/replan`: asynchronous acceptance with request ID; busy returns
  409, outside permitted windows returns 400.
- Node `POST /control/auto_replan`, JSON `{"enabled": false}`: persist the override
  before changing memory. An unset override uses the YAML value.
- Node `GET /control/state`: includes current/last attempt and per-day counts.
- Dashboard equivalents: `/api/control/replan` and `/api/control/auto_replan`, with
  account/trader and the existing PIN, plus `enabled` for the switch.

Live execution orchestrates on the node loop and runs only optimizer I/O in a worker
thread. A synchronous backtest advances cancellation/settlement with its TestClock
instead of blocking event delivery. Both paths reuse the same business planning code.
The daily-bar replay only observes its supplied snapshots; tick replay can exercise
intraday touches and openings.

## Verification

Per-instrument missing auction references verified on 2026-11-24: 60 targeted
tests pass. Execution preparation has no batch-wide price gate; native Nautilus
replay verifies that either ranked stock can lack a reference without delaying
the other's submission, that all-missing references create no price-wait state,
and that a skipped stock can submit after recovery inside the existing window.
Pause/reconciliation gates, cutoff and cleanup remain covered. No live restart.

Cached auction execution verified on 2026-11-24: all four strategy YAML files and
strategy/replay defaults use 09:24:58 execution and a 09:25:00 exclusive cutoff.
The complete suite finished with 847 passes and one test that mocked away depth
subscriptions and expected an execution-time full-tick refresh. That test now
keeps real subscriptions and verifies depth repricing with an immutable planning
context; it passed in an eight-test follow-up including the default/config checks.
The full run loaded the earlier test before its update; no second all-green full
run is claimed. Replay also verifies same-cycle cached-price submission, missing
references waiting without acquisition, deadline expiry, full exit cleanup and
the submission boundaries. JavaScript syntax and diff checks pass. No live
deployment or restart was performed.

Task cleanup policies verified on 2026-11-24: the final targeted run has 72 passes,
including all policy combinations, forced cleanup, ownership handoff, lifecycle
capabilities, hook errors, re-arbitration, deadlines, dashboard projection and real
auction replay. The complete suite finished with 840 passes and one old assertion
requiring a 500 ms auction entry delay. That assertion was updated to require
submission in the skipped-entry admission cycle and passed in the final targeted
run. The full suite had loaded the earlier test before this assertion update; no
second full-suite result is claimed. Compilation, JavaScript syntax/display checks
and `git diff --check` pass. No live deployment or restart was performed.

`tests/test_replanning.py` uses real Nautilus strategy/engine construction and covers
direction limits, actual same-day fills, partial stop residuals, existing/empty-target
failure behavior, cancellation races, trading isolation, archival transactions,
restart state and a full tick-replay automatic-replanning event chain. Web controls
use the existing routing and permissions; validate the JavaScript with `node --check`.

Verified on 2026-11-16: all 26 new tests pass; the complete suite has 533 passes and
36 pre-existing failures, with no new failures compared with the recorded baseline
(506 passes / 37 failures). Python compilation, JavaScript syntax and
`git diff --check` pass. Tests ran with pytest plugin autoload disabled and Nautilus'
uvloop policy because the sandbox disallows the default test plugin's socket setup.

Review fixes verified on 2026-11-17: 11 additional regression tests cover manual
liquidation and daily takeover, triggers before/after snapshot capture and opening,
empty/auction/continuous archive restoration, cancellation before/after coroutine
entry, cross-thread cancellation and request-specific cleanup. Before the fixes,
five tests reproduced the four reported defects. The final related suite has 94
passes; the full suite has 544 passes and the same 36 existing failures as the
2026-11-16 run, with no new failing tests. Python compilation and whitespace checks
pass.

Fill-history fixes verified on 2026-11-17: 12 new regression tests cover tagged and
untagged position alignment, real fills on restored orders, persisted history with
an empty cache, per-plan history refresh, cross-source trade-ID deduplication,
late callbacks, trading dates, audit-only reconciliation persistence, broker-trade
strategy attribution and scoped SQL loading. The final full suite has 569 passes
and the same 36 existing failures as the pre-change tick-replay run (557 passes).
Python compilation and whitespace checks pass. SQL behavior is verified against
an in-memory database; no live database or venue was accessed for this change.

Scheduled replanning verified on 2026-11-18: 20 new tests cover configuration,
window isolation, automatic guards, busy-event coalescing, initial-planning races,
fresh follow-up inputs, cancellation and late activity, expiry/date changes,
archive/reconciliation failures, shutdown and restart scheduling. A real TestClock
tick replay commits a new target at 10:00 without orders, then executes only that
target after 14:30. The related suite has 106 passes; the full suite has 637 passes
and the same 39 failing test IDs as the recorded baseline (617 passes / 39 failures).
Python compilation and whitespace checks pass. No live database or venue was accessed.
