from __future__ import annotations

import math
from collections import defaultdict
from datetime import date
from typing import Any

import numpy as np
import pandas as pd

from backtests.data_providers.clickhouse import ClickHouseBarDataProvider
from backtests.data_providers.clickhouse import ClickHouseBarSchema
from backtests.data_providers.clickhouse import ClickHouseConnectionConfig
from backtests.data_providers.clickhouse import ensure_json_each_row
from backtests.data_providers.clickhouse import quote_identifier
from backtests.data_providers.clickhouse import quote_literal
from backtests.data_providers.model_base import ModelPredictionDataProvider
from backtests.data_providers.model_base import ModelPredictionDataRequest
from backtests.data_providers.model_base import PredictionDataBundle
from backtests.data_providers.model_base import PredictionSignal


class ClickHouseModelPredictionDataProvider(ModelPredictionDataProvider):
    """
    Build model-prediction signals and eligibility metadata from ClickHouse.

    The provider intentionally returns generic stock codes and dates. Venue
    specific conversion belongs in the backtest or live runner.
    """

    def __init__(self, connection: ClickHouseConnectionConfig, *, metadata_asof: date | None = None) -> None:
        self.metadata_asof = metadata_asof
        self.connection = connection
        self._client = ClickHouseBarDataProvider(connection, ClickHouseBarSchema())

    def load(self, request: ModelPredictionDataRequest) -> PredictionDataBundle:
        start = pd.Timestamp(request.start_date).normalize()
        end = pd.Timestamp(request.end_date).normalize()
        query_start_hint = (start - pd.Timedelta(days=int(request.signal_warmup_days))).date()
        history_start = self._trading_history_start(
            start.date(),
            int(request.trading_history_days),
        )
        if history_start is not None:
            query_start_hint = min(query_start_hint, history_start)
        query_end = end.date()
        trading_dates = self._trading_dates(query_start_hint, query_end)
        if not trading_dates:
            raise RuntimeError("No trading dates found for prediction signal range")
        query_start = trading_dates[0].date()

        stock_codes = self._requested_stock_codes(request)

        predictions = self._predictions(
            database=request.predictions_database,
            table=request.predictions_table,
            start_date=query_start,
            end_date=query_end,
            stock_codes=stock_codes,
        )
        if predictions.empty:
            raise RuntimeError(
                f"No predictions found in {self._qualified_table(request.predictions_database, request.predictions_table)} for {query_start}~{query_end}",
            )

        excluded = {normalize_stock_code(code) for code in (request.excluded_stock_codes or set())}
        excluded.discard(None)
        if excluded:
            predictions = predictions.loc[~predictions["stock_code"].isin(excluded)].copy()
        if predictions.empty:
            raise RuntimeError("No predictions left after excluded stock code filtering")

        ranked_predictions = rank_daily_predictions(predictions)
        selected = select_daily_signals(
            ranked_predictions,
            min_score=request.min_score,
            top_frac=request.top_frac,
            max_positions=request.max_positions,
        )
        if selected.empty:
            raise RuntimeError("No prediction signals generated. Check score thresholds and stock universe.")

        universe = sorted(selected["stock_code"].dropna().unique().tolist())
        listed_dates, instrument_names = self._instrument_metadata(universe, start.date(), end.date())
        st_by_date = self._st_dates(universe, query_start, query_end)
        suspended_by_date = self._suspended_dates(universe, query_start, query_end)
        signals_by_date = build_signal_map(selected)

        return PredictionDataBundle(
            signals_by_date=signals_by_date,
            prediction_ranks_by_date=build_prediction_rank_map(ranked_predictions),
            universe=universe,
            trading_dates=[pd.Timestamp(value).date() for value in trading_dates],
            listed_dates=listed_dates,
            st_by_date=st_by_date,
            suspended_by_date=suspended_by_date,
            instrument_names=instrument_names,
            prediction_rows=len(predictions),
            selected_rows=len(selected),
        )

    def preview_predictions_query(self, request: ModelPredictionDataRequest) -> str:
        stock_codes = self._requested_stock_codes(request)
        start = pd.Timestamp(request.start_date).date()
        end = pd.Timestamp(request.end_date).date()
        return self._prediction_sql(
            database=request.predictions_database,
            table=request.predictions_table,
            start_date=start,
            end_date=end,
            stock_codes=stock_codes,
        )

    def _requested_stock_codes(self, request: ModelPredictionDataRequest) -> list[str] | None:
        if request.all_stocks:
            return None
        stock_codes = [normalize_stock_code(code) for code in (request.stock_codes or [])]
        stock_codes = [code for code in stock_codes if code]
        if not stock_codes:
            raise ValueError("stock_codes must not be empty unless all_stocks is enabled")
        return sorted(set(stock_codes))

    def _fetch(self, sql: str) -> list[dict[str, Any]]:
        return self._client.fetch_json_each_row(sql)

    def _trading_dates(self, start_date: date, end_date: date) -> list[pd.Timestamp]:
        sql = f"""
SELECT DISTINCT cal_date AS date
FROM dwd_trade_calendar
WHERE exchange = 'SSE'
  AND is_open = 1
  AND cal_date >= {quote_literal(str(start_date))}
  AND cal_date <= {quote_literal(str(end_date))}
ORDER BY date
"""
        rows = self._fetch(ensure_json_each_row(sql))
        return [pd.Timestamp(row["date"]).normalize() for row in rows]

    def _trading_history_start(self, start_date: date, history_days: int) -> date | None:
        if history_days <= 0:
            return None
        sql = f"""
SELECT cal_date AS date
FROM dwd_trade_calendar
WHERE exchange = 'SSE'
  AND is_open = 1
  AND cal_date < {quote_literal(str(start_date))}
ORDER BY date DESC
LIMIT {history_days:d}
"""
        rows = self._fetch(ensure_json_each_row(sql))
        dates = [pd.Timestamp(row["date"]).date() for row in rows]
        return min(dates) if dates else None

    def _predictions(
        self,
        database: str | None,
        table: str,
        start_date: date,
        end_date: date,
        stock_codes: list[str] | None,
    ) -> pd.DataFrame:
        sql = self._prediction_sql(database, table, start_date, end_date, stock_codes)
        rows = self._fetch(sql)
        return normalize_prediction_frame(pd.DataFrame(rows))

    def _prediction_sql(
        self,
        database: str | None,
        table: str,
        start_date: date,
        end_date: date,
        stock_codes: list[str] | None,
    ) -> str:
        where = [
            f"pred_date >= {quote_literal(str(start_date))}",
            f"pred_date <= {quote_literal(str(end_date))}",
        ]
        if stock_codes is not None:
            values = ", ".join(quote_literal(to_prediction_table_stock_code(code)) for code in stock_codes)
            where.insert(0, f"stock_code IN ({values})")
        sql = f"""
SELECT stock_code, pred_date AS date, score,  pred_return_live
FROM {self._qualified_table(database, table)}
WHERE {" AND ".join(where)}
ORDER BY date, score DESC
"""
        return ensure_json_each_row(sql)

    @staticmethod
    def _qualified_table(database: str | None, table: str) -> str:
        if database is None:
            return quote_identifier(table)
        if "." in table:
            raise ValueError("table must not be database-qualified when database is specified separately")
        return f"{quote_identifier(database)}.{quote_identifier(table)}"

    def _instrument_metadata(
        self,
        stock_codes: list[str],
        start_date: date,
        end_date: date,
    ) -> tuple[dict[str, date], dict[str, str]]:
        values = ", ".join(quote_literal(code) for code in stock_codes)
        validity = ''
        listing_dates = {}
        if self.metadata_asof is not None:
            listings = self._fetch(ensure_json_each_row(f"""
SELECT source_code AS stock_code, min(list_date) AS first_listing, max(list_date) AS last_listing
FROM dwd_security_master
WHERE instrument_type = 'stock' AND source_code IN ({values})
  AND list_date <= toDate({quote_literal(end_date.isoformat())})
GROUP BY source_code
"""))
            for row in listings:
                if row['first_listing'] != row['last_listing']:
                    raise ValueError(f"Ambiguous listing date for {row['stock_code']}")
                listing_dates[normalize_stock_code(row['stock_code'])] = pd.Timestamp(row['first_listing']).date()
            stamp = quote_literal(self.metadata_asof.isoformat() + ' 00:00:00')
            validity = f'AND sys_from <= {stamp} AND sys_to > {stamp} AND available_trade_date <= toDate({stamp})'
        sql = f"""
SELECT source_code AS stock_code, instrument_name AS name, list_date, delist_date, event_date
FROM dwd_security_master
WHERE instrument_type = 'stock'
  AND source_code IN ({values})
  {validity}
ORDER BY stock_code, event_date
"""
        rows = self._fetch(ensure_json_each_row(sql))
        frame = pd.DataFrame(rows)
        if frame.empty:
            return listing_dates, {}
        frame["stock_code"] = frame["stock_code"].map(normalize_stock_code)
        frame["list_date"] = pd.to_datetime(frame["list_date"], errors="coerce")
        frame["delist_date"] = pd.to_datetime(frame["delist_date"], errors="coerce")
        frame["event_date"] = pd.to_datetime(frame["event_date"], errors="coerce")
        frame = frame.dropna(subset=["stock_code"]).sort_values(["stock_code", "event_date"])
        frame = frame.drop_duplicates("stock_code", keep="last")
        start_ts = pd.Timestamp(start_date)
        end_ts = pd.Timestamp(end_date)
        listed = frame["list_date"].fillna(pd.Timestamp.min)
        delisted = frame["delist_date"].fillna(pd.Timestamp.max)
        frame = frame.loc[(listed <= end_ts) & (delisted >= start_ts)]
        listed_dates = {
            row.stock_code: pd.Timestamp(row.list_date).date()
            for row in frame.itertuples()
            if not pd.isna(row.list_date)
        }
        names = {
            row.stock_code: "" if pd.isna(row.name) else str(row.name)
            for row in frame.itertuples()
        }
        return (listing_dates if self.metadata_asof is not None else listed_dates), names

    def _st_dates(self, stock_codes: list[str], start_date: date, end_date: date) -> dict[date, set[str]]:
        values = ", ".join(quote_literal(code) for code in stock_codes)
        sql = f"""
SELECT trade_date AS date, source_code AS stock_code
FROM dwd_stock_st
WHERE source_code IN ({values})
  AND trade_date >= {quote_literal(str(start_date))}
  AND trade_date <= {quote_literal(str(end_date))}
  AND coalesce(type, '') = 'ST'
ORDER BY date, stock_code
"""
        return rows_to_date_sets(self._fetch(ensure_json_each_row(sql)))

    def _suspended_dates(self, stock_codes: list[str], start_date: date, end_date: date) -> dict[date, set[str]]:
        values = ", ".join(quote_literal(code) for code in stock_codes)
        sql = f"""
SELECT trade_date AS date, ts_code AS stock_code
FROM suspend_d
WHERE ts_code IN ({values})
  AND trade_date >= {quote_literal(str(start_date))}
  AND trade_date <= {quote_literal(str(end_date))}
  AND suspend_type = 'S'
ORDER BY date, stock_code
"""
        return rows_to_date_sets(self._fetch(ensure_json_each_row(sql)))


def normalize_stock_code(value: object) -> str | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip().upper()
    if not text:
        return None
    if text.startswith("STOCK:") or text.startswith("STOCK."):
        text = text[6:]
    if text.endswith(".XSHE"):
        return text[:-5] + ".SZ"
    if text.endswith(".XSHG"):
        return text[:-5] + ".SH"
    if text.endswith(".BJSE"):
        return text[:-5] + ".BJ"
    if len(text) >= 3 and text[:2] in {"SH", "SZ", "BJ"} and "." not in text:
        return text[2:] + "." + text[:2]
    return text


def to_prediction_table_stock_code(value: object) -> str:
    text = normalize_stock_code(value)
    if text is None:
        return ""
    if text.endswith((".SH", ".SZ", ".BJ")):
        return text[-2:] + text[:-3]
    return text


def normalize_prediction_frame(frame: pd.DataFrame) -> pd.DataFrame:
    # ``score`` is required (rows without it are dropped); ``pred_return_live`` is the
    # optional expected-return signal, carried through as NaN when missing rather than
    # dropping the row.
    required = ["date", "stock_code", "score"]
    columns = ["date", "stock_code", "score", "pred_return_live"]
    if frame.empty:
        return pd.DataFrame(columns=columns)
    result = frame.copy()
    missing = sorted(set(required).difference(result.columns))
    if missing:
        raise ValueError(f"model_predictions query result is missing columns: {missing}")
    if "pred_return_live" not in result.columns:
        result["pred_return_live"] = np.nan
    result["date"] = pd.to_datetime(result["date"], errors="coerce").dt.normalize()
    result["stock_code"] = result["stock_code"].map(normalize_stock_code)
    result["score"] = pd.to_numeric(result["score"], errors="coerce")
    result["pred_return_live"] = pd.to_numeric(result["pred_return_live"], errors="coerce")
    result = result.dropna(subset=["date", "stock_code", "score"]).copy()
    result = result.loc[np.isfinite(result["score"].astype(float))].copy()
    result = result.sort_values(["date", "stock_code", "score"], ascending=[True, True, False])
    result = result.drop_duplicates(["date", "stock_code"], keep="first")
    return result.loc[:, columns].reset_index(drop=True)


def select_daily_signals(
    samples: pd.DataFrame,
    min_score: float | None,
    top_frac: float,
    max_positions: int,
) -> pd.DataFrame:
    frame = rank_daily_predictions(samples)
    if min_score is not None:
        frame = frame.loc[frame["score"] >= float(min_score)].copy()
    if frame.empty:
        return frame
    selected_parts = []
    for _, part in frame.groupby("date", sort=True):
        part = part.sort_values("rank")
        top_count = max(1, int(math.ceil(len(part) * float(top_frac))))
        if max_positions > 0:
            top_count = min(top_count, int(max_positions))
        selected_parts.append(part.head(top_count).copy())
    if not selected_parts:
        return frame.iloc[0:0].copy()
    return pd.concat(selected_parts, ignore_index=True)


def rank_daily_predictions(samples: pd.DataFrame) -> pd.DataFrame:
    """Rank every loaded prediction before candidate-list truncation."""
    frame = samples.drop(columns=["rank"], errors="ignore").copy()
    if frame.empty:
        frame["rank"] = pd.Series(dtype="int64")
        return frame
    frame = frame.sort_values(
        ["date", "score", "stock_code"],
        ascending=[True, False, True],
    ).reset_index(drop=True)
    frame["rank"] = frame.groupby("date", sort=False).cumcount() + 1
    return frame


def build_prediction_rank_map(ranked: pd.DataFrame) -> dict[date, dict[str, int]]:
    result: dict[date, dict[str, int]] = {}
    for value, part in ranked.groupby("date", sort=True):
        result[pd.Timestamp(value).date()] = {
            str(row.stock_code): int(row.rank)
            for row in part.itertuples()
        }
    return result


def build_signal_map(selected: pd.DataFrame) -> dict[date, list[PredictionSignal]]:
    signals_by_date: dict[date, list[PredictionSignal]] = {}
    for value, part in selected.groupby("date", sort=True):
        signal_date = pd.Timestamp(value).date()
        signals = []
        for row in part.sort_values("rank").itertuples():
            pred_return_live = getattr(row, "pred_return_live", None)
            signals.append(
                PredictionSignal(
                    signal_date=signal_date,
                    stock_code=str(row.stock_code),
                    score=float(row.score),
                    rank=int(row.rank),
                    pred_return_live=(
                        None
                        if pred_return_live is None or pd.isna(pred_return_live)
                        else float(pred_return_live)
                    ),
                ),
            )
        signals_by_date[signal_date] = signals
    return signals_by_date


def rows_to_date_sets(rows: list[dict[str, Any]]) -> dict[date, set[str]]:
    result: dict[date, set[str]] = defaultdict(set)
    for row in rows:
        stock_code = normalize_stock_code(row.get("stock_code"))
        if not stock_code:
            continue
        result[pd.Timestamp(row["date"]).date()].add(stock_code)
    return dict(result)
