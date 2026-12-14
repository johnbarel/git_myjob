"""
Expected value (D+1) per KPI with sktime.

Input  : table with columns  tbl_dt (YYYYMMDD), KPI_CD, KPI_VALUE
Output : DataFrame with columns tbl_dt (the day being predicted), KPI_CD, KPI_VALUE (expected value)

Steps per KPI
  1. Build a clean daily series
  2. Backtest a few simple candidate models on the last N days (one-step-ahead)
  3. Keep the model with the lowest error
  4. Refit on the recent window and predict tomorrow


In STRUCTURAL_BREAKS, put the exact date the new price took effect, for example {"VOICE_REV": "2026-07-01"}. I used July 1 as a placeholder, so please correct it. Only the KPIs listed there are treated this way.
BREAK_MODE = "truncate" is the default and the simplest option. It trains only on data from the break date onwards. With roughly 100 days of post-July history, that is enough for the weekly pattern.
BREAK_MODE = "rescale" keeps the longer history. It compares 4 full weeks before the break with 4 full weeks after it, skipping the first week of transition. It then multiplies the pre-break values by that ratio so the old data sits at the new level.
"""

import warnings
import numpy as np
import pandas as pd
from sklearn.dummy import DummyRegressor

from sktime.forecasting.naive import NaiveForecaster
from sktime.forecasting.theta import ThetaForecaster
from sktime.forecasting.ets import AutoETS
from sktime.forecasting.compose import TransformedTargetForecaster, make_reduction
from sktime.transformations.series.boxcox import LogTransformer
from sktime.transformations.series.detrend import Deseasonalizer
from sktime.forecasting.model_evaluation import evaluate
from sktime.forecasting.model_selection import SlidingWindowSplitter
from sktime.performance_metrics.forecasting import MeanAbsolutePercentageError

warnings.filterwarnings("ignore")

# ----------------------------------------------------------------------
# 0. Configuration
# ----------------------------------------------------------------------
KPI_LIST = ["VOICE_REV", "KPI_2", "KPI_3", "KPI_4", "KPI_5"]   # <- your 4-5 KPIs
SEASONAL_PERIOD = 7        # weekly seasonality for daily data
TRAIN_WINDOW = 180         # days of history used to fit the model
BACKTEST_DAYS = 60         # how many recent days to test candidates on
INCLUDE_BOUNDS = False     # True -> also output LOWER / UPPER (95% interval)
COVERAGE = 0.95

# Structural breaks (price increase, tariff change, ...)
# KPI -> first day the new price applies (YYYY-MM-DD). Put the exact date here.
STRUCTURAL_BREAKS = {"VOICE_REV": "2026-07-01"}
# "truncate": train only on data from the break date onwards (simplest, safest)
# "rescale" : multiply the pre-break history by the observed level ratio, keeps more history
BREAK_MODE = "truncate"
TRANSITION_DAYS = 7        # days right after the break ignored when measuring the new level
FALLBACK_BACKTEST_DAYS = 30  # used when the post-break history is too short for BACKTEST_DAYS
MIN_TRAIN_DAYS = 42        # minimum 6 weeks to learn the weekly pattern

SQL = """
SELECT tbl_dt, KPI_CD, KPI_VALUE
FROM your_schema.your_kpi_table
WHERE KPI_CD IN ({kpis})
  AND tbl_dt >= '{start}'
"""


# ----------------------------------------------------------------------
# 1. Load data from Presto/Trino
# ----------------------------------------------------------------------
def load_data() -> pd.DataFrame:
    import trino  # or: from pyhive import presto

    conn = trino.dbapi.connect(
        host="YOUR_HOST", port=8080, user="YOUR_USER",
        catalog="hive", schema="your_schema",
    )
    start = (pd.Timestamp.today() - pd.Timedelta(days=TRAIN_WINDOW + BACKTEST_DAYS + 60)).strftime("%Y%m%d")
    query = SQL.format(kpis=",".join(f"'{k}'" for k in KPI_LIST), start=start)
    return pd.read_sql(query, conn)


# ----------------------------------------------------------------------
# 2. Build a clean daily series for one KPI
# ----------------------------------------------------------------------
def build_series(df: pd.DataFrame, kpi: str) -> pd.Series:
    d = df[df["KPI_CD"] == kpi].copy()
    d["tbl_dt"] = pd.to_datetime(d["tbl_dt"].astype(str), format="%Y%m%d")
    y = (d.groupby("tbl_dt")["KPI_VALUE"].sum()      # one value per day
           .sort_index()
           .astype(float)
           .asfreq("D"))                              # make missing days explicit
    y = y.interpolate(limit_direction="both")         # sktime models do not accept NaN
    y.index = y.index.to_period("D")                  # PeriodIndex is the safest for sktime
    y.name = kpi
    return y


def apply_break(y: pd.Series, kpi: str) -> pd.Series:
    """Neutralise the effect of a known level shift (e.g. a price increase)."""
    if kpi not in STRUCTURAL_BREAKS:
        return y

    cut = pd.Period(STRUCTURAL_BREAKS[kpi], freq="D")

    if BREAK_MODE == "truncate":
        return y[y.index >= cut]

    # rescale: compare 4 full weeks before vs 4 full weeks after the break
    # (28 days = same weekday mix on both sides, so the ratio is not distorted)
    pre = y[y.index < cut].iloc[-28:]
    post = y[y.index >= cut + TRANSITION_DAYS].iloc[:28]
    if len(pre) < 28 or len(post) < 28:
        print(f"   not enough data to rescale {kpi}, falling back to truncate")
        return y[y.index >= cut]

    ratio = post.mean() / pre.mean()
    print(f"   {kpi}: level ratio after/before the break = {ratio:.3f}")
    y_adj = y.copy()
    y_adj[y_adj.index < cut] = y_adj[y_adj.index < cut] * ratio
    return y_adj


# ----------------------------------------------------------------------
# 3. Candidate models (simple and robust)
# ----------------------------------------------------------------------
def get_candidates() -> dict:
    return {
        # same weekday last week: the baseline to beat
        "naive_s7": NaiveForecaster(strategy="last", sp=SEASONAL_PERIOD),
        "naive_mean": NaiveForecaster(strategy="mean"),
        "naive_drift": NaiveForecaster(strategy="drift"),
        "naive_median": make_reduction(
            DummyRegressor(strategy="quantile", quantile=0.5),
            window_length=1,
            strategy="recursive",
        ),
        "theta": ThetaForecaster(sp=SEASONAL_PERIOD),
        "ets_log_deseason": TransformedTargetForecaster([
            ("log", LogTransformer()),
            ("deseason", Deseasonalizer(model="additive", sp=SEASONAL_PERIOD)),
            ("model", AutoETS(auto=True)),
        ]),
    }


# ----------------------------------------------------------------------
# 4. Backtest and pick the best model for one series
# ----------------------------------------------------------------------
def select_best_model(y: pd.Series, train_window: int, backtest_days: int):
    y_bt = y.iloc[-(train_window + backtest_days):]
    cv = SlidingWindowSplitter(window_length=train_window, step_length=1, fh=1)
    metric = MeanAbsolutePercentageError(symmetric=True)

    scores = {}
    for name, forecaster in get_candidates().items():
        try:
            res = evaluate(forecaster=forecaster, y=y_bt, cv=cv,
                           scoring=metric, strategy="refit",
                           return_data=False, error_score=np.nan)
            col = [c for c in res.columns if c.startswith("test_")][0]
            score = res[col].mean()
            if not np.isnan(score):
                scores[name] = score
        except Exception as e:
            print(f"   {name} failed: {e}")

    if not scores:                       # everything failed -> safe fallback
        return "naive_s7", np.nan
    best = min(scores, key=scores.get)
    return best, scores[best]


# ----------------------------------------------------------------------
# 5. Fit on the recent window and predict tomorrow
# ----------------------------------------------------------------------
def forecast_next_day(y: pd.Series, model_name: str, train_window: int):
    forecaster = get_candidates()[model_name]
    y_train = y.iloc[-train_window:]
    forecaster.fit(y_train)
    y_pred = forecaster.predict(fh=1)

    result = {
        "tbl_dt": y_pred.index[0].to_timestamp().strftime("%Y%m%d"),
        "KPI_VALUE": float(y_pred.iloc[0]),
    }
    if INCLUDE_BOUNDS:
        ci = forecaster.predict_interval(fh=1, coverage=COVERAGE)
        result["LOWER"] = float(ci.iloc[0, 0])
        result["UPPER"] = float(ci.iloc[0, 1])
    return result


# ----------------------------------------------------------------------
# 6. Run for all KPIs
# ----------------------------------------------------------------------
def run(df: pd.DataFrame) -> pd.DataFrame:
    rows, summary = [], []
    for kpi in KPI_LIST:
        print(f"-> {kpi}")
        y = apply_break(build_series(df, kpi), kpi)

        # adapt window sizes to the history available (short after a break)
        backtest_days = BACKTEST_DAYS
        if len(y) < TRAIN_WINDOW + backtest_days:
            backtest_days = FALLBACK_BACKTEST_DAYS
        train_window = min(TRAIN_WINDOW, len(y) - backtest_days)
        if train_window < MIN_TRAIN_DAYS:
            print(f"   not enough history ({len(y)} days), skipped")
            continue

        best, score = select_best_model(y, train_window, backtest_days)
        out = forecast_next_day(y, best, train_window)
        out["KPI_CD"] = kpi
        rows.append(out)
        summary.append({"KPI_CD": kpi, "model": best, "backtest_smape": score})
        print(f"   model={best}  sMAPE={score:.3f}  expected={out['KPI_VALUE']:.2f}")

    cols = ["tbl_dt", "KPI_CD", "KPI_VALUE"] + (["LOWER", "UPPER"] if INCLUDE_BOUNDS else [])
    result = pd.DataFrame(rows)[cols]
    print("\nModel choice per KPI:")
    print(pd.DataFrame(summary).to_string(index=False))
    return result


if __name__ == "__main__":
    data = load_data()
    expected = run(data)
    print("\nExpected values:")
    print(expected.to_string(index=False))

    # Save (or write back to Hive/Presto with your usual process)
    expected.to_csv("kpi_expected_value.csv", index=False)
