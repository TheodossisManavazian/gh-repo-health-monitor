"""The two stateful processors (`transformWithStateInPandas`, event-time mode).

ActivityProcessor   key (repo_id, week)         indicators 1 and 2: per-actor counts, duplicate event ids ignored.
ResponseProcessor   key (repo_id, opened week, item type)   indicator 3: one record per issue / PR in a map.

Each call emits the full current aggregate for its key (never a delta), so the Postgres write is a plain upsert.
Timers are event-time: they fire when the watermark passes them.
  activity   one timer at the end of the week: the week is closed, emit the final row, drop the state.
  response   a timer 7 days after each item opened (it becomes eligible for "unanswered"), and one at the end of the
             response-tracking horizon after the week ended: emit the final row, drop the state.
Metric math lives in `src/streaming/logic.py`.
"""

from collections.abc import Iterator

import pandas as pd
from pyspark.sql.streaming.stateful_processor import (
    ExpiredTimerInfo,
    StatefulProcessor,
    StatefulProcessorHandle,
    TimerValues,
)
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.streaming import logic

ACTIVITY_OUT = StructType(
    [
        StructField("repo_id", LongType()),
        StructField("week_start", StringType()),
        StructField("active_contributors", IntegerType()),
        StructField("total_actions", IntegerType()),
        StructField("top3_actions", IntegerType()),
        StructField("is_final", BooleanType()),
        StructField("as_of_ms", LongType()),
        StructField("event_time", TimestampType()),  # = as_of_ms; Spark needs an event-time column in the output
    ]
)

RESPONSE_OUT = StructType(
    [
        StructField("repo_id", LongType()),
        StructField("week_start", StringType()),
        StructField("item_type", StringType()),
        StructField("items_opened", IntegerType()),
        StructField("answered", IntegerType()),
        StructField("unanswered", IntegerType()),
        StructField("not_yet_eligible", IntegerType()),
        StructField("median_response_seconds", DoubleType()),
        StructField("answered_within_7d_frac", DoubleType()),
        StructField("is_final", BooleanType()),
        StructField("as_of_ms", LongType()),
        StructField("event_time", TimestampType()),  # = as_of_ms; Spark needs an event-time column in the output
    ]
)


def _frame(row: dict, schema: StructType) -> pd.DataFrame:
    row["event_time"] = pd.Timestamp(row["as_of_ms"], unit="ms")
    return pd.DataFrame([row], columns=schema.fieldNames())


class ActivityProcessor(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle) -> None:
        self.handle = handle
        self.counts = handle.getMapState("counts", "actor string", "n long")
        self.seen = handle.getMapState("seen", "event_id string", "n int")

    def _emit(self, key, now_ms: int, final: bool) -> pd.DataFrame:
        repo_id, week_ms = key
        counts = {k[0]: v[0] for k, v in self.counts.iterator()}
        active, total, top3 = logic.activity_summary(counts)
        row = {
            "repo_id": int(repo_id),
            "week_start": logic.week_label(week_ms),
            "active_contributors": active,
            "total_actions": total,
            "top3_actions": top3,
            "is_final": final,
            "as_of_ms": now_ms,
        }
        return _frame(row, ACTIVITY_OUT)

    def handleInputRows(self, key, rows, timerValues: TimerValues) -> Iterator[pd.DataFrame]:
        _, week_ms = key
        latest = timerValues.getCurrentWatermarkInMs()
        for pdf in rows:
            latest = max(latest, int(pdf["action_ms"].max()))
            for event_id, login in zip(pdf["event_id"], pdf["actor_login"]):
                if self.seen.containsKey((event_id,)):  # GH Archive repeats some events
                    continue
                self.seen.updateValue((event_id,), (1,))
                login = login or ""
                current = self.counts.getValue((login,))
                self.counts.updateValue((login,), ((current[0] if current else 0) + 1,))
        self.handle.registerTimer(int(week_ms) + logic.WEEK_MS)  # week closes
        yield self._emit(key, latest, final=False)

    def handleExpiredTimer(
        self, key, timerValues: TimerValues, expiredTimerInfo: ExpiredTimerInfo
    ) -> Iterator[pd.DataFrame]:
        if not self.counts.exists():
            return
        yield self._emit(key, timerValues.getCurrentWatermarkInMs(), final=True)
        self.counts.clear()
        self.seen.clear()


class ResponseProcessor(StatefulProcessor):
    def __init__(self, horizon_days: int):
        self.horizon_ms = horizon_days * logic.DAY_MS

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.handle = handle
        # item_number -> (opened_ms, author, open_seen, first_response_ms)
        self.items = handle.getMapState(
            "items", "item_number long", "opened_ms long, author string, open_seen int, first_response_ms long"
        )

    def _emit(self, key, now_ms: int, final: bool) -> pd.DataFrame | None:
        repo_id, week_ms, item_type = key
        summary = logic.response_summary([v for _, v in self.items.iterator()], now_ms)
        if summary is None:
            return None
        row = {
            "repo_id": int(repo_id),
            "week_start": logic.week_label(week_ms),
            "item_type": item_type,
            **summary,
            "is_final": final,
            "as_of_ms": now_ms,
        }
        return _frame(row, RESPONSE_OUT)

    def handleInputRows(self, key, rows, timerValues: TimerValues) -> Iterator[pd.DataFrame]:
        _, week_ms, _ = key
        latest = timerValues.getCurrentWatermarkInMs()
        for pdf in rows:
            latest = max(latest, int(pdf["action_ms"].max()))
            for r in pdf.itertuples(index=False):
                number = int(r.item_number)
                current = self.items.getValue((number,))
                state = logic.apply_event(
                    current,
                    event_type=r.event_type,
                    actor_login=r.actor_login,
                    is_bot=bool(r.is_bot),
                    author=r.item_author_login,
                    opened_ms=int(r.opened_ms),
                    action_ms=int(r.action_ms),
                )
                self.items.updateValue((number,), state)
                if current is None:  # first sight of this item: it becomes eligible for "unanswered" 7 days later
                    self.handle.registerTimer(state[0] + logic.FOLLOW_UP_MS)
        # end of tracking: the week is over and its last item has had the full horizon
        self.handle.registerTimer(int(week_ms) + logic.WEEK_MS + self.horizon_ms)
        frame = self._emit(key, latest, final=False)
        if frame is not None:
            yield frame

    def handleExpiredTimer(
        self, key, timerValues: TimerValues, expiredTimerInfo: ExpiredTimerInfo
    ) -> Iterator[pd.DataFrame]:
        if not self.items.exists():
            return
        _, week_ms, _ = key
        now_ms = timerValues.getCurrentWatermarkInMs()
        final = now_ms >= int(week_ms) + logic.WEEK_MS + self.horizon_ms
        frame = self._emit(key, now_ms, final=final)
        if frame is not None:
            yield frame
        if final:
            self.items.clear()
            for timer in list(self.handle.listTimers()):
                self.handle.deleteTimer(timer)
