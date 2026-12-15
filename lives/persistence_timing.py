"""Worker-side measurements for asynchronous MySQL writes."""
from time import monotonic


class PersistenceTiming:
    def __init__(self) -> None:
        self._samples: dict[str, tuple[int, float, float, float]] = {}

    def observe(self, stage: str, started: float) -> None:
        elapsed = monotonic() - started
        count, total, _, maximum = self._samples.get(stage, (0, 0.0, 0.0, 0.0))
        self._samples[stage] = count + 1, total + elapsed, elapsed, max(maximum, elapsed)

    def snapshot(self) -> dict[str, dict[str, int | float]]:
        return {
            stage: {"count": count, "sum_secs": total, "last_secs": last, "max_secs": maximum}
            for stage, (count, total, last, maximum) in self._samples.copy().items()
        }
