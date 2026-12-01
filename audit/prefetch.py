"""Bounded ordered prefetch queue overlapping partition download/staging with sequential scanning.

Guarantees:
  - Strict chronological partition order (`0, 1, ..., N-1`) delivered to the single
    stateful consumer so orderbook delta sequences are NEVER split across processes.
  - Bounded disk & memory footprint (`prefetch_size` limits in-flight downloaded partitions).
  - Automatic cleanup of temporary downloaded `.tsv.zst` files immediately after consumption.
  - Reuses existing `hourly_incremental_qa` & `tokyo_l2_bt_fetch` verification logic for
    remote `[qa]` rclone archives.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
import json
from pathlib import Path
import queue
import threading
import time
from typing import Any, Iterator


@dataclass(slots=True)
class PartitionTask:
    index: int
    window_id: str
    meta: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class ReadyPartition:
    index: int
    window_id: str
    data_path: Path
    manifest: dict[str, Any]
    fetch_elapsed_s: float
    bytes_fetched: int = 0
    cleanup_paths: tuple[Path, ...] = ()

    def cleanup(self) -> None:
        for p in self.cleanup_paths:
            try:
                if p.exists():
                    p.unlink()
            except OSError:
                pass


class PartitionSource(ABC):
    """Abstract ordered partition provider (local disk or verified remote rclone archive)."""

    @abstractmethod
    def list_tasks(self) -> list[PartitionTask]:
        """Return partitions strictly sorted in chronological `window_id` order."""

    @abstractmethod
    def fetch_one(self, task: PartitionTask) -> ReadyPartition:
        """Download/stage & verify one partition; safe to call from worker threads."""


class LocalPartitionSource(PartitionSource):
    """Reads pre-existing local `.tsv.zst` + `.manifest.json` partition pairs.

    Optionally accepts `simulated_io_delay_s` for Phase 2 download/compute pipeline
    overlap benchmarking without requiring external network access.
    """

    def __init__(
        self,
        items: list[tuple[str, Path, Path | dict[str, Any]]],
        *,
        simulated_io_delay_s: float = 0.0,
    ) -> None:
        self._items = sorted(items, key=lambda x: str(x[0]))
        self.simulated_io_delay_s = float(simulated_io_delay_s)

    def list_tasks(self) -> list[PartitionTask]:
        return [
            PartitionTask(index=i, window_id=str(wid), meta={"data_path": dpath, "manifest_ref": mref})
            for i, (wid, dpath, mref) in enumerate(self._items)
        ]

    def fetch_one(self, task: PartitionTask) -> ReadyPartition:
        t0 = time.perf_counter()
        if self.simulated_io_delay_s > 0.0:
            time.sleep(self.simulated_io_delay_s)
        dpath = Path(task.meta["data_path"])
        mref = task.meta["manifest_ref"]
        bytes_fetched = dpath.stat().st_size if dpath.is_file() else 0
        if isinstance(mref, dict):
            mf = mref
        else:
            mpath = Path(mref)
            raw_m = mpath.read_bytes()
            bytes_fetched += len(raw_m)
            mf = json.loads(raw_m)
        return ReadyPartition(
            index=task.index,
            window_id=task.window_id,
            data_path=dpath,
            manifest=mf,
            fetch_elapsed_s=time.perf_counter() - t0,
            bytes_fetched=bytes_fetched,
            cleanup_paths=(),
        )


class RemoteRcloneArchiveSource(PartitionSource):
    """Verified read-only remote archive source reusing `hourly_incremental_qa` & `tokyo_l2_bt_fetch`."""

    def __init__(
        self,
        *,
        remote: str,
        collector_config: dict[str, Any],
        exchange: str,
        date_utc: str,
        stage_dir: Path,
        run_id: str | None = None,
        window_filter: set[str] | None = None,
        preloaded_candidates: list[dict[str, Any]] | None = None,
        preloaded_index_run_id: str | None = None,
    ) -> None:
        self.remote = remote
        self.collector_config = collector_config
        self.exchange = exchange
        self.date_utc = date_utc
        self.stage_dir = Path(stage_dir)
        self.stage_dir.mkdir(parents=True, exist_ok=True)
        self.run_id = run_id or None
        self.window_filter = set(window_filter) if window_filter else None
        self._preloaded_candidates = list(preloaded_candidates) if preloaded_candidates is not None else None
        self.index_run_id: str | None = preloaded_index_run_id

    def list_tasks(self) -> list[PartitionTask]:
        if self._preloaded_candidates is not None:
            candidates = self._preloaded_candidates
        else:
            import hourly_incremental_qa as archive
            from scripts.tokyo_l2_bt_fetch import day_start_s

            d_start_s = day_start_s(self.date_utc)
            candidates, disc_mode, warnings, _, index_run_id = archive._discover_verified_candidates(
                self.remote,
                self.collector_config,
                since_date=self.date_utc,
                since_start_s=d_start_s,
                run_id_filter=self.run_id,
                download_retries=3,
                sleeper=time.sleep,
            )
            if disc_mode != "archive_manifest_index":
                raise RuntimeError(f"verified archive index unavailable: mode={disc_mode}, warnings={warnings}")
            self.index_run_id = index_run_id
        chosen = sorted(
            [
                c
                for c in candidates
                if c["exchange"] == self.exchange
                and c["date_utc"] == self.date_utc
                and (self.window_filter is None or str(c["window_id"]) in self.window_filter)
            ],
            key=lambda x: str(x["window_id"]),
        )
        return [
            PartitionTask(index=i, window_id=str(c["window_id"]), meta={"cand": c})
            for i, c in enumerate(chosen)
        ]

    def fetch_one(self, task: PartitionTask) -> ReadyPartition:
        import hourly_incremental_qa as archive
        from scripts.tokyo_l2_bt_fetch import _safe_rel

        t0 = time.perf_counter()
        c = task.meta["cand"]
        rel_m = _safe_rel(c["source_manifest"], "raw")
        rel_d = _safe_rel(c["source_data"], "raw")
        mpath = self.stage_dir / rel_m
        dpath = self.stage_dir / rel_d
        mpath.parent.mkdir(parents=True, exist_ok=True)
        archive._download_with_retry(self.remote, str(rel_m), mpath, retries=3, sleeper=time.sleep)
        archive._download_with_retry(self.remote, str(rel_d), dpath, retries=3, sleeper=time.sleep)
        mf = json.loads(mpath.read_bytes())
        archive._verify_three_way_index_manifest_data(
            cand=c, manifest_path=mpath, manifest=mf, data_path=dpath, run_id_filter=self.run_id,
        )
        bytes_fetched = dpath.stat().st_size + mpath.stat().st_size
        return ReadyPartition(
            index=task.index,
            window_id=task.window_id,
            data_path=dpath,
            manifest=mf,
            fetch_elapsed_s=time.perf_counter() - t0,
            bytes_fetched=bytes_fetched,
            cleanup_paths=(dpath, mpath),
        )


_SENTINEL = object()


class OrderedBoundedPrefetcher:
    """Downloads/stages partitions in parallel threads and yields them in STRICT task order.

    Backpressure: at most `prefetch_size` partitions may be in-flight or buffered waiting
    for the consumer, bounding both temporary disk space and RAM.
    """

    def __init__(
        self,
        source: PartitionSource,
        tasks: list[PartitionTask],
        *,
        prefetch_size: int = 4,
        download_workers: int = 2,
    ) -> None:
        self.source = source
        self.tasks = list(tasks)
        self.prefetch_size = max(1, int(prefetch_size))
        self.download_workers = max(1, min(int(download_workers), self.prefetch_size))
        self.total_fetch_wait_s = 0.0
        self.total_worker_fetch_s = 0.0
        self.total_bytes_fetched = 0
        self.partitions_fetched = 0

    def iter_ordered(self) -> Iterator[ReadyPartition]:
        if not self.tasks:
            return
        if self.prefetch_size == 1 and self.download_workers == 1:
            for task in self.tasks:
                t0 = time.perf_counter()
                ready = self.source.fetch_one(task)
                self.total_fetch_wait_s += time.perf_counter() - t0
                self.total_worker_fetch_s += ready.fetch_elapsed_s
                self.total_bytes_fetched += ready.bytes_fetched
                self.partitions_fetched += 1
                try:
                    yield ready
                finally:
                    ready.cleanup()
            return

        # Semaphore limits total in-flight + queued ReadyPartitions to `prefetch_size`
        slots = threading.Semaphore(self.prefetch_size)
        out_q: queue.Queue[Any] = queue.Queue(maxsize=self.prefetch_size)
        stop_event = threading.Event()
        err_box: list[BaseException] = []

        def _producer() -> None:
            pool = ThreadPoolExecutor(max_workers=self.download_workers)
            futures: list[Future[ReadyPartition]] = []
            try:
                pending: list[Future[ReadyPartition]] = []
                # Keep an explicit index cursor so we never lose a task when semaphore is full
                next_idx = 0
                n_tasks = len(self.tasks)

                def _fill_slots(*, block_if_empty: bool) -> None:
                    nonlocal next_idx
                    while next_idx < n_tasks and not stop_event.is_set():
                        acquired = slots.acquire(blocking=False)
                        if not acquired:
                            if block_if_empty and not pending:
                                acquired = slots.acquire(timeout=0.05)
                                if not acquired:
                                    continue
                            else:
                                break
                        t = self.tasks[next_idx]
                        next_idx += 1
                        fut = pool.submit(self.source.fetch_one, t)
                        pending.append(fut)
                        futures.append(fut)

                _fill_slots(block_if_empty=True)
                while (pending or next_idx < n_tasks) and not stop_event.is_set():
                    if not pending:
                        _fill_slots(block_if_empty=True)
                        continue
                    head = pending.pop(0)
                    ready = head.result()
                    out_q.put(ready)
                    _fill_slots(block_if_empty=False)
            except BaseException as exc:
                err_box.append(exc)
                stop_event.set()
            finally:
                for f in futures:
                    if not f.done():
                        f.cancel()
                pool.shutdown(wait=True, cancel_futures=True)
                out_q.put(_SENTINEL)

        prod_thread = threading.Thread(target=_producer, name="audit-prefetch", daemon=True)
        prod_thread.start()
        try:
            while True:
                t_wait = time.perf_counter()
                item = out_q.get()
                self.total_fetch_wait_s += time.perf_counter() - t_wait
                if item is _SENTINEL:
                    break
                assert isinstance(item, ReadyPartition)
                self.total_worker_fetch_s += item.fetch_elapsed_s
                self.total_bytes_fetched += item.bytes_fetched
                self.partitions_fetched += 1
                try:
                    yield item
                finally:
                    # Release backpressure slot only AFTER consumer finishes & cleans up file
                    item.cleanup()
                    slots.release()
            if err_box:
                raise err_box[0]
        finally:
            stop_event.set()
            # Drain queue so producer cannot block on out_q.put
            while prod_thread.is_alive():
                try:
                    leftover = out_q.get(timeout=0.05)
                    if isinstance(leftover, ReadyPartition):
                        leftover.cleanup()
                    if leftover is not _SENTINEL:
                        slots.release()
                except queue.Empty:
                    slots.release()
            prod_thread.join(timeout=5.0)
