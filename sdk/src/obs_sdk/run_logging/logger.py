"""Fail-open writer for run events and log links.

Logging must never break a pipeline: if the store is unreachable or a statement fails, the
logger writes a warning to the task log and the task carries on.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence

from .. import tables
from ..store.base import ObsStore
from .events import LogLink, RunEvent

log = logging.getLogger(__name__)


class RunLogger:
    def __init__(self, store: ObsStore, *, raise_errors: bool = False) -> None:
        self._store = store
        self._raise_errors = raise_errors

    def record(self, event: RunEvent, links: Sequence[LogLink] = ()) -> bool:
        """Write an event and its log links in one transaction. Returns False if the write failed."""
        return self.record_batch([event], links)

    def record_batch(self, events: Sequence[RunEvent], links: Sequence[LogLink] = ()) -> bool:
        """Write several events and links in one transaction (one Redshift call)."""
        if not events and not links:
            return True
        inserts = {}
        if events:
            inserts[tables.RUN_EVENTS] = [event.to_row() for event in events]
        if links:
            inserts[tables.RUN_LOGS] = [link.to_row() for link in links]
        try:
            self._store.insert(inserts)
        except Exception:
            if self._raise_errors:
                raise
            first = events[0] if events else None
            log.warning(
                "obs_sdk: could not record %s event for %s step %s; the task continues",
                first.event_type if first else "log link",
                first.ref.pipeline_run_id if first else links[0].ref.pipeline_run_id,
                first.ref.step_id if first else links[0].ref.step_id,
                exc_info=True,
            )
            return False
        return True
