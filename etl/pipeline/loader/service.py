"""Load decoded events and finish batches independently of Kafka polling."""
from collections import defaultdict
from uuid import UUID

from ..clickhouse import writer
from ..config import fault
from ..postgres import active, advance
from . import state


class BatchLoader:
    def __init__(self, db):
        self.db = db

    def load(self, events):
        """Return only after every event has a durable delivery receipt."""
        groups = defaultdict(dict)
        for event in events:
            group = UUID(event["batch_id"]), event["source_table"]
            groups[group][event["event_id"]] = event

        for (batch_id, source), pending in groups.items():
            for event_id in state.delivered_ids(self.db, batch_id, list(pending)):
                del pending[event_id]
            if not pending:
                continue
            writer.append(source, pending.values())
            fault("clickhouse")
            state.record_delivery(self.db, batch_id, source, list(pending))
            fault("receipts")

    def reconcile(self):
        """Also run on idle polls for empty batches and interrupted rebuilds."""
        batch = active(self.db)
        if not batch:
            return True
        batch_id = batch["batch_id"]
        if batch["status"] == "PUBLISHED":
            if batch["rows_loaded"] != batch["expected_events"]:
                return False
            state.check_receipts(self.db, batch_id)
            advance(self.db, batch_id, "PUBLISHED", "LOADED")
        elif batch["status"] != "LOADED":
            return False

        if batch["expected_events"]:
            writer.rebuild(batch_id, state.receipt_counts(self.db, batch_id))
        state.complete(self.db, batch)
        print(batch_id, "COMPLETED", f"loaded={batch['rows_loaded']} rejected={batch['rows_rejected']}", flush=True)
        return True
