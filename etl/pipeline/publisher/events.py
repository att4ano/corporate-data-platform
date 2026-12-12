"""Convert a validated staging row into the versioned Kafka envelope."""
from datetime import datetime, timezone

from ..config import MOSCOW


def utc(value):
    return datetime.fromisoformat(value).astimezone(timezone.utc).isoformat(timespec="microseconds")


def transform(row):
    source, key, p = row["source_table"], row["source_id"], row["payload"]
    if source == "products":
        return dict(product_sk=key, product_id=p["product_id"], sku=p["product"]["sku"].strip(),
                    product_name=p["name"].strip(), category_code=p["category"]["category_code"].strip(),
                    category_name=p["category"]["name"].strip(), valid_from=utc(p["valid_from"]),
                    valid_to=utc(p["valid_to"]) if p.get("valid_to") else None)
    if source != "movements":
        entity = source.removesuffix("s")
        code = entity + "_code"
        return {entity + "_sk": key, code: p[code].strip(), "name": p["name"].strip()}

    doc = p["document"]
    price, qty = p.get("unit_price"), p["qty"]
    occurred = datetime.fromisoformat(doc["occurred_at"])
    return dict(movement_id=key, document_id=doc["document_id"], document_no=doc["document_no"].strip(),
                line_no=p["line_no"], occurred_at=utc(doc["occurred_at"]),
                day=occurred.astimezone(MOSCOW).date(), kind=doc["kind"],
                product_sk=row["product_sk"], product_id=p["product_id"],
                from_warehouse_sk=doc.get("from_warehouse_id") or 0, to_warehouse_sk=doc.get("to_warehouse_id") or 0,
                supplier_sk=doc.get("supplier_id") or 0, qty=qty,
                unit_price=None if price is None else format(price, ".2f"),
                amount=None if price is None else format(price * qty, ".2f"))


def make_event(row):
    event = {k: row[k] for k in ("event_id", "batch_id", "source_table", "source_id", "version")}
    event["operation"] = "UPDATE" if row["previously_delivered"] else "INSERT"
    event["payload"] = transform(row)
    return event
