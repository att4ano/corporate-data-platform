"""Generate ordered warehouse documents against an in-memory stock ledger."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from random import Random


@dataclass
class Line:
    product_id: int
    qty: int
    unit_price: Decimal | None


@dataclass
class Document:
    number: str
    kind: str
    occurred_at: datetime
    from_id: int | None
    to_id: int | None
    supplier_id: int | None
    lines: list[Line]


class _Inventory:
    """Keep positive-stock products available for sampling in each warehouse."""

    def __init__(self, balances, warehouses, product_order):
        self.balances = balances
        self.available = {wh: [] for wh in warehouses}
        self.position = {}
        for (wh, product), qty in balances.items():
            if qty > 0 and wh in self.available and product in product_order:
                self.available[wh].append(product)
        for wh, items in self.available.items():
            # A database reload can return the same balances in a different order.
            items.sort(key=product_order.__getitem__)
            self.position.update(((wh, product), i) for i, product in enumerate(items))

    def move(self, wh, product, delta):
        key = (wh, product)
        previous = self.balances.get(key, 0)
        current = previous + delta
        self.balances[key] = current
        items = self.available[wh]
        if previous == 0:
            self.position[key] = len(items)
            items.append(product)
        elif current == 0:
            i = self.position.pop(key)
            last = items.pop()
            if i < len(items):
                items[i] = last
                self.position[(wh, last)] = i


def _price(rng, index, kind):
    if kind == "TRANSFER":
        return None
    base_cents = 1250 + (index * 7919) % 95000
    percent = rng.randint(94, 106) if kind == "RECEIPT" else rng.randint(112, 134)
    return Decimal((base_cents * percent + 50) // 100).scaleb(-2)


def generate_chunk(*, seed: int, batch: int, offset: int, count: int, total: int,
                   start: datetime, end: datetime, products: list[int],
                   warehouses: list[int], suppliers: list[int],
                   balances: dict[tuple[int, int], int]) -> list[Document]:
    """Emit exactly count movement lines, updating balances after every line.

    Offset and total are measured in lines. Supply the catalog IDs in business-key
    order and the stock at the start of this chunk to reproduce it on a retry.
    """
    if offset < 0 or count < 0 or offset + count > total:
        raise ValueError("chunk must fit within the requested movement count")
    if count == 0:
        return []
    if not products or not warehouses or not suppliers or end <= start:
        raise ValueError("a nonempty catalog and a positive time interval are required")

    rng = Random(f"{seed}/{batch}/{offset}")
    product_order = {product: i for i, product in enumerate(products)}
    warehouse_order = {wh: i for i, wh in enumerate(warehouses)}
    stock = _Inventory(balances, warehouses, product_order)
    span_us = (end - start) // timedelta(microseconds=1)
    stop = offset + count
    documents = []
    position = offset

    while position < stop:
        source = target = None
        newest = products[-1]
        if position == 0:
            kind, target, items = "RECEIPT", warehouses[0], [newest]
        elif position == 1 and len(warehouses) > 1 and balances.get((warehouses[0], newest), 0) > 0:
            kind, source, target, items = "TRANSFER", warehouses[0], warehouses[-1], [newest]
        elif position == 2 and balances.get((warehouses[-1], newest), 0) > 0:
            kind, source, items = "SHIPMENT", warehouses[-1], [newest]
        else:
            size = min(stop - position, rng.choice((1, 1, 1, 2, 2, 3, 4, 5)))
            activity = rng.randrange(100)
            stocked = [wh for wh in warehouses if stock.available[wh]]
            if activity < 34 or not stocked:
                kind, target = "RECEIPT", rng.choice(warehouses)
                items = rng.sample(products, min(size, len(products)))
            else:
                source = rng.choice(stocked)
                available = stock.available[source]
                items = rng.sample(available, min(size, len(available)))
                if activity >= 80 and len(warehouses) > 1:
                    kind = "TRANSFER"
                    step = rng.randrange(1, len(warehouses))
                    target = warehouses[(warehouse_order[source] + step) % len(warehouses)]
                else:
                    kind = "SHIPMENT"

        slot_start = span_us * position // total
        slot_end = span_us * (position + 1) // total
        time_us = slot_start + rng.randrange(max(1, slot_end - slot_start))
        doc = Document(
            number=f"WH-{batch:06d}-{position + 1:012d}",
            kind=kind, occurred_at=start + timedelta(microseconds=time_us),
            from_id=source, to_id=target,
            supplier_id=rng.choice(suppliers) if kind == "RECEIPT" else None,
            lines=[],
        )
        for product in items:
            if source is None:
                qty = rng.randint(10, 70)
            else:
                limit = 30 if kind == "TRANSFER" else 45
                qty = rng.randint(1, min(limit, balances[(source, product)]))
                stock.move(source, product, -qty)
            if target is not None:
                stock.move(target, product, qty)
            doc.lines.append(Line(product, qty, _price(rng, product_order[product], kind)))

        documents.append(doc)
        position += len(items)

    return documents
