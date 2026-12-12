"""Validate the original JSON before the publisher converts it to DWH values."""
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal

from ..config import MOSCOW


def positive(value):
    return type(value) is int and 0 < value < 2**63


def text(value):
    return isinstance(value, str) and bool(value.strip())


def nested(payload, field):
    value = payload.get(field)
    return value if isinstance(value, dict) else {}


def timestamp(value):
    if isinstance(value, str):
        try:
            t = datetime.fromisoformat(value)
            if t.tzinfo and 1900 <= t.year <= 2299:
                return t
        except ValueError:
            pass
    return None


class Catalog:
    def __init__(self, db):
        self.suppliers = set()
        self.warehouses = set()
        self.products = defaultdict(dict)
        # Receipts outlive staging. A closed SCD version replaces its previous
        # open interval, not the other versions of the same product.
        for row in db.execute("""
            SELECT DISTINCT ON (source_table, source_id) source_table, source_id, reference_data
            FROM etl.delivery_receipts WHERE source_table <> 'movements'
            ORDER BY source_table, source_id, version DESC
        """):
            self.add(row["source_table"], row["source_id"], row["reference_data"])

    def add(self, source, key, data):
        if source == "products":
            self.products[data["product_id"]][key] = (timestamp(data["valid_from"]), timestamp(data["valid_to"]))
        elif source == "suppliers":
            self.suppliers.add(key)
        elif source == "warehouses":
            self.warehouses.add(key)

    def validate(self, row):
        errors = {}
        source, key, p = row["source_table"], row["source_id"], row["payload"]
        if not positive(key) or not positive(row["version"]) or not row["source_modified_at"]:
            errors["MISSING_METADATA"] = "Нужны ключ, версия и время изменения источника"
        if row["duplicate"]:
            errors["DUPLICATE_ROW"] = "Повтор ключа и версии внутри партии"
        if not isinstance(p, dict):
            return {"INVALID_PAYLOAD": "Ожидается объект JSON"}, None

        if source == "movements":
            return errors, self.movement(p, key, errors)
        if not text(p.get("name")):
            errors["INVALID_NAME"] = "Отсутствует наименование"
        if source == "products":
            product, category = nested(p, "product"), nested(p, "category")
            if (not positive(p.get("product_id")) or p["product_id"] != product.get("product_id")
                    or not text(product.get("sku")) or p.get("product_version_id") != key):
                errors["INVALID_PRODUCT"] = "Некорректный товар, SKU или идентификатор версии"
            if (not positive(p.get("category_id")) or p["category_id"] != category.get("category_id")
                    or not text(category.get("category_code")) or not text(category.get("name"))):
                errors["INVALID_CATEGORY"] = "Некорректная категория товара"
            start, end = timestamp(p.get("valid_from")), timestamp(p.get("valid_to"))
            if not start or (p.get("valid_to") is not None and (not end or start >= end)):
                errors["INVALID_INTERVAL"] = "Некорректный интервал версии товара"
        else:
            field = source.removesuffix("s")
            if p.get(field + "_id") != key or not text(p.get(field + "_code")):
                errors["INVALID_REFERENCE"] = "Некорректный ключ или код справочника"
        if not errors:
            self.add(source, key, p)
        return errors, None

    def movement(self, line, key, errors):
        doc = nested(line, "document")
        if (line.get("line_id") != key or not positive(line.get("document_id"))
                or line.get("document_id") != doc.get("document_id") or not text(doc.get("document_no"))
                or not positive(line.get("line_no")) or line["line_no"] >= 2**32):
            errors["INVALID_DOCUMENT"] = "Нужны идентификаторы, номер документа и номер строки"
        qty = line.get("qty")
        if not positive(qty) or qty >= 2**31:
            errors["INVALID_QTY"] = "Количество должно быть положительным целым числом"
        kind, price = doc.get("kind"), line.get("unit_price")
        if kind == "TRANSFER":
            if price is not None:
                errors["INVALID_PRICE"] = "У перемещения цена должна отсутствовать"
        elif (type(price) not in (int, Decimal) or not 0 < price < 10**16 or price != round(price, 2)):
            errors["INVALID_PRICE"] = "Нужна положительная цена с точностью до копейки"

        src, dst, supplier = doc.get("from_warehouse_id"), doc.get("to_warehouse_id"), doc.get("supplier_id")
        if kind not in ("RECEIPT", "SHIPMENT", "TRANSFER"):
            errors["INVALID_KIND"] = "Неизвестный вид документа"
        if (src is None) != (kind == "RECEIPT") or (dst is None) != (kind == "SHIPMENT"):
            errors["INVALID_ROLES"] = "Складские стороны не соответствуют виду документа"
        if kind == "TRANSFER" and src is not None and src == dst:
            errors["SAME_WAREHOUSE"] = "Источник и получатель перемещения совпадают"
        for wh in (src, dst):
            if wh is not None and (not positive(wh) or wh not in self.warehouses):
                errors["UNKNOWN_WAREHOUSE"] = "Указанный склад не найден"
        if ((supplier is not None) != (kind == "RECEIPT")
                or supplier is not None and (not positive(supplier) or supplier not in self.suppliers)):
            errors["UNKNOWN_SUPPLIER"] = "Поставщик нужен только для поступления и должен существовать"

        occurred = timestamp(doc.get("occurred_at"))
        if not occurred or not date(1970, 1, 1) <= occurred.astimezone(MOSCOW).date() <= date(2149, 6, 6):
            errors["INVALID_DATE"] = "Дата движения вне календаря DWH"
            return None
        product = line.get("product_id")
        versions = self.products.get(product, {}) if positive(product) else {}
        matches = [sk for sk, (start, end) in versions.items()
                   if start <= occurred and (end is None or occurred < end)]
        if len(matches) != 1:
            errors["UNKNOWN_PRODUCT"] = "На дату движения нужна ровно одна версия товара"
            return None
        return matches[0]
