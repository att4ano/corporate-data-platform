from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal

from ..config import MOSCOW


ROLE_FIELDS = ("from_warehouse_id", "to_warehouse_id", "supplier_id")
DOCUMENT_ROLES = {
    "RECEIPT": ("to_warehouse_id", "supplier_id"),
    "SHIPMENT": ("from_warehouse_id",),
    "TRANSFER": ("from_warehouse_id", "to_warehouse_id"),
}
REVISION_PARENTS = {"products": ("product", "category"), "movements": ("document",)}
REVISION_ONLY = ("stock_balance", "stock_document", "product", "category")


def positive(value, limit=2**63):
    return type(value) is int and 0 < value < limit


def valid_price(value):
    if type(value) is int:
        return positive(value, 10**16)
    return (isinstance(value, Decimal) and value.is_finite()
            and 0 < value < 10**16 and value == round(value, 2))


def text(value):
    return isinstance(value, str) and bool(value.strip())


def nested(payload, field):
    value = payload.get(field)
    return value if isinstance(value, dict) else {}


def check_revisions(source, payload, version, errors):
    invalid = [] if positive(payload.get("change_id")) else ["change_id"]
    for field in REVISION_PARENTS.get(source, ()):
        if not positive(nested(payload, field).get("change_id")):
            invalid.append(f"{field}.change_id")
    if not invalid and not positive(version):
        invalid.append("version")
    if invalid:
        errors["INVALID_CHANGE_ID"] = "Ожидается положительный целый номер ревизии для " + ", ".join(invalid)


def timestamp(value):
    if isinstance(value, str):
        try:
            t = datetime.fromisoformat(value)
            if t.tzinfo and 1900 <= t.year <= 2299:
                return t
        except ValueError:
            pass
    return None


def check_operation(doc, price, errors):
    kind = doc.get("kind")
    if not isinstance(kind, str) or kind not in DOCUMENT_ROLES:
        errors["INVALID_KIND"] = "Вид документа должен быть RECEIPT, SHIPMENT или TRANSFER"
        return
    expected = DOCUMENT_ROLES[kind]
    violations = []
    for field in ROLE_FIELDS:
        if (doc.get(field) is not None) != (field in expected):
            violations.append(f"{field} {'обязателен' if field in expected else 'должен быть NULL'}")
    if violations:
        errors["INVALID_ROLES"] = f"{kind} — " + ", ".join(violations)
    if kind == "TRANSFER":
        if doc.get("from_warehouse_id") is not None and doc["from_warehouse_id"] == doc.get("to_warehouse_id"):
            errors["SAME_WAREHOUSE"] = "Источник и получатель перемещения совпадают"
        if price is not None:
            errors["INVALID_PRICE"] = "У перемещения цена должна отсутствовать"
    elif not valid_price(price):
        errors["INVALID_PRICE"] = "Нужна положительная конечная цена с точностью до копейки"


class Catalog:
    def __init__(self, db, batch_id=None):
        self.suppliers = set()
        self.warehouses = set()
        self.products = defaultdict(dict)
        for row in db.execute("""
            WITH replaced AS (
                SELECT source_table, source_id FROM stg.events
                WHERE batch_id=%s AND source_table <> 'movements'
                UNION
                SELECT source_table, source_id FROM quarantine.rejected_rows
                WHERE resolved_at IS NULL AND source_table <> 'movements' AND error_code <> 'DUPLICATE_ROW'
            )
            SELECT DISTINCT ON (r.source_table, r.source_id) r.source_table, r.source_id, r.reference_data
            FROM etl.delivery_receipts r WHERE r.source_table <> 'movements'
              AND NOT EXISTS (SELECT FROM replaced x WHERE (x.source_table,x.source_id)=(r.source_table,r.source_id))
            ORDER BY r.source_table, r.source_id, r.version DESC
        """, (batch_id,)):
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
        if not positive(key) or row["version"] is None or not row["source_modified_at"]:
            errors["MISSING_METADATA"] = "Нужны ключ, версия и время изменения источника"
        if row["duplicate"]:
            errors["DUPLICATE_ROW"] = "Повтор ключа и версии внутри партии"
        if not isinstance(p, dict):
            return {"INVALID_PAYLOAD": "Ожидается объект JSON"}, None

        check_revisions(source, p, row["version"], errors)
        if source in REVISION_ONLY:
            if not errors:
                raise ValueError(f"В служебную секцию попала корректная ревизия {source}")
            return errors, None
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
                errors["INVALID_CATEGORY"] = "Нужны согласованные ID категории, непустые код и название"
            start, end = timestamp(p.get("valid_from")), timestamp(p.get("valid_to"))
            if not start or (p.get("valid_to") is not None and (not end or start >= end)):
                errors["INVALID_INTERVAL"] = "Некорректный интервал версии товара"
        else:
            field = source.removesuffix("s")
            if p.get(field + "_id") != key or not text(p.get(field + "_code")):
                errors["INVALID_REFERENCE"] = f"Некорректный ключ или пустой {field}_code"
        if not errors:
            self.add(source, key, p)
        return errors, None

    def movement(self, line, key, errors):
        doc = nested(line, "document")
        if (line.get("line_id") != key or not positive(line.get("document_id"))
                or line.get("document_id") != doc.get("document_id") or not text(doc.get("document_no"))):
            errors["INVALID_DOCUMENT"] = "Нужны согласованные идентификаторы и непустой номер документа"
        if not positive(line.get("line_no"), 2**31):
            errors["INVALID_LINE_NO"] = "Номер позиции должен быть положительным целым числом"
        if not positive(line.get("qty"), 2**31):
            errors["INVALID_QTY"] = "Количество должно быть положительным целым числом"
        check_operation(doc, line.get("unit_price"), errors)
        for wh in (doc.get("from_warehouse_id"), doc.get("to_warehouse_id")):
            if wh is not None and (not positive(wh) or wh not in self.warehouses):
                errors["UNKNOWN_WAREHOUSE"] = "Указанный склад отсутствует среди проверенных складов"
        supplier = doc.get("supplier_id")
        if supplier is not None and (not positive(supplier) or supplier not in self.suppliers):
            errors["UNKNOWN_SUPPLIER"] = "Поставщик отсутствует среди проверенных поставщиков"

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
