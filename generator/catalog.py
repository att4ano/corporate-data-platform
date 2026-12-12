"""Populate warehouse reference data and roll product versions forward."""
from random import Random


# Category, product family. Different models of a family share one category.
FAMILIES = (
    ("Крепёж", "Болт"),
    ("Ручной инструмент", "Ключ гаечный"),
    ("Упаковка", "Коробка картонная"),
    ("Электрика", "Выключатель"),
    ("Сантехника", "Муфта соединительная"),
    ("Освещение", "Светильник"),
    ("Спецодежда", "Куртка рабочая"),
    ("Хозтовары", "Щётка"),
)


def prepare_catalog(cur, batch, seed, starts_at, revision):
    rng = Random(f"catalog/{seed}/{batch}")
    if batch == 0:
        cur.executemany(
            "INSERT INTO oltp.category (category_code, name, created_at, change_id) VALUES (%s, %s, %s, %s)",
            [(f"CAT-{i:02}", name, starts_at, revision) for i, (name, _) in enumerate(FAMILIES, 1)],
        )
        cur.executemany(
            "INSERT INTO oltp.warehouse (warehouse_code, name, created_at, change_id) VALUES (%s, %s, %s, %s)",
            [(f"WH-{i:02}", f"Склад {city}", starts_at, revision) for i, city in
             enumerate(("Москва", "Казань", "Самара", "Пермь"), 1)],
        )
        cur.executemany(
            "INSERT INTO oltp.supplier (supplier_code, name, created_at, change_id) VALUES (%s, %s, %s, %s)",
            [(f"SUP-{i:02}", f"Поставщик {i:02}", starts_at, revision) for i in range(1, 13)],
        )

    cur.execute("SELECT category_code, category_id FROM oltp.category")
    category_ids = dict(cur.fetchall())
    if batch:
        cur.execute("""
            SELECT v.product_id, v.category_id, v.name
            FROM oltp.product_version v JOIN oltp.product p USING (product_id)
            WHERE v.valid_to IS NULL AND p.sku LIKE %s AND v.valid_from < %s
            ORDER BY p.sku
        """, ("GEN-%", starts_at))
        current = cur.fetchall()
        # Switches and lights can be classified under either related category.
        electrical, lighting = category_ids["CAT-04"], category_ids["CAT-06"]
        alternate = {electrical: lighting, lighting: electrical}
        candidates = [row for row in current if row[1] in alternate]
        changes = []
        if candidates:
            selected = rng.choice(candidates)
            current.remove(selected)
            product_id, category_id, name = selected
            changes.append((product_id, alternate[category_id], name))
        changes.extend(rng.sample(current, min(4 - len(changes), len(current))))
        for product_id, category_id, name in changes:
            cur.execute("""
                UPDATE oltp.product_version SET valid_to = %s, change_id = %s, modified_at = clock_timestamp()
                WHERE product_id = %s AND valid_to IS NULL
            """, (starts_at, revision, product_id))
            new_name = f"{name.split(' · серия ')[0]} · серия {batch}"
            cur.execute("""
                INSERT INTO oltp.product_version (product_id, category_id, name, valid_from, created_at, change_id)
                VALUES (%s, %s, %s, %s, %s, %s)
            """, (product_id, category_id, new_name, starts_at, starts_at, revision))

    for i in range(160 if batch == 0 else 5):
        category = i % len(FAMILIES) if batch == 0 else rng.randrange(len(FAMILIES))
        sku = f"GEN-{batch:010d}-{i + 1:05d}"
        cur.execute("INSERT INTO oltp.product (sku, created_at, change_id) VALUES (%s, %s, %s) RETURNING product_id",
                    (sku, starts_at, revision))
        product_id = cur.fetchone()[0]
        cur.execute("""
            INSERT INTO oltp.product_version (product_id, category_id, name, valid_from, created_at, change_id)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (product_id, category_ids[f"CAT-{category + 1:02}"],
              f"{FAMILIES[category][1]} {batch}-{i + 1:03}", starts_at, starts_at, revision))
