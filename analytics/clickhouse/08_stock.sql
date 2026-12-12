SELECT {warehouse:UInt64} AS warehouse, {product:UInt64} AS product,
       {as_of:Date} AS requested_day,
       argMaxIf(closing_qty, day, day <= {as_of:Date}) AS on_date,
       maxOrNull(day) AS last_day, argMax(closing_qty, day) AS latest
FROM mart.daily_stock
WHERE warehouse_sk = {warehouse:UInt64} AND product_id = {product:UInt64}
