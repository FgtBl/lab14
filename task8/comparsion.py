import time
import duckdb
import polars as pl

# ------------------------------------------------------------
# 1. DuckDB: SQL-запрос с фильтрацией, группировкой и сортировкой
# ------------------------------------------------------------
print("=== DuckDB SQL-запрос ===")

start_duck = time.perf_counter()

# Подключаемся к DuckDB в памяти
con = duckdb.connect()

query = """
SELECT 
    type,
    COUNT(*) AS count,
    SUM(amount) AS total_amount,
    AVG(amount) AS avg_amount,
    MIN(amount) AS min_amount,
    MAX(amount) AS max_amount
FROM 'transactions_clean.parquet'
WHERE amount > 10.0                 -- фильтрация
GROUP BY type
ORDER BY total_amount DESC          -- сортировка
"""

# Выполняем запрос и сразу получаем Polars DataFrame
result_duck = con.sql(query).pl()

end_duck = time.perf_counter()
time_duck = end_duck - start_duck

print(result_duck)
print(f"\nВремя DuckDB: {time_duck:.6f} секунд")

# ------------------------------------------------------------
# 2. Polars: эквивалентный анализ
# ------------------------------------------------------------
print("\n=== Polars (тот же запрос) ===")

start_polars = time.perf_counter()

df = pl.read_parquet("transactions_clean.parquet")

result_polars = (
    df.filter(pl.col("amount") > 10.0)
    .group_by("type")
    .agg([
        pl.col("amount").count().alias("count"),
        pl.col("amount").sum().alias("total_amount"),
        pl.col("amount").mean().alias("avg_amount"),
        pl.col("amount").min().alias("min_amount"),
        pl.col("amount").max().alias("max_amount"),
    ])
    .sort("total_amount", descending=True)
)

end_polars = time.perf_counter()
time_polars = end_polars - start_polars

print(result_polars)
print(f"\nВремя Polars: {time_polars:.6f} секунд")

# ------------------------------------------------------------
# 3. Сравнение производительности
# ------------------------------------------------------------
print("\n=== Сравнение производительности ===")
print(f"DuckDB : {time_duck:.6f} с")
print(f"Polars : {time_polars:.6f} с")
if time_duck > 0 and time_polars > 0:
    if time_polars < time_duck:
        print(f"Polars быстрее в {time_duck / time_polars:.2f} раз(а)")
    else:
        print(f"DuckDB быстрее в {time_polars / time_duck:.2f} раз(а)")