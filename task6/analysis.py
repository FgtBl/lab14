import polars as pl
from pathlib import Path

# ---------- Загрузка данных ----------
clean_file = Path("transactions_clean.parquet")
if clean_file.exists():
    df = pl.read_parquet("transactions_clean.parquet")
    print("Данные загружены из transactions_clean.parquet")
else:
    print("Данные загружены из transactions_clean.json")
    df = pl.read_ndjson("transactions_clean.json")
    if df.schema["timestamp"] == pl.Utf8:
        df = df.with_columns(pl.col("timestamp").str.strptime(pl.Datetime))
    df = df.with_columns(pl.col("amount").cast(pl.Float64))
    df = df.unique(subset=["id"], keep="first")

# ---------- Агрегация ----------
agg_exprs = [
    pl.col("amount").count().alias("count"),
    pl.col("amount").sum().alias("total_amount"),
    pl.col("amount").mean().alias("avg_amount"),
    pl.col("amount").min().alias("min_amount"),
    pl.col("amount").max().alias("max_amount"),
]

agg_df = df.group_by("type").agg(agg_exprs).sort("type")
agg_df = agg_df.with_columns(
    pl.col("avg_amount").round(2),
    pl.col("total_amount").round(2)
)

# ---------- Вывод результата ----------
print("\nАгрегационный анализ по типам транзакций:")
print("==========================================")
# Стандартный вывод Polars (уже красивый и выровненный)
print(agg_df)

# Дополнительно: сохраняем в CSV с выравниванием для отчёта
agg_df.write_csv("aggregation_by_type.csv", include_header=True)
print("\nРезультат также сохранён в 'aggregation_by_type.csv'")