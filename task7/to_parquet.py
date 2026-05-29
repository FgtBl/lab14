import polars as pl

# -------------------------------
# 1. Загрузка исходных данных с парсингом времени
# -------------------------------
file_path = "transactions.json"

# Читаем JSON Lines, но timestamp сначала будет строкой
df = pl.read_ndjson(file_path)

# Преобразуем timestamp из строки ISO8601 в datetime
# Для Polars < 0.20 используем str.strptime, для новых — можно просто cast(pl.Datetime)
# Здесь универсальный способ через strptime
try:
    df = df.with_columns(
        pl.col("timestamp").str.strptime(pl.Datetime, format="%Y-%m-%dT%H:%M:%S%.f%:z", strict=False)
    )
except Exception:
    # Если не получилось из-за временной зоны, пробуем без указания формата
    df = df.with_columns(pl.col("timestamp").str.strptime(pl.Datetime))

print("Исходные данные загружены и временная метка преобразована.")
print(f"  Строк: {df.height}, столбцов: {df.width}")
print(f"  Типы столбцов:\n{df.schema}")
print(f"  Пример данных:\n{df.head(3)}\n")

# -------------------------------
# 2. Удаление дубликатов (по полю id)
# -------------------------------
initial_rows = df.height

# Поиск дубликатов через группировку (работает в любой версии)
dup_counts = (
    df.group_by("id")
    .agg(pl.len().alias("count"))
    .filter(pl.col("count") > 1)
)
duplicate_count = dup_counts.height
print(f"Найдено дубликатов по полю 'id': {duplicate_count}")

if duplicate_count > 0:
    # Выводим несколько дублирующихся id для аудита
    dup_ids = dup_counts.select("id").head(5)
    print(f"  Примеры дублирующихся ID: {dup_ids.to_series().to_list()}")
    # Удаляем дубликаты, оставляя первое вхождение
    df = df.unique(subset=["id"], keep="first")
    print(f"  Дубликаты удалены. Удалено строк: {initial_rows - df.height}")
else:
    print("  Дубликаты отсутствуют.")

# Дополнительная проверка полных дубликатов (без subset)
full_dups = df.is_duplicated().sum()
print(f"Полных дубликатов (по всем столбцам): {full_dups}\n")

# -------------------------------
# 3. Обработка пропущенных значений
# -------------------------------
print("Анализ пропущенных значений (null)...")
null_counts = df.null_count()
for col in df.columns:
    cnt = null_counts[col][0]
    print(f"  {col}: {cnt} пропусков")

# При необходимости демонстрации обработки пропусков можно добавить искусственные пропуски
# Если реальных пропусков нет, выведем сообщение
if df.null_count().sum_horizontal().sum() == 0:
    print("\nПропуски в данных отсутствуют. Логика обработки не требуется.")
else:
    print("\nОбработка пропусков...")
    # amount: заполнение медианой
    median_amount = df["amount"].median()
    if df["amount"].null_count() > 0:
        df = df.with_columns(pl.col("amount").fill_null(median_amount))
        print(f"  amount: заполнено медианой ({median_amount:.2f})")
    # status: значение по умолчанию
    df = df.with_columns(pl.col("status").fill_null("unknown"))
    print("  status: пропуски заменены на 'unknown'")
    # timestamp: удаление строк с null
    before = df.height
    df = df.drop_nulls(subset=["timestamp"])
    print(f"  timestamp: удалено строк: {before - df.height}")
    # Остальные строковые — "N/A"
    for col in ["currency", "type"]:
        if df[col].null_count() > 0:
            df = df.with_columns(pl.col(col).fill_null("N/A"))
            print(f"  {col}: пропуски заменены на 'N/A'")

# -------------------------------
# 4. Приведение типов данных
# -------------------------------
print("\nПриведение типов данных...")
# Убедимся, что timestamp — datetime[ns]
df = df.with_columns(pl.col("timestamp").cast(pl.Datetime("ns")))
# amount — Float64 (уже f64, но для надёжности)
df = df.with_columns(pl.col("amount").cast(pl.Float64))
# Категориальные колонки для экономии памяти
cat_cols = ["currency", "type", "status"]
for col in cat_cols:
    df = df.with_columns(pl.col(col).cast(pl.Categorical))
print("Типы после приведения:")
print(df.schema)

# -------------------------------
# 5. Финальная проверка
# -------------------------------
print("\nИтоговые данные:")
print(f"  Строк: {df.height}, столбцов: {df.width}")
print(f"  Пропусков осталось: {df.null_count().sum_horizontal().sum()}")
print(f"  Пример:\n{df.head(5)}")

# -------------------------------
# 6. Сохранение в Parquet
# -------------------------------
output_path = "transactions_clean.parquet"
df.write_parquet(output_path, compression="snappy")
print(f"\nОчищенные данные сохранены в '{output_path}'")