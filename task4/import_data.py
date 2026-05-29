import polars as pl

def main():
    # Путь к файлу с транзакциями (формат NDJSON — по одному объекту на строку)
    file_path = "transactions.json"

    # Чтение данных: Polars автоматически определит типы и структуру
    # Если файл очень большой, можно использовать scan_ndjson для ленивой загрузки,
    # но для исследовательского анализа подойдёт и eager-вариант.
    df = pl.read_ndjson(file_path)

    # 1. Первые 5 строк
    print("=" * 50)
    print("Первые 5 строк данных")
    print("=" * 50)
    print(df.head(5))

    # 2. Базовая информация
    print("\n" + "=" * 50)
    print("Базовая информация о данных")
    print("=" * 50)
    print(f"Количество строк: {df.height}")
    print(f"Количество столбцов: {df.width}")

    # Типы данных всех столбцов
    print("\nТипы данных столбцов (схема):")
    for col, dtype in zip(df.columns, df.dtypes):
        print(f"  {col}: {dtype}")

    # Количество пропущенных значений
    print("\nКоличество пропусков (null) в каждом столбце:")
    null_counts = df.null_count()
    # null_count() возвращает DataFrame с одной строкой, извлекаем значения
    for col in df.columns:
        cnt = null_counts[col][0]
        print(f"  {col}: {cnt}")

    # Дополнительно: пример использования памяти
    print(f"\nПримерное использование памяти: {df.estimated_size('mb'):.2f} MB")

    # Если есть числовые столбцы, выведем сводную статистику
    if "amount" in df.columns:
        print("\nОписательная статистика по столбцу 'amount':")
        print(df["amount"].describe())

if __name__ == "__main__":
    main()