## Лабораторная работа №14

- ФИО: Терехов Вадим Денисович
- Группа: 220032-11
- Вариант: 24
- Номер лабораторной: 14
- Уровень сложности: Средний

# Конвейер обработки финансовых транзакций (Go + Python)

Проект демонстрирует построение ETL/ELT-конвейера для сбора, очистки, анализа и визуализации данных о финансовых транзакциях.  
**Стек:**  
- **Go** – высокопроизводительный сборщик (симуляция потоковых транзакций, горутины, каналы, пакетная запись).  
- **Python** – очистка, трансформация (Polars), аналитические SQL-запросы (DuckDB) и визуализация (Plotly).  

## Архитектура конвейера
[ Генераторы транзакций (Go) ]
│
▼
JSON Lines (.json) ← буферизация, пакетная запись, graceful shutdown
│
▼
[ Очистка и валидация (Polars) ] ← удаление дубликатов, обработка пропусков, приведение типов
│
▼
Parquet (transactions_clean.parquet)
│
├──► [ Анализ SQL (DuckDB) ] ← фильтрация, группировка, сортировка
│
└──► [ Визуализация (Plotly) ] ← временные ряды, гистограммы, круговые диаграммы


## Инструкции по запуску

### 1. Сборщик на Go
```bash
go run task3/main.go
```
При запуске генерируются случайные транзакции в файл transactions.json.
Параметры (число генераторов, размер пакета, интервал сброса) настраиваются в константах main.go.
Остановка: Ctrl+C – корректное завершение с дописыванием буфера.

2. Установка Python-зависимостей
```bash
pip install polars duckdb plotly kaleido
```
kaleido нужен для сохранения графиков в PNG (опционально).

3. Очистка и сохранение в Parquet
```bash
python task5/validate_data.py        # очистка, сохранение transactions_clean.json
```
Если нужен только экспорт уже очищенных данных в Parquet:

```bash
python task7/to_parquet.py
```
4. Агрегационный анализ и SQL-запросы
```bash
python task6/analysis.py       # группировка по типам (Polars)
python task8/comparsion.py  # сравнение DuckDB и Polars с замером времени
```
5. Визуализация
```bash
python task9/visualization.py
```
Графики откроются в браузере (HTML) и сохранятся как PNG.

Примеры запросов
DuckDB SQL (к Parquet-файлу напрямую)
```sql
SELECT 
    type,
    COUNT(*) AS count,
    SUM(amount) AS total_amount,
    AVG(amount) AS avg_amount,
    MIN(amount) AS min_amount,
    MAX(amount) AS max_amount
FROM 'transactions_clean.parquet'
WHERE amount > 10.0
GROUP BY type
ORDER BY total_amount DESC;
Эквивалентный запрос в Polars
python
df.filter(pl.col("amount") > 10.0) \
  .group_by("type") \
  .agg([
      pl.col("amount").count().alias("count"),
      pl.col("amount").sum().alias("total_amount"),
      pl.col("amount").mean().alias("avg_amount"),
      pl.col("amount").min().alias("min_amount"),
      pl.col("amount").max().alias("max_amount"),
  ]) \
  .sort("total_amount", descending=True)
```

## Примечания
Производительность: Go-сборщик использует горутины, каналы и пакетную запись, обеспечивая высокую пропускную способность (тысячи транзакций в секунду).

Graceful shutdown: при остановке сборщика все накопленные данные записываются в файл, потери исключены.

Форматы данных: JSON Lines → Parquet (сжатие Snappy) для эффективного анализа.

Сравнение DuckDB vs Polars: оба инструмента отлично подходят для OLAP; DuckDB удобен для ad-hoc SQL, Polars – для программной обработки.

Зависимости: все библиотеки Python кроссплатформенны; Go-сборщик компилируется под любую ОС.