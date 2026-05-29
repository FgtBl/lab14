import polars as pl
import plotly.express as px
import plotly.graph_objects as go
from pathlib import Path

# ------------------------------
# 1. Загрузка данных
# ------------------------------
data_path = Path("transactions_clean.parquet")
if not data_path.exists():
    raise FileNotFoundError("Сначала выполните очистку и сохраните Parquet (задание 7)")

df = pl.read_parquet(data_path)

# Для удобства переведём timestamp в объект datetime (уже есть)
# Убедимся, что тип Datetime
print(f"Данные загружены: {df.height} строк, столбцы: {df.columns}")

# ------------------------------
# 2. Временной ряд: сумма транзакций по минутам
# ------------------------------
# Округляем timestamp до начала минуты
df_ts = df.with_columns(pl.col("timestamp").dt.truncate("1m").alias("minute"))
ts_agg = (
    df_ts.group_by("minute")
    .agg(pl.col("amount").sum().alias("total_amount"))
    .sort("minute")
)

# Построение графика
fig_ts = px.line(
    ts_agg.to_pandas(),  # для Plotly удобно через pandas, но можно и напрямую через словарь
    x="minute",
    y="total_amount",
    title="Динамика суммы транзакций по минутам",
    labels={"minute": "Время", "total_amount": "Сумма (у.е.)"},
    markers=True,
)
fig_ts.update_layout(template="plotly_white")
fig_ts.write_html("timeseries_sum.html")
fig_ts.write_image("timeseries_sum.png")
print("Временной ряд сохранён: timeseries_sum.html / timeseries_sum.png")

# ------------------------------
# 3. Гистограмма распределения суммы транзакций
# ------------------------------
fig_hist = px.histogram(
    df.to_pandas(),
    x="amount",
    nbins=50,
    title="Распределение суммы транзакций",
    labels={"amount": "Сумма транзакции (у.е.)"},
    marginal="box",  # добавляем ящик с усами сверху
)
fig_hist.update_layout(template="plotly_white")
fig_hist.write_html("histogram_amount.html")
fig_hist.write_image("histogram_amount.png")
print("Гистограмма сохранена: histogram_amount.html / histogram_amount.png")

# ------------------------------
# 4. Круговая диаграмма распределения типов транзакций
# ------------------------------
type_counts = df.group_by("type").agg(pl.len().alias("count"))
fig_pie = px.pie(
    type_counts.to_pandas(),
    names="type",
    values="count",
    title="Распределение типов транзакций",
    color="type",
)
fig_pie.update_traces(textposition='inside', textinfo='percent+label')
fig_pie.update_layout(template="plotly_white")
fig_pie.write_html("pie_type.html")
fig_pie.write_image("pie_type.png")
print("Круговая диаграмма сохранена: pie_type.html / pie_type.png")