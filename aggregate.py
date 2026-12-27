import pandas as pd

df = pd.read_parquet(
    "data/processed/taxi_clean.parquet"
)

daily = df.groupby("pickup_date").agg(
    total_trips=("fare_amount", "size"),
    total_charges=("total_amount", "sum"),
    avg_fare=("fare_amount", "mean"),
    avg_distance=("trip_distance", "mean"),
    avg_duration=("trip_duration_minutes", "mean")
).reset_index()

daily = daily.round(2)

print(daily.to_string(index=False))

daily.to_parquet(
    "data/processed/daily_metrics.parquet",
    index=False
)

daily.to_csv(
    "data/processed/daily_metrics.csv",
    index=False
)

print("Aggregation completed!")