import pandas as pd
from pathlib import Path

df = pd.read_parquet("data/raw/taxi.parquet")

print("Original records:", len(df))

# Validate data
issues = pd.DataFrame({
    "invalid_date": ~df["tpep_pickup_datetime"].between(
        "2024-01-01", "2024-02-01", inclusive="left"
    ),
    "invalid_time": (
        df["tpep_dropoff_datetime"] <= df["tpep_pickup_datetime"]
    ),
    "negative_fare": df["fare_amount"] < 0,
    "negative_distance": df["trip_distance"] < 0
})

excluded = issues.any(axis=1)

# Separate records
clean = df.loc[~excluded].copy()
review = df.loc[excluded].join(issues.loc[excluded])

# Create new columns
clean["trip_duration_minutes"] = (
    clean["tpep_dropoff_datetime"] -
    clean["tpep_pickup_datetime"]
).dt.total_seconds() / 60

clean["pickup_date"] = (
    clean["tpep_pickup_datetime"].dt.date
)

# Save processed data
Path("data/processed").mkdir(
    parents=True, exist_ok=True
)

clean.to_parquet(
    "data/processed/taxi_clean.parquet", index=False
)

review.to_parquet(
    "data/processed/taxi_review.parquet", index=False
)

print("Clean records:", len(clean))
print("Excluded records:", len(review))
print("Issues by category:")
print(issues.sum())