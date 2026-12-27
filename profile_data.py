import pandas as pd

df = pd.read_parquet("data/raw/taxi.parquet")

print("\nDataset shape:")
print(df.shape)

print("\nData types:")
print(df.dtypes)

print("\nMissing values:")
print(df.isnull().sum())

print("\nNumerical statistics:")
print(df.describe())

print("\nPotential data quality issues:")
print("Negative distance:", (df["trip_distance"] < 0).sum())
print("Negative fare:", (df["fare_amount"] < 0).sum())

print("Invalid trip times:", (
    df["tpep_dropoff_datetime"] <= df["tpep_pickup_datetime"]
).sum())