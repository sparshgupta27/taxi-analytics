from pathlib import Path
from urllib.request import urlretrieve
import pyarrow.parquet as pq

url = (
    "https://d37ci6vzurychx.cloudfront.net/"
    "trip-data/yellow_tripdata_2024-01.parquet"
)

path = Path("data/raw/taxi.parquet")
path.parent.mkdir(parents=True, exist_ok=True)

if not path.exists():
    print("Downloading dataset...")
    urlretrieve(url, path)

file = pq.ParquetFile(path)

print("Total rows:", file.metadata.num_rows)
print("Columns:", file.schema_arrow.names)

batch = next(file.iter_batches(batch_size=5))
print(batch.to_pandas())