import os
import pandas as pd
from sklearn.datasets import make_blobs

os.makedirs("data", exist_ok=True)

print("Generating 1,100,000 objects with 10 features...")
X, _ = make_blobs(n_samples=1_100_000, n_features=10, centers=5, random_state=42)

df = pd.DataFrame(X, columns=[f'feature_{i}' for i in range(10)])
df['id'] = df.index

df.to_parquet("data/raw_data.parquet", index=False)
print("Raw data saved to data/raw_data.parquet")

control_df = df.head(10000)
control_df.to_parquet("data/control_set_raw.parquet", index=False)
print("Control set (10,000 objects) saved to data/control_set_raw.parquet")