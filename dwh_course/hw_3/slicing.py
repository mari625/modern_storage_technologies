"""
Создание среза Grocery Sales.
- Факт sales.csv: 7 дней марта 2018, только нужные колонки.
- Измерения: копируются целиком.
"""

import hashlib
from pathlib import Path

import pandas as pd

SOURCE_DIR = Path("data/source")
SLICE_DIR = Path("data/raw")
SLICE_DIR.mkdir(parents=True, exist_ok=True)


sales = pd.read_csv(SOURCE_DIR / "sales.csv", parse_dates=["SalesDate"])

mask = (sales["SalesDate"] >= "2018-03-01") & (sales["SalesDate"] < "2018-03-08")
slice_df = sales[mask].sample(n=300000, random_state=42).copy()

new_columns = [
    "SalesID",
    "CustomerID",
    "ProductID",
    "SalesPersonID",
    "SalesDate",
    "Quantity",
    "Discount",
    "TotalPrice",
]
slice_df = slice_df[new_columns]

slice_df.to_csv(SLICE_DIR / "sales.csv", index=False)


print("\n--- Sales slice ---")
print(f"Rows:             {len(slice_df)}")
print(f"Date range:       {slice_df['SalesDate'].min().date()} → {slice_df['SalesDate'].max().date()}")
print(f"Unique dates:     {slice_df['SalesDate'].dt.date.nunique()}")
print(f"Unique customers: {slice_df['CustomerID'].nunique()}")
print(f"Unique products:  {slice_df['ProductID'].nunique()}")
print(f"Unique employees: {slice_df['SalesPersonID'].nunique()}")
print(f"Total quantity:   {slice_df['Quantity'].sum()}")
print(f"Avg discount:     {slice_df['Discount'].mean():.4f}")
print(f"Discount min/max: {slice_df['Discount'].min()} / {slice_df['Discount'].max()}")


print("\n--- Orphaned FK check ---")
customers = pd.read_csv(SLICE_DIR / "customers.csv")
products = pd.read_csv(SLICE_DIR / "products.csv")
employees = pd.read_csv(SLICE_DIR / "employees.csv")

print(f"Orphan customers: {(~slice_df['CustomerID'].isin(customers['CustomerID'])).sum()}")
print(f"Orphan products:  {(~slice_df['ProductID'].isin(products['ProductID'])).sum()}")
print(f"Orphan employees: {(~slice_df['SalesPersonID'].isin(employees['EmployeeID'])).sum()}")


def md5(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            h.update(chunk)
    return h.hexdigest()

print("\n--- MD5 ---")
print(f"sales.csv: {md5(SLICE_DIR / 'sales.csv')}")