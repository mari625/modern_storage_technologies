import pandas as pd
from decimal import Decimal, ROUND_HALF_UP
import psycopg2

sales = pd.read_csv('data/raw/sales.csv')
products = pd.read_csv('data/raw/products.csv')

sales['Quantity'] = sales['Quantity'].astype(int)
sales['Discount'] = sales['Discount'].astype(float)
sales['SalesDate'] = pd.to_datetime(sales['SalesDate'])

products['Price'] = products['Price'].astype(float)

products['Price'] = products['Price'].apply(
    lambda x: float(Decimal(str(x)).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP))
)

df = sales.merge(
    products[['ProductID', 'Class', 'Price']],
    on='ProductID',
    how='left',
)

def calc_revenue(row):
    if pd.isna(row['Price']) or pd.isna(row['Class']):
        return Decimal('0.00')
    
    raw_rev = row['Quantity'] * row['Price'] * (1 - row['Discount'])
    
    clean_rev = Decimal(f"{raw_rev:.5f}")
    
    return clean_rev.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)

df['revenue'] = df.apply(calc_revenue, axis=1)
df = df[df['Class'].notna()]

result = df.groupby('Class')['revenue'].sum().apply(lambda x: x.quantize(Decimal('0.01'))).sort_index().reset_index()
result.columns = ['product_class', 'revenue']
print("=== Revenue by Class ===")
print(result)

df['SalesDate'] = pd.to_datetime(df['SalesDate']).dt.date
result = df.groupby('SalesDate')['revenue'].sum().apply(lambda x: x.quantize(Decimal('0.01'))).reset_index()
result.columns = ['sales_date', 'revenue']
print('\n=== Revenue by Date ===')
print(result)

total = result['revenue'].sum().quantize(Decimal('0.01'))
print(f"\nTotal revenue: {total}")

conn = psycopg2.connect(host="127.0.0.1", port="5433", dbname="dwh", user="hse2026", password="hse2026")
with conn.cursor() as cur:
    cur.execute("SELECT sales_id, revenue FROM dbt_dev_candidate.fact_sale")
    db_rows = cur.fetchall()
conn.close()

db_df = pd.DataFrame(db_rows, columns=['sales_id', 'revenue_sql'])
pandas_df = df[['SalesID', 'revenue']].copy()
pandas_df.rename(columns={'SalesID': 'sales_id'}, inplace=True)

pandas_df['revenue_pandas'] = pandas_df['revenue'].astype(float)
db_df['revenue_sql'] = db_df['revenue_sql'].astype(float)

comp = pandas_df.merge(db_df, on='sales_id', how='outer')
comp['diff'] = (comp['revenue_sql'] - comp['revenue_pandas']).abs()

print("\n=== ТОП-5 РАСХОЖДЕНИЙ ===")
print(comp.sort_values(by='diff', ascending=False).head(5))