"""prepare_csv.py — чтение JSON из S3 и сборка табличного CSV."""
import json
import boto3
import pandas as pd
import io
from datetime import datetime, timedelta

S3_ENDPOINT = "http://minio:9000"
S3_ACCESS_KEY = "admin"
S3_SECRET_KEY = "hse2026minio"
BUCKET = "raw"
PREFIX = "korneva/wikipedia_pageviews_2020/ingestion_date=2026-09-18"
OUTPUT_CSV = "pageviews_2020_120days.csv"

s3 = boto3.client(
    's3',
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id=S3_ACCESS_KEY,
    aws_secret_access_key=S3_SECRET_KEY,
    region_name='us-east-1'
)

response = s3.list_objects_v2(Bucket=BUCKET, Prefix=PREFIX)
files = [obj['Key'] for obj in response.get('Contents', []) if obj['Key'].endswith('.json')]

all_days = []
for key in sorted(files):
    obj = s3.get_object(Bucket=BUCKET, Key=key)
    data = json.loads(obj['Body'].read().decode('utf-8'))
    
    filename = key.split('/')[-1]
    date_str = filename.replace("pageviews_", "").replace(".json", "")
    formatted_date = f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:8]}"
    
    articles = data['items'][0]['articles']
    for rank, art in enumerate(articles, 1):
        all_days.append({
            'date': formatted_date,
            'article': art['article'],
            'views': art['views'],
            'rank': art.get('rank', rank)
        })
    print(f"{formatted_date}: processed {len(articles)} rows")

df = pd.DataFrame(all_days)
df.to_csv(OUTPUT_CSV, index=False)
print(f"\nTotal rows: {len(df)}")
print(f"Saved to {OUTPUT_CSV}")