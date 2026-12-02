import requests
import time
import boto3
from datetime import datetime, timedelta

S3_ENDPOINT = "http://minio:9000"
S3_ACCESS_KEY = "admin"
S3_SECRET_KEY = "hse2026minio"
BUCKET = "raw"
PREFIX = "korneva/wikipedia_pageviews_2020/ingestion_date=2026-09-18"

headers = {
    "User-Agent": "hw_1 project (mmkorneva_1@edu.hse.ru)"
}

s3 = boto3.client(
    's3',
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id=S3_ACCESS_KEY,
    aws_secret_access_key=S3_SECRET_KEY,
    region_name='us-east-1'
)

start_date = datetime(2020, 1, 1)

for i in range(120):
    current = start_date + timedelta(days=i)
    year = current.strftime("%Y")
    month = current.strftime("%m")
    day = current.strftime("%d")
    date_str = current.strftime("%Y%m%d")
    
    url = f"https://wikimedia.org/api/rest_v1/metrics/pageviews/top/en.wikipedia/all-access/{year}/{month}/{day}"
    
    try:
        response = requests.get(url, headers=headers, timeout=10)
        if response.status_code == 200:
            filename = f"pageviews_{date_str}.json"
            key = f"{PREFIX}/{filename}"
            
            # save to s3
            s3.put_object(Bucket=BUCKET, Key=key, Body=response.text)
            print(f"{current.strftime('%Y-%m-%d')}: Saved {filename} (HTTP 200)")
        else:
            print(f"{current.strftime('%Y-%m-%d')}: HTTP {response.status_code}")
    except Exception as e:
        print(f"{current.strftime('%Y-%m-%d')}: Error - {e}")
    
    time.sleep(0.5)

print("Done.")