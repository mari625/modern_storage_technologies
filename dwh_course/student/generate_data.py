import requests
import pandas as pd
from datetime import datetime, timedelta
import time

headers = {
    "User-Agent": "hw_1 project (mmkorneva_1@edu.hse.ru)"
}

all_days = []
start_date = datetime(2020, 1, 1)

for i in range(120):
    current = start_date + timedelta(days=i)
    year = current.strftime("%Y")
    month = current.strftime("%m")
    day = current.strftime("%d")
    
    url = f"https://wikimedia.org/api/rest_v1/metrics/pageviews/top/en.wikipedia/all-access/{year}/{month}/{day}"
    
    try:
        response = requests.get(url, headers=headers, timeout=10)
        if response.status_code == 200:
            data = response.json()
            articles = data['items'][0]['articles']
            for rank, art in enumerate(articles, 1):
                all_days.append({
                    'date': current.strftime('%Y-%m-%d'),
                    'article': art['article'],
                    'views': art['views'],
                    'rank': art.get('rank', rank)
                })
            print(f"{current.strftime('%Y-%m-%d')}: OK ({len(articles)} rows)")
        else:
            print(f"{current.strftime('%Y-%m-%d')}: HTTP {response.status_code}")
    except Exception as e:
        print(f"{current.strftime('%Y-%m-%d')}: Error - {e}")
    
    time.sleep(0.5)

df = pd.DataFrame(all_days)
print(f"\nTotal rows: {len(df)}")
df.to_csv('../pageviews_2020_120days_from_1st_jan.csv', index=False)