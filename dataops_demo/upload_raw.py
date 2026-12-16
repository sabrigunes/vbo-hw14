"""Ham CSV'yi RustFS'e yükler: dataops-bronze/raw/dirty_store_transactions.csv (varsa atlar)."""
import os
import urllib.request

import boto3
from botocore.exceptions import ClientError

URL = "https://raw.githubusercontent.com/erkansirin78/datasets/refs/heads/master/dirty_store_transactions.csv"
BUCKET = os.getenv("S3_BUCKET", "dataops-bronze")
KEY = os.getenv("S3_OBJECT", "raw/dirty_store_transactions.csv")

s3 = boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://rustfs:9000"),
                  aws_access_key_id=os.getenv("S3_ACCESS_KEY", "dataops"),
                  aws_secret_access_key=os.getenv("S3_SECRET_KEY", "Ankara06"))

try:
    s3.head_bucket(Bucket=BUCKET)
except ClientError:
    s3.create_bucket(Bucket=BUCKET)

try:
    s3.head_object(Bucket=BUCKET, Key=KEY)
    print(f"s3://{BUCKET}/{KEY} zaten var, atlandı")
except ClientError:
    data = urllib.request.urlopen(URL).read()
    s3.put_object(Bucket=BUCKET, Key=KEY, Body=data)
    print(f"s3://{BUCKET}/{KEY} yüklendi ({len(data)} byte)")
