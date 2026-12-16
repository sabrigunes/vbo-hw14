"""dirty_store_transactions.csv -> temizle -> traindb.public.clean_data_transactions (full load)."""
import io
import os

import boto3
import pandas as pd
from sqlalchemy import create_engine

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://rustfs:9000")
S3_KEY = os.getenv("S3_ACCESS_KEY", "dataops")
S3_SECRET = os.getenv("S3_SECRET_KEY", "Ankara06")
BUCKET = os.getenv("S3_BUCKET", "dataops-bronze")
OBJECT_KEY = os.getenv("S3_OBJECT", "raw/dirty_store_transactions.csv")
PG_URL = os.getenv("PG_URL", "postgresql+psycopg2://train:Ankara06@postgres:5432/traindb")
TABLE = "clean_data_transactions"
MONEY_COLS = ["MRP", "CP", "DISCOUNT", "SP"]


def extract() -> pd.DataFrame:
    s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT,
                      aws_access_key_id=S3_KEY, aws_secret_access_key=S3_SECRET)
    body = s3.get_object(Bucket=BUCKET, Key=OBJECT_KEY)["Body"].read()
    return pd.read_csv(io.BytesIO(body), dtype=str)


def transform(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for c in df.columns:
        df[c] = df[c].str.strip()
    # "New York(" / "Washington*" -> sadece harf ve boşluk kalsın
    df["STORE_LOCATION"] = df["STORE_LOCATION"].str.replace(r"[^A-Za-z ]", "", regex=True).str.strip()
    # "52503356^" -> sadece harf/rakam
    df["PRODUCT_ID"] = df["PRODUCT_ID"].str.replace(r"[^0-9A-Za-z]", "", regex=True)
    for c in MONEY_COLS:  # "$31" -> 31.0
        df[c] = pd.to_numeric(df[c].str.replace(r"[^0-9.]", "", regex=True), errors="coerce")
    df["Date"] = pd.to_datetime(df["Date"], errors="coerce").dt.date
    df = df.replace("", pd.NA).dropna()
    df = df.drop_duplicates()
    df.columns = [c.lower() for c in df.columns]
    return df


def load(df: pd.DataFrame) -> None:
    engine = create_engine(PG_URL)
    df.to_sql(TABLE, engine, schema="public", if_exists="replace", index=False)


if __name__ == "__main__":
    raw = extract()
    clean = transform(raw)
    print(f"raw={len(raw)} clean={len(clean)}")
    print(clean["store_location"].value_counts().to_string())
    load(clean)
    print(f"public.{TABLE} yazıldı")
