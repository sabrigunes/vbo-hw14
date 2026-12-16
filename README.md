# vbo-hw14

RustFS (`dataops-bronze/raw/dirty_store_transactions.csv`) → pandas ile temizleme (`spark_client`, SSHOperator) → PostgreSQL `traindb.public.clean_data_transactions` (full load).

- **CI:** Airflow, DAG'ları GitDagBundle ile bu reponun `main` dalından okur.
- **CD:** `dirty_store_pipeline` 2 dakikada bir main'deki commit'i kontrol eder; yeni commit varsa (merge) kodu `spark_client`'a kopyalar ve çalıştırır.
- **Akış:** `dev` dalında geliştir → PR → review → `main`'e merge.

| Dosya | Görev |
|---|---|
| `dags/dirty_store_pipeline.py` | Airflow DAG |
| `dataops_demo/upload_raw.py` | Ham CSV'yi RustFS'e yükler (yoksa) |
| `dataops_demo/clean_transactions.py` | Temizleme + Postgres'e yazma |

Temizlik: `STORE_LOCATION` ve `PRODUCT_ID` sonundaki çöp karakterler, `$` işaretli fiyatlar sayıya, tarih tipi, boş değerler ve tekrar eden satırlar (37.853 → 5.941 satır).
