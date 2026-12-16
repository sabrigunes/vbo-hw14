# vbo-hw14 — DataOps: dirty_store_transactions pipeline

VBO Data Engineer Bootcamp, 14. hafta ödevi.

```text
GitHub (dev → PR → main)
        │  GitDagBundle (her 30 sn main'i okur)          CI
        ▼
Airflow 3.4 ── dirty_store_pipeline (2 dk'da bir, yeni commit yoksa atlar)   CD
        │  scp + SSHOperator
        ▼
spark_client ── pandas ── RustFS  s3://dataops-bronze/raw/dirty_store_transactions.csv
        │
        ▼
PostgreSQL  traindb.public.clean_data_transactions  (full load)
```

## Repo yapısı
| Dosya | Görev |
|---|---|
| `dags/dirty_store_pipeline.py` | Airflow DAG |
| `dataops_demo/upload_raw.py` | Ham CSV'yi RustFS'e yükler (bucket/obje yoksa) |
| `dataops_demo/clean_transactions.py` | Temizleme + Postgres'e yazma |
| `dataops_demo/requirements.txt` | spark_client'ta kurulan paketler |

## CI/CD akışı
1. Geliştirme `dev` dalında yapılır, `main`'e **Pull Request** ile merge edilir.
2. **CI:** Airflow DAG dosyalarını elle kopyalanmadan, `GitDagBundle` ile doğrudan `main` dalından okur (`tracking_ref: main`, `subdir: dags`).
3. **CD:** `dirty_store_pipeline` 2 dakikada bir çalışır. İlk görev `check_new_commit`, bundle'daki commit hash'ini Airflow Variable'daki son çalıştırılan hash ile karşılaştırır:
   - aynıysa çalışma atlanır (short circuit),
   - farklıysa (yani `main`'e merge olduysa) pipeline çalışır. Elle tetiklenen çalışmalar her zaman çalışır.
4. Uygulama kodu (`dataops_demo/`) repodan `scp` ile `spark_client`'a taşınır ve `SSHOperator` ile orada çalıştırılır; container'lara elle kod kopyalanmaz.

## DAG görevleri
`check_new_commit → deploy_app → install_deps → ensure_raw_data → clean_and_load → save_version`

## Temizlik kuralları
| Sorun | Örnek | Çözüm |
|---|---|---|
| Şehir adında çöp karakter | `New York(`, `Washington*` | Harf ve boşluk dışındakiler silindi |
| Ürün kodunda çöp karakter | `52503356^` | Harf/rakam dışındakiler silindi |
| Para kolonları metin | `$31`, `$20.77` | `$` kaldırılıp sayıya çevrildi |
| Tarih metin | `2019-11-26` | `date` tipine çevrildi |
| Boş / dönüşmeyen değer | — | Satır atıldı |
| Tekrar eden satır | 37.853 satırın çoğu | `drop_duplicates` |

Sonuç: **37.853 → 5.941 satır**, 5 şehir (Washington, Miami, New York, Denver, Houston). Kolon adları küçük harf.

## Ekran görüntüleri
**Airflow: DAG detayı — GitHub bundle (sabri_github_repo) ve commit sürümü**
![dags](screenshots/01_airflow_dags.png)

**Merge sonrası otomatik çalışma — tüm görevler başarılı**
![graph](screenshots/02_airflow_graph.png)

**clean_and_load log'u**
![log](screenshots/03_clean_log.png)

**RustFS: dataops-bronze/raw/dirty_store_transactions.csv**
![rustfs](screenshots/04_rustfs.png)

**GitHub: dev → main Pull Request'leri**
![pr](screenshots/05_github_pr.png)

**PostgreSQL: traindb.public.clean_data_transactions**
![psql](screenshots/06_postgres.png)

## Ortam
Kursun 14. hafta `docker-compose.yaml` dosyası (Airflow 3.4.0, Postgres, RustFS, spark_client) kullanıldı. Değişiklikler:
- Bundle `repo_url`: `https://github.com/sabrigunes/vbo-hw14.git`
- SSH bağlantısı: `AIRFLOW_CONN_SPARK_SSH_CONN='ssh://ssh_train:...@spark_client:22'`
- `github_conn` (Git connection, PAT ile) ve `traindb` veritabanı (`train` kullanıcısı) oluşturuldu.
