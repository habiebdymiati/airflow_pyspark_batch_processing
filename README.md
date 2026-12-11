# Batch Processing dengan PySpark dan Airflow

Pipeline batch yang membaca data pesanan dari dua berkas CSV, membersihkan dan menggabungkannya dengan PySpark, lalu menyimpan hasilnya sebagai tabel fakta transaksi berformat Parquet. Prosesnya diorkestrasi Apache Airflow dan berjalan di Docker Compose.

Proyek ini dikerjakan sebagai tugas kelas Data Engineer. Pipeline yang sama ditulis dalam dua bentuk DAG, supaya terlihat perbedaan antara memecah proses menjadi banyak task dan mengirim satu job ke kluster Spark.

## Masalah yang diselesaikan

Data pesanan datang sebagai dua berkas terpisah, dan belum bisa langsung dianalisis:

- kepala pesanan (`orders.csv`) dan rincian barang (`order_items.csv`) harus digabung dulu lewat `order_id`;
- sebagian `order_status` dan `payment_method` kosong;
- jumlah dan harga belum punya tipe data yang pasti;
- nilai transaksi per baris belum tersedia.

Pipeline ini menghasilkan satu tabel, satu baris per barang yang dipesan, dengan nilai kosong yang sudah ditandai dan kolom nilai transaksi yang siap dijumlahkan.

## Alur pemrosesan

![Desain sistem](docs/desain-sistem.png)

```
orders.csv (1.000 pesanan)     order_items.csv (2.480 baris barang)
            \                         /
             v                       v
        baca  ->  bersihkan  ->  join pada order_id
                                      |
                                      v
              standarisasi tipe dan nilai kosong
                                      |
                                      v
              value_per_line = quantity x unit_price
                                      |
                                      v
        output/fact_transactions_parquet  (2.480 baris)
```

Aturan transformasinya:

| Langkah | Aturan |
|---|---|
| Pembersihan | Baris tanpa `order_id` dibuang; `quantity` dan `price` yang kosong diisi 0 |
| Join | Inner join pesanan dan barang pada `order_id` |
| Tipe data | `quantity` menjadi integer; `price` menjadi double dan diganti nama menjadi `unit_price` |
| Nilai kosong | `order_status` dan `payment_method` yang kosong diisi `UNKNOWN` |
| Penanda | Baris yang status atau metodenya kosong diberi catatan `Missing Status/Method detected` di `internal_notes` (hanya di DAG versi bertahap) |
| Kolom turunan | `value_per_line` = `quantity` × `unit_price` |
| Penyimpanan | Parquet dengan mode overwrite, sehingga pengulangan tidak menggandakan data |

## Dua bentuk DAG

| | `pyspark_batch_processing_dag` | `dag_pyspark_batch` |
|---|---|---|
| Pendekatan | Enam task Python, masing-masing membuat sesi Spark sendiri | Dua task: pemeriksaan berkas, lalu satu job Spark |
| Tempat Spark berjalan | Di dalam container Airflow (`local[*]`) | Di kluster Spark terpisah, lewat `SparkSubmitOperator` |
| Hasil antara | Disimpan sebagai Parquet di `staging/` setelah tiap task | Tidak ada; seluruh proses berjalan dalam satu job |
| Logika transformasi | Di dalam berkas DAG | Di `airflow/data/spark_batch_etl.py`, terpisah dari orkestrasi |

Urutan task DAG versi bertahap:

```
load_raw_data -> clean_data -> join_data -> standardize_data
   -> generate_value_per_line_column -> export_and_validate_output
```

Urutan task DAG versi kluster:

```
validate_input_sources -> run_pyspark_batch_job
```

Versi bertahap memudahkan pemeriksaan, karena hasil tiap langkah bisa dibuka di `staging/`. Versi kluster lebih dekat ke pola produksi: Airflow hanya mengatur urutan dan memeriksa prasyarat, sedangkan pengolahan dikerjakan kluster Spark dan skripnya bisa diuji tanpa Airflow.

## Hasil

Angka berikut dihitung dari berkas Parquet yang ada di repositori.

| Tahap | Baris |
|---|---|
| `staging/orders_raw` | 1.000 |
| `staging/items_raw` | 2.480 |
| `staging/data_joined` | 2.480 |
| `output/fact_transactions_parquet` | 2.480 |

Tabel akhir memuat 1.000 pesanan dalam 2.480 baris dan 13 kolom. Dari baris itu, 280 memiliki `order_status` bernilai `UNKNOWN` dan 445 memiliki `payment_method` bernilai `UNKNOWN`. Tidak ada baris yang hilang di sepanjang proses.

Kolom tabel akhir: `order_id`, `customer_id`, `order_date`, `order_status`, `payment_method`, `internal_notes`, `order_item_id`, `product_id`, `product_category`, `quantity`, `unit_price`, `discount_rate`, `value_per_line`.

## Teknologi

| Peran | Alat |
|---|---|
| Pengolahan | PySpark 3.5 |
| Orkestrasi | Apache Airflow 2.10 |
| Kluster | Spark master dan dua worker |
| Format hasil | Parquet |
| Lingkungan | Docker Compose dengan profil per layanan |

## Isi repositori

| Path | Isi |
|---|---|
| `airflow/dags/pyspark_batch_processing_dag.py` | DAG versi bertahap |
| `airflow/dags/dag_pyspark_batch.py` | DAG versi kluster |
| `airflow/data/spark_batch_etl.py` | Skrip PySpark yang dikirim ke kluster |
| `airflow/data/orders.csv`, `order_items.csv` | Data masukan |
| `airflow/data/staging/` | Hasil antara DAG versi bertahap |
| `airflow/data/output/` | Tabel akhir |
| `airflow/Dockerfile`, `spark/Dockerfile` | Image Airflow dan Spark |
| `docker-compose.yaml`, `Makefile` | Definisi layanan dan perintah singkatnya |

## Cara menjalankan

Prasyarat: Docker dan Docker Compose.

1. **Jalankan Airflow dan Spark.**

   ```bash
   docker compose --profile airflow up -d
   docker compose --profile spark up -d
   ```

   Bentuk singkatnya lewat Makefile: `make airflow-up` dan `make spark-up`.

2. **Buka Airflow** di `http://localhost:8080`. Antarmuka Spark master ada di `http://localhost:10010`.

3. **Tambahkan koneksi Spark** di menu Admin → Connections. Koneksi ini hanya dipakai DAG versi kluster.

   | Isian | Nilai |
   |---|---|
   | Connection Id | `spark_default` |
   | Connection Type | Spark |
   | Host | `spark://spark` |
   | Port | `7077` |

4. **Jalankan DAG** dari antarmuka Airflow. Keduanya tidak terjadwal dan dipicu manual.

5. **Periksa hasil** di `airflow/data/output/fact_transactions_parquet/`.

Untuk menghentikan layanan: `make airflow-down` dan `make spark-down`.

## Catatan

- `docker-compose.yaml` juga memuat profil lain dari lingkungan kelas (basis data, Hive, Kafka, Grafana). Profil itu tidak dipakai pipeline ini, dan sebagian berkas pendukungnya tidak ada di repositori.
- Berkas hasil di `staging/` dan `output/` ikut disertakan supaya hasilnya bisa dilihat tanpa menjalankan pipeline.

## Yang dipelajari

- Memecah proses menjadi banyak task memudahkan pemeriksaan, tetapi tiap task membayar biaya membuat sesi Spark dan menulis hasil antara ke disk.
- Memisahkan skrip pengolahan dari berkas DAG membuat skripnya bisa dijalankan dan diuji sendiri.
- Mode overwrite membuat pipeline aman dijalankan ulang tanpa menggandakan data.
