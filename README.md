# airflow-dps-local

Pipeline ETL dan pembuatan laporan untuk data retail DPS: penjualan, stok, artikel, gudang, consignment, bazar, dan marketplace. Data diambil dari database MySQL/MariaDB GIS, diolah dengan pandas, lalu hasilnya ditulis ke tabel ringkasan, file parquet, dan file Excel di share SMB (`\\192.168.1.254\Share\_From Valdi`, atau `/opt/share` di Docker). Zona waktu: Asia/Jakarta.

## Struktur kode

Ada tiga lapisan yang hidup berdampingan:

| Lapisan | Lokasi | Keterangan |
|---|---|---|
| Legacy | `src/main.py`, `src/modules/queries.py`, `src/modules/proses.py` | Inti logika bisnis. `queries.py` berisi semua query SQL (`df__*`), `proses.py` berisi transformasi, upsert, pivot, dan parquet. DAG di `dags/` memanggil fungsi `main.py` secara langsung. |
| Optimized | `src_opt/` | `config/settings.py` (membaca `.env`), `config/database.py` (engine dengan connection pool), `facade.py` (entry point `task_*`), `pipelines/` (stock, sales, master, reports; lazy import). Sebagian besar pipeline masih memanggil `modules.queries` dari `src/`. |
| Orkestrator | `dags/`, `dags_opt/` (Airflow), `prefect_flows/` (Prefect 3) | Airflow berjalan lewat Docker Compose (CeleryExecutor + Postgres + Redis). Prefect adalah alternatif tanpa Docker/WSL2 dengan pemakaian RAM jauh lebih kecil. |

## Jadwal harian (WIB)

| Waktu | Flow | Isi |
|---|---|---|
| 00:00 | cleanup | Membersihkan metadata/log |
| 06:10 | upsert | Master artikel, customer, tanggal SO/SA, whtype, aging gudang, tracking ekspedisi |
| 06:20 | sales_thru | Penjualan ke SQL, stok parquet 3 bulan terakhir, bazar, consinetto, PTS bazar, marketplace, count artikel |
| 07:20 | local_report | Laporan Excel: outstanding OB/DO, stock broken aging, master gudang, mini consignment, fstok gudang, artikel size MD, penjualan by table, dll. |
| tiap 2 menit, 07:00–21:58 | daily_stock | Sinkron stok real-time ke `trxrt_pb` (dilewati bila jumlah transaksi dan total stok tidak berubah) |

## Database

Peran koneksi ditentukan oleh argumen `stat` di `Settings.get_conn_uri()`:

- `read` → `DB_SYNC` (`gis_db1`) di `DB_HOST1`
- `write` → `DB_RT` (`gis_db1`) di `DB_HOST3`
- lainnya (mis. `local`, `imp`) → `DB_LOCAL` (`gis_local`) di `DB_HOST2`

Kredensial dibaca dari `.env` (di-gitignore, tidak boleh di-commit).

## Menjalankan

Prefect (lokal, Windows):

```powershell
.\run_prefect.ps1 -Action serve        # scheduler ringan, semua jadwal
.\run_prefect.ps1 -Action status       # status & laporan RAM
.\run_prefect.ps1 -Action run -Flow local_report -Only artikel_size_value_26
.\run_prefect.ps1 -Action run -Flow local_report -StartFrom stock_borken_aging
```

Python diambil dari `..\Prefect-dps\.venv` bila ada.

Airflow (Docker):

```powershell
docker compose up -d
```

`docker-compose.override.yaml` me-mount `dags_opt/` dan `src_opt/` serta mengatur `PYTHONPATH`.

## Catatan

- Versi image di `Dockerfile` adalah `apache/airflow:2.7.2`, sementara komentar di `docker-compose.yaml` menyebut 2.10.5.
- Belum ada `requirements.txt`; dependency tercatat di `Dockerfile`.
- File data (`*.xlsx`, `*.csv`, `*.parquet`, `*.ipynb`) di root dan `src/` adalah file kerja dan di-gitignore.
- `TheGabs/`, `manage.py`, `src/views_*.py` adalah sisa kode Django yang tidak dipakai pipeline.
