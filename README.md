# BSM 461 Büyük Veriye Giriş — Dönem Projesi
* **Grup Kodu:** `B231210560`
* **Şube:** `1.A`
* **Şablon:** Şablon 2 — Gerçek Zamanlı Satış ve Stok Takibi
* **Üyeler:** Javid Ahmadzada (`B231210560`), Nigar Abdullayeva (`B231210561`), Rafig Abdullayev (`B231210566`)

---

## Sistem Mimarisi Taslağı (Z0 — Adım 5)

```mermaid
flowchart LR
    A["Olay Kaynağı<br/>uretici.py (--sablon satis)"] -->|"900 - 3600 olay/sn<br/>(JSON)"| B["Alım / Kuyruk<br/>Apache Kafka 4.0<br/>(topic: satislar)"]
    A -->|"14 Günlük Geçmiş + Boyut CSV<br/>(s3://ham/satis/)"| C["Ham Depolama<br/>SeaweedFS S3"]
    B -->|"Akış Okuma<br/>(Watermark: 2 dk)"| D["Akış İşleme<br/>Spark 3.5 Streaming"]
    C -->|"Toplu Okuma<br/>(JSONL + CSV)"| E["Toplu İşleme<br/>Spark 3.5 Batch"]
    E -->|"Snappy Parquet<br/>(s3://islenmis/satis/)"| F["İşlenmiş Veri Gölü<br/>SeaweedFS S3"]
    D -->|"Anlık Stok & Ciro"| G["Servis Deposu / Tablolar<br/>(s3://tablolar/satis/ | ?)"]
    F -->|"14 Günlük Analiz"| G
    G -->|"p99 < 2000 ms"| H["Sunum / Pano<br/>(?)"]
