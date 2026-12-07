```markdown
# Mimari Şema Taslağı ve Garanti Tablosu (Z0 — Adım 5)

## 1. Katman ve Bileşen Özeti (Taslak)
* **Olay Kaynağı:** `araclar/uretici.py --sablon satis --grup B231210560`
* **Günlük / Kuyruk:** Apache Kafka 4.0 (`satislar` konusu, `acks=all`, `idempotent=true`)
* **Ham Depolama:** SeaweedFS S3 (`s3://ham/satis/tarih=YYYY-AA-GG/` ve `s3://ham/boyut/satis/`)
* **Akış İşleme:** Apache Spark 3.5 Structured Streaming (2 dk watermark, `siparis_id` tekilleştirme)
* **Toplu İşleme:** Apache Spark 3.5 Batch (Kirli veri karantinası + Broadcast Join)
* **İşlenmiş Depolama:** SeaweedFS S3 (`s3://islenmis/satis/temiz/` - Snappy Parquet)
* **Servis Deposu & Sunum:** `?` *(Adım 9 ve Adım 12'de netleştirilecek)*

## 2. Garanti Tablosu (İlk Taslak)

| Veri Akış Yolu (Ok) | Kaç Kopya? | Sıra Garantisi Var mı? | Ağ Bölünürse Ne Olur? |
| :--- | :--- | :--- | :--- |
| **Üretici ➔ Kafka (`satislar`)** | Kit: 1 kopya *(Üretim: 3 broker, min.insync.replicas=2)* | Evet (Partition bazlı) | Tutarlılık (C) öncelikli; `acks=all` nedeniyle yazma bekler/hata döner, veri kaybı olmaz. |
| **Kafka ➔ Spark Streaming** | Checkpoint ile offset takibi | Evet (Partition içi offset sırası) | Consumer lag birikir; bağlantı düzelince checkpoint'ten devam eder. |
| **Üretici ➔ SeaweedFS S3 (Ham)** | Kit: Tek disk *(Üretim: Dağıtık çoklu kopya)* | Hayır | Yazma başarısız olur, üretici yeniden dener. |
| **SeaweedFS S3 ➔ Spark Batch** | Kit: Tek disk | Hayır (Paralel dosya okuma) | İş başarısız olur, tekrar çalıştırılabilir (idempotent). |
| **Spark ➔ Servis / Tablolar** | `?` *(Adım 9 ve 10'da doldurulacak)* | `?` | `?` |

## 3. Tek Bilgisayar (Kit) Sadeleştirmeleri
* Tek Kafka broker'ı ve `replication.factor=1` kullanılmaktadır.
* Tek düğümlü yerel SeaweedFS nesne deposu kullanılmaktadır.
* Kimlik doğrulama ve TLS şifrelemesi yerel geliştirme ortamında kapalıdır.
