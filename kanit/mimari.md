# Mimari — omurga şeması ve garanti tablosu (Z0)

Grup B231210560 · Şablon 2 (gerçek zamanlı satış ve stok takibi). İlk taslak `kanit/mimari_taslak.md`
olarak 2026-12-07'de eklenmişti (git geçmişi: d1ffabc); bu dosya onun güncel hâlidir (Adım 5 → Adım 15).
Sürümler `docker-compose.yml`, `spark-defaults.conf` ve `araclar/Dockerfile` dosyalarından alınmıştır.

## Omurga şeması

```
[Olay kaynağı]─────────▶[Toplama]──────────▶[Günlük/Kuyruk]─────────▶[Akış işleme]──────────────▶[Servis deposu]──▶[Sunum]
 araclar/uretici.py      confluent-kafka     Apache Kafka 4.0.0       Spark 3.5.3 Structured       Delta Lake 3.2.1    Python 3.12
 --sablon satis          2.6.1 üretici       KRaft, konu `satislar`   Streaming (akis_sorular.py)  (s3://tablolar/     (pano) ·
 --grup B231210560       acks=all,           anahtar urun_id          5 dk / 1 sa pencere,         satis/akis_*)      matplotlib
 (Python 3.12)           idempotent          (kitte sabit)            watermark 2 dk, tekilleştirme   → MongoDB 7.0    grafikleri
      │                                                                     │                          (adim9_servis.py) (analiz/
      │                                                                     │ checkpoint                    ▲          grafikler.py)
      │                                                                     ▼ s3://tablolar/checkpoint     │
      └──────────────────▶[Ham depolama]──────────────────────────────▶[Toplu işleme]───────────────────┘
                           SeaweedFS 4.48 (S3)                          Spark 3.5.3 Batch (is/toplu_donusum.py,
                           s3://ham/satis/tarih=…/*.jsonl                is/toplu_sorular.py) → Parquet (Snappy)
                           s3://ham/boyut/satis/*.csv                    s3://islenmis/satis/temiz/tarih=…
                                                                        karantina: s3://islenmis/satis/kirli_kayitlar
                                                                        sonuç: s3://tablolar/satis/toplu_*
```

| Kutu | Bileşen ve sürüm | Projedeki karşılığı |
|---|---|---|
| Olay kaynağı | `araclar/uretici.py` (Python 3.12, kit) | Akış: `--hiz` ile Kafka'ya · Toplu: `--toplu 3000000 --gun 14` ile S3'e |
| Toplama | confluent-kafka 2.6.1 üreticisi | `acks=all`, `enable.idempotence=true`, `linger.ms=20`, lz4 sıkıştırma |
| Günlük/Kuyruk | Apache Kafka 4.0.0 (KRaft, tek düğüm) | Konu `satislar`, mesaj anahtarı `urun_id` |
| Akış işleme | Apache Spark 3.5.3 Structured Streaming + spark-sql-kafka 3.5.3 | `akis_sorular.py`: Q1 kritik stok (5 dk), Q2 saatlik ciro (1 sa), Delta MERGE |
| Ham depolama | SeaweedFS 4.48 (S3 API), hadoop-aws 3.3.4 | Kova `ham`: günlük JSONL dosyaları ve boyut tabloları |
| Toplu işleme | Apache Spark 3.5.3 (local, sürücü 1 GB, `shuffle.partitions=8`) | Temizleme/karantina, tekilleştirme, broadcast join, Parquet; iki toplu soru |
| Tablo biçimi | Delta Lake 3.2.1 | Akış çıktıları (MERGE), Z7 sürüm/zaman yolculuğu deneyi |
| Servis deposu | MongoDB 7.0 (pymongo 4.10.1) | `adim9_servis.py`: kritik stok uyarıları + mağaza verimliliği, idempotent upsert |
| Sunum | Python 3.12 · matplotlib (pano) | Toplu soru grafikleri (`analiz/grafikler.py` → `kanit/grafik_*.png`); Kibana hat verisi Elasticsearch'e yazılmadığı için pano olarak kullanılmadı |

## Garanti tablosu

| Ok (veri yolu) | Kaç kopya — kit / üretim | Sıra garantisi | Ağ bölünürse ne olur |
|---|---|---|---|
| Kaynak → Toplama → Kafka | Kit: 1 broker, `replication.factor=1` / Üretim: 3 broker, RF=3, `min.insync.replicas=2` | Yalnızca bölüm içinde: aynı `urun_id` aynı bölüme gider, idempotent üretici yeniden denemede sırayı ve tekliği korur; bölümler arası sıra yok | Üretici mesajları bellekte biriktirip yeniden dener (`message.timeout.ms` 300 sn); süre aşılırsa mesaj kaybolur. Kitte tek kopya olduğu için broker diski kaybolursa veri de kaybolur |
| Kafka → Akış işleme | Ofsetler Spark checkpoint'inde (S3) / Üretim: checkpoint çoğaltmalı depoda | Bölüm içi ofset sırası; olay zamanı sırası watermark + pencere ile yeniden kurulur | Spark yeni ofset alamaz; iş bekler ya da hata verip durur, yeniden başlatılınca checkpoint'teki ofsetten devam eder (Z11 deneyi: `kanit/kirilma-deneyi-kafka-*`) |
| Akış işleme → Delta (`s3://tablolar/satis/akis_*`) | Kit: tek SeaweedFS hacmi / Üretim: çoğaltmalı nesne deposu | Sıra gerekmez: anahtar (pencere + mağaza [+ ürün]) üzerinden MERGE, aynı yığın yeniden yazılırsa sonuç değişmez | Yazma başarısız olursa yığın commit edilmez, checkpoint ilerlemez; iş yeniden başlayınca aynı yığın tekrar yazılır (tam bir kez) |
| Kaynak → Ham depolama | Kit: tek SeaweedFS sunucusu, tek kopya / Üretim: erasure coding ya da 3 kopya | Dosya düzeyinde (`tarih=` klasörü); dosya içi satır sırası korunur | S3 PUT atomik: dosya ya tam yazılır ya hiç görünmez; üretici hata alır |
| Ham depolama → Toplu işleme | Kit: tek kopya | Gerekmez (toplu okuma sıra bağımsız) | Görev hata alırsa Spark yeniden dener; iş başarısız olursa `overwrite` ile baştan çalıştırılır (idempotent). Çıplak Parquet'te yarım dosya kalabilir |
| Toplu işleme → Parquet / `s3://tablolar/satis/toplu_*` | Kit: tek kopya | Gerekmez | Yazma yarıda kalırsa `_SUCCESS` oluşmaz; iş yeniden çalıştırılır. Delta tablosunda yarım yazma görünmez (Z7) |
| Delta / toplu tablolar → Servis deposu (MongoDB) | Kit: tek `mongod` / Üretim: 3 üyeli replica set, `w: majority` | `_id` üzerinden upsert: son yazan kazanır, tekrar yazma çift kayıt oluşturmaz | Yükleme yarıda kalırsa betik yeniden çalıştırılır (idempotent). Replica set'te azınlık tarafı yazma kabul etmez (CP) |
| Servis deposu → Sunum | Kit: tek Elasticsearch düğümü (`discovery.type: single-node`), replika atanamaz / Üretim: 3 düğüm, 1+ replika | Gerekmez (okuma) | Pano eski veriyi gösterir ya da sorgu hata verir; servis deposuna yazma etkilenmez |

## Kitin tek bilgisayar sadeleştirmeleri ve üretim karşılıkları

| Kitte | Neden kırılgan | Üretimde |
|---|---|---|
| Tek Kafka broker'ı, `replication.factor=1` | Broker ya da diski giderse konu kaybolur | En az 3 broker, RF=3, `min.insync.replicas=2`, rafa duyarlı yerleşim |
| Tek SeaweedFS sunucusu, tek kopya | Disk kaybı = ham ve işlenmiş verinin kaybı | Çok düğümlü nesne deposu, erasure coding ya da 3 kopya, yaşam döngüsü kuralı (30 gün saklama) |
| Spark local mod, sürücü 1 GB | Bellek yetmezse iş çöker (Z11: `kanit/kirilma-deneyi-bellek.txt`) | YARN/Kubernetes üzerinde çok yürütücülü küme, veri hacmine göre bellek |
| Tek MongoDB, tek Elasticsearch düğümü | Düğüm giderse servis ve pano durur | MongoDB replica set (3 üye), Elasticsearch 3 düğüm + replika |
| Kimlik doğrulama / TLS kapalı, S3 anahtarı kodda | Ağdaki herkes veriye erişebilir | TLS, IAM / rol tabanlı erişim, gizli anahtar yönetimi (vault) |
