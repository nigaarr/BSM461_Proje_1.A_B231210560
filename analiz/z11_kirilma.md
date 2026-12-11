# Z11 — Bu sistem nerede kırılır? (rapor 11. bölüm için malzeme)

Denenen deneylerin sayıları elle yazılmaz; `kanit/kirilma-deneyi-*` dosyalarından alınır.

## Kırılma noktaları

| # | Kırılma noktası | Neden kırılır (kitteki sadeleştirme) | Beklenen belirti | Neye bakınca görülür | Gerçek sistemde ne yapardık | Durum |
|---|---|---|---|---|---|---|
| 1 | **Kafka düğümü durur** | Tek broker, `replication.factor=1`: yedek kopya yok | Üretici mesajları bellekte biriktirir (librdkafka, `message.timeout.ms`=300 sn); akış işi yeni ofset alamaz, ya bekler ya da hata verip durur | `kirilma-deneyi-kafka-ilerleme.jsonl` (yığınların girdi sayısı 0'a iner), akış günlüğündeki hata satırları, Kafka'daki mesaj sayısı ile Spark'ın okuduğu sayının karşılaştırması | 3 broker, RF=3, `min.insync.replicas=2`; akış işini yeniden başlatan bir yönetici (K8s/YARN yeniden deneme); tüketici gecikmesi (lag) için uyarı | **Denenecek:** `analiz/kirilma_deneyi.ps1` |
| 2 | **Tepe yük (3.600 olay/sn)** | Tek makinede Spark, `shuffle.partitions=8`, sürücü belleği 1 GB | Yığın süresi tetik aralığını (30 sn) aşar, Kafka'da geride kalan ofset büyür → uyarı 120 sn sınırını kaçırır | `ilerleme.jsonl`: `sure_ms` ve `geride_kalan_max` zamanla artıyor mu; `islem_hiz` < `girdi_hiz` | Konu bölüm sayısı ve yürütücü sayısını tepe yüke göre artırmak; RocksDB durum deposu; `maxOffsetsPerTrigger` ile yığın boyunu sınırlamak | **Denenecek:** `kirilma_deneyi.ps1 -Deney tepe` |
| 3 | **Spark sürücü belleği yetmez** | `spark.driver.memory=1g`, local mod; bellek eşzamanlı görevler arasında bölünür | `SparkOutOfMemoryError`, iş sonuç vermeden çöker | Konsoldaki hata ve Python Traceback | Yürütücü belleğini veriye göre boyutlandırmak, büyük anahtarlarla tekilleştirmeden kaçınmak, AQE / bölüm sayısı ayarı, Spark UI'da başarısız görev uyarısı | **Gözlendi (2026-12-11):** `kanit/kirilma-deneyi-bellek.txt` |
| 4 | **Geç veri oranı artar** (`--gec-orani 0.5`) | Watermark 2 dk; geç olaylar 30 dk'ya kadar | Watermark dışında kalan olaylar sayılmaz; kayıp %0,1 sınırının çok üstüne çıkar | Akış Q1 `olay_sayisi` toplamı ile üretilen olay sayısının farkı | Geç olayları ayrı bir "geç gelenler" yoluna yazıp toplu hatla düzeltmek (Lambda); watermark'ı kayıp/gecikme ödünleşimine göre seçmek | Z8 watermark deneyi ile ölçülür |
| 5 | **Nesne deposu (S3) toplu yazma sırasında durur** | Tek SeaweedFS sunucusu; S3'te klasör yeniden adlandırma atomik değil | Çıplak Parquet'te yarım dosyalar kalır, `_SUCCESS` oluşmaz; Delta'da tablo son sağlam sürümde kalır | `s3://islenmis/...` altındaki dosya listesi; Delta `DESCRIBE HISTORY` | Çoğaltmalı nesne deposu (erasure coding / 3 kopya); tablo biçimi (Delta) ile atomik commit | Z7 Ctrl+C deneyi (`adim10_delta.py --mod kesinti`) ile benzeri ölçülür |

## Deneyin çalıştırılması

```powershell
# depo kökünde, docker compose up -d ve toplu veri yüklüyken
Set-ExecutionPolicy -Scope Process Bypass      # gerekirse
.\analiz\kirilma_deneyi.ps1                    # 1. satır: Kafka 60 sn durdurulur (~10 dk sürer)
.\analiz\kirilma_deneyi.ps1 -Deney tepe        # 2. satır: tepe yük (~7 dk sürer)
```

Her deneyde raporda üç şey yazılır (yönerge Adım 14):
1. **Ne gördük:** `kanit/kirilma-deneyi-<deney>-zaman.txt` → ÖZET bölümü (mesaj sayıları, en uzun yığın,
   geride kalan ofset, akış günlüğündeki hata satırları)
2. **Neye bakınca gördük:** `ilerleme.jsonl` (yığın başına girdi / süre / geride kalma) ve `akis-*.log`
3. **Gerçek sistemde ne yapardık:** yukarıdaki tablonun ilgili sütunu
