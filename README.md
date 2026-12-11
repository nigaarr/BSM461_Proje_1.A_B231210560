# BSM 461 Büyük Veriye Giriş — Dönem Projesi

| | |
|---|---|
| **Grup kodu** | `B231210560` |
| **Şube** | 1.A |
| **Şablon** | Şablon 2 — Gerçek zamanlı satış ve stok takibi (`--sablon satis`) |
| **Üyeler** | Javid Ahmadzada (`B231210560`) · Nigar Abdullayeva (`B231210561`) · Rafig Abdullayev (`B231210566`) |
| **Rapor** | `rapor/` klasörü (SABIS'e PDF olarak yüklenir) |

Bir mağaza zincirinin satış, iade ve stok girişi olaylarını Kafka üzerinden gerçek zamanlı işleyen
(kritik stok uyarısı, saatlik ciro) ve 14 günlük geçmiş veri üzerinde Spark ile toplu analiz yapan
uçtan uca bir büyük veri hattı.

```
[uretici.py] ──▶ [Kafka: satislar] ──▶ [Spark Structured Streaming] ──▶ [Delta: s3a://tablolar/satis/akis_*] ──▶ [MongoDB / pano]
      │                                                                            ▲
      └──────▶ [S3 ham: s3a://ham/satis/tarih=…] ──▶ [Spark Batch → Parquet/Delta] ─┘
```

---

## Gereksinimler

- Docker Desktop (Windows'ta WSL2 arka ucuyla), Docker'a en az **5 GB** bellek (Elasticsearch/Kibana ile 7 GB)
- İnternet bağlantısı (ilk çalıştırmada Spark kütüphaneleri ~300 MB indirilir)

Bilgisayara Python ya da Spark kurmanız **gerekmez**; bütün komutlar kapsayıcıların içinde çalışır.
Komutların hepsi deponun kök klasöründe (`docker-compose.yml` ile aynı yerde) çalıştırılır.

> Ham veri depoya konmaz: aynı grup kodu (`--grup B231210560`) her seferinde **aynı veriyi** üretir.

---

## Sıfırdan çalıştırma — adım adım

### 1. Ortamı başlatın ve doğrulayın (Adım 2)

```bash
docker compose up -d
# Linux / macOS / Git Bash:
./dogrula.sh --tam
# Windows PowerShell (dogrula.sh çalışmaz; aynı denetim):
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
```

Çıktıda hiç ❌ olmamalı (açılmayan Elasticsearch/MongoDB için ➖ normaldir). Kanıt: `kanit/ortam.png`.

### 2. Senaryo kartı (Adım 3)

```bash
docker compose exec araclar python araclar/senaryo.py --grup B231210560 --sablon satis
```

Çıktı `kanit/senaryo.txt` dosyasında saklanmıştır.

### 3. Toplu veriyi üretin (Adım 6) — yaklaşık 35 sn

```bash
docker compose exec araclar python araclar/uretici.py --grup B231210560 --sablon satis --toplu 3000000 --gun 14
```

14 günlük 3.000.000 olayı `s3://ham/satis/tarih=…/` altına, boyut tablolarını (`urunler.csv`,
`magazalar.csv`) `s3://ham/boyut/satis/` altına yazar.

### 4. Toplu hat (Adım 6, 8, 10) — sırayla çalıştırın

```bash
# JSONL → temizleme/karantina → tekilleştirme → boyut join → Parquet (tarih bölümlü) + boyut/süre ölçümü
docker compose exec spark spark-submit toplu_donusum.py
# İki toplu soru → s3a://tablolar/satis/toplu_*
docker compose exec spark spark-submit toplu_sorular.py
# explain(mode="formatted") çıktısı + servis tablosu okuma gecikmesi
docker compose exec spark spark-submit adim8_analiz.py
# Delta Lake: iki sürüm, DESCRIBE HISTORY, versionAsOf ile zaman yolculuğu
docker compose exec spark spark-submit adim10_delta.py
```

İş çalışırken Spark UI: <http://localhost:4040>

### 5. Servis deposu (Adım 9)

```bash
docker compose --profile servis up -d
docker compose exec araclar python adim9_servis.py
```

### 6. Akış hattı (Adım 11) — iki ayrı terminal

Konuyu 4 bölümle yeniden oluşturun (üretici ilk çalıştığında 3 bölümle açar):

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic satislar
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 4
```

```bash
# Terminal 1 — üretici (saniyede 50 olay)
docker compose exec araclar python araclar/uretici.py --grup B231210560 --sablon satis --hiz 50
# Terminal 2 — akış işi (5 dk çalışır; --sure 0 verilirse Ctrl+C'ye kadar)
docker compose exec spark spark-submit akis_sorular.py --cikti s3 --sure 300
```

Akış işi iki soruyu cevaplar ve her mikro-yığını Delta tablolarına **MERGE** eder:

| Soru | Pencere | Çıktı tablosu |
|---|---|---|
| Kritik stok (< 20 adet) | 5 dk sabit (tumbling) | `s3a://tablolar/satis/akis_kritik_stok` |
| Mağaza başına saatlik net ciro | 1 saat sabit | `s3a://tablolar/satis/akis_saatlik_ciro` |

Watermark 2 dakika; checkpoint `s3a://tablolar/checkpoint/satis/`. Geç veri deneyi için:
`--gec-orani 0.3` (üretici) ve gerekirse `--watermark "5 minutes"` (akış işi).

### 7. Durdurma

```bash
docker compose down                                                   # durdur, veri kalır
docker compose --profile arama --profile pano --profile servis down -v  # durdur ve BÜTÜN veriyi sil
```

---

## Depo düzeni

| Yol | İçerik |
|---|---|
| `docker-compose.yml`, `spark-defaults.conf`, `log4j2.properties`, `dogrula.sh`, `bin/`, `araclar/` | Başlangıç kitinden (değiştirilmedi) |
| `is/` | Kitin iskeletleri (`toplu_is.py`, `akis_iskelet.py`, `dogrula_spark.py`) |
| `toplu_donusum.py` | Adım 6 — ham → temiz Parquet, kirli kayıt karantinası, boyut ve süre ölçümü |
| `toplu_sorular.py` | Adım 8 — iki toplu soru |
| `adim8_analiz.py` | Adım 8 — `explain()` ve servis tablosu gecikmesi |
| `adim9_servis.py` | Adım 9 — MongoDB veri modeli ve p99 ölçümü |
| `adim10_delta.py` | Adım 10 — Delta Lake sürümleri ve zaman yolculuğu |
| `akis_sorular.py` | Adım 11 — iki akış sorusu (Kafka → Spark → Delta) |
| `akis_q1.py` | Adım 11 — yalnızca 1. akış sorusunun ilk denemesi (geliştirme sürümü) |
| `kanit/` | Ekran görüntüleri, senaryo kartı, ölçümler (`olcumler.csv`) |
| `rapor/` | Proje raporu ve ödev yönergesi |

## Kitte yapılan değişiklikler

`araclar/` ve `is/` klasörleri değiştirilmedi. `docker-compose.yml` dosyasında tek bir değişiklik var:
S3 (SeaweedFS) sağlık denetimi `localhost:9333/cluster/status` yerine önce `127.0.0.1:8333/status`
adresini deniyor, o başarısız olursa kitin orijinal adresine düşüyor. Projeye ait bütün kod kök
klasördeki betiklerdedir.
