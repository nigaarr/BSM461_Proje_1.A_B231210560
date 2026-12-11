# BSM 461 Büyük Veriye Giriş — Dönem Projesi

| | |
|---|---|
| **Grup kodu** | `B231210560` |
| **Şube** | 1.A |
| **Şablon** | Şablon 2 — Gerçek zamanlı satış ve stok takibi (`--sablon satis`) |
| **Üyeler** | Javid Ahmadzade (`B231210560`) · Nigar Abdullayeva (`B231210561`) · Rafig Abdullayev (`B231210566`) |
| **Rapor / sunum** | `rapor/` (rapor) · `sunum/` (sunum PDF ve PPTX) |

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

### 0. Temiz başlangıç (Adım 17 — sıfırdan deneme)

Kapsayıcı adları sabit olduğu için (`bsm461-kafka`, `bsm461-spark`, …) aynı makinede önceden kurulmuş bir
kit varsa önce **o klasörde** kapatın; ardından depoyu boş bir klasöre indirin:

```bash
# eski kitin/deponun klasöründe — BÜTÜN veriyi siler:
docker compose --profile arama --profile pano --profile servis down -v
# boş bir klasörde:
git clone https://github.com/nigaarr/BSM461_Proje_1.A_B231210560.git
cd BSM461_Proje_1.A_B231210560
```

Hattın ayağa kalktığını görmek için en kısa yol, aşağıdaki **1, 3, 4 (ilk iki komut), 5 ve 6**. bölümlerdir
(yaklaşık 20–30 dk). Beklenen çıktılar: toplu dönüşüm sonunda `Depolama Tasarrufu : %84.5`
(`kanit/cikti_toplu_donusum.txt` ile aynı); servis adımında `p99 Sorgu Gecikmesi` satırı; akış işinde
her 30 sn'de bir `ILERLEME` satırı ve kritik stok tablosu. Betikler ölçümleri `kanit/olcumler.csv`
dosyasına **ekler**; deneme klasöründen depoya geri gönderim (push) yapmayın.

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

**Veriyi tanıma (Adım 3)** — dört kusura Kafka'daki verimizden örnek (`kanit/kusur_ornekleri.txt`);
alanların açıklaması `kanit/veri_sozlugu.md`:

```bash
docker compose exec araclar python araclar/uretici.py --grup B231210560 --sablon satis --hiz 50 --sure 120
docker compose exec araclar python analiz/kusur_ornekleri.py
```

### 4. Toplu hat (Adım 6, 8, 10, 13) — sırayla çalıştırın

```bash
# JSONL → temizleme/karantina → tekilleştirme → boyut join → Parquet (tarih bölümlü) + boyut/süre ölçümü
docker compose exec spark spark-submit is/toplu_donusum.py
# İki toplu soru → s3a://tablolar/satis/toplu_*
docker compose exec spark spark-submit is/toplu_sorular.py
# explain(mode="formatted") çıktısı + servis tablosu okuma gecikmesi
docker compose exec spark spark-submit is/adim8_analiz.py
# Z2 kodek, Z3 bölümleme/tuzlama, Z5 performans kararı → kanit/olcumler.csv, kanit/explain-1.txt
docker compose exec spark spark-submit is/adim6_7_8_olcum.py
# Delta Lake (Z7): toplu çıktı → v0 (son gün hariç) + v1 (yeni gün append), DESCRIBE HISTORY, versionAsOf=0
docker compose exec spark spark-submit adim10_delta.py --mod surum
# Yarıda kesme deneyi: önce Delta, sonra aynısı çıplak Parquet ile (--bicim parquet)
docker compose exec spark spark-submit adim10_delta.py --mod hazirla --bicim delta
docker compose exec spark spark-submit adim10_delta.py --mod kesinti --bicim delta   # "Üste yazma başladı"dan 10–15 sn sonra Ctrl+C
docker compose exec spark spark-submit adim10_delta.py --mod kontrol --bicim delta
docker compose exec spark spark-submit adim10_delta.py --mod hazirla --bicim parquet
docker compose exec spark spark-submit adim10_delta.py --mod kesinti --bicim parquet # "Üste yazma başladı"dan 10–15 sn sonra Ctrl+C
docker compose exec spark spark-submit adim10_delta.py --mod kontrol --bicim parquet
```

İş çalışırken Spark UI: <http://localhost:4040> (ekran görüntüleri: `kanit/spark-ui-*.png`)

**Veri kalitesi ve grafikler (Adım 13, Z10)** — toplu hattan sonra (akış grafiği isteniyorsa 6. adımdan sonra):

```bash
# Kusurları alan alan sayar (eksik alan / boş değer / tekrar) → kanit/kirli_veri.csv
# ve grafik verisini dışa aktarır → kanit/toplu_q1.csv, toplu_q2_*.csv, (varsa) akis_olay_sayisi.csv
docker compose exec spark spark-submit --driver-memory 2g is/veri_kalitesi.py
# Grafikler ve bulgu cümleleri (bilgisayarınızda; Python 3.10+)
python -m pip install matplotlib
python analiz/grafikler.py      # → kanit/grafik_*.png, kanit/grafik_bulgulari.txt
```

### 5. Servis deposu (Adım 9)

Toplu Q2 sonucunu ve (akış hattı S3'e yazdıysa) kritik stok uyarılarını MongoDB'ye yükler,
100 tekrarlı sorguyla ortalama ve p99 gecikmeyi ölçer. Akış grafiği/kritik stok için önce 6. adımı çalıştırın.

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
# isteğe bağlı: --ilerleme kanit/akis_ilerleme.jsonl (yığın başına girdi/süre/geride kalan ofset)
```

Akış işi iki soruyu cevaplar ve her mikro-yığını Delta tablolarına **MERGE** eder:

| Soru | Pencere | Çıktı tablosu |
|---|---|---|
| Kritik stok (< 20 adet) | 5 dk sabit (tumbling) | `s3a://tablolar/satis/akis_kritik_stok` |
| Mağaza başına saatlik net ciro | 1 saat sabit | `s3a://tablolar/satis/akis_saatlik_ciro` |

Watermark 2 dakika; checkpoint `s3a://tablolar/checkpoint/satis/`. Konu silinip yeniden
oluşturulduysa eski checkpoint'teki ofsetler geçersizdir: ilk çalıştırmaya `--sifirla` ekleyin.

**Sayım ölçümü** — `is/adim11_akis_olcum.py` konudaki bütün mesajları toplu okur, akış işiyle aynı süzgeç ve
tekilleştirmeyi uygular ve akış tablosundaki `olay_sayisi` toplamıyla karşılaştırır (fark > 0: watermark'ın
kaçırdığı olay, fark < 0: iki kez sayılan olay) → `kanit/olcumler.csv` (`Z8_Akis`).

```bash
# Geç veri deneyi — her oran ayrı konu ve ayrı kök (sonuçlar karışmasın); üretici 5 dk, akış 7 dk
docker compose exec araclar python araclar/uretici.py --grup B231210560 --sablon satis --hiz 50 --sure 300 --konu satislar_gec_kart
docker compose exec spark spark-submit akis_sorular.py --konu satislar_gec_kart --kok s3a://tablolar/deney_gec_kart --sifirla --sure 420
docker compose exec spark spark-submit is/adim11_akis_olcum.py --konu satislar_gec_kart --kok s3a://tablolar/deney_gec_kart --etiket gec_kart --gonderilen <N>
# <N>: üreticinin son satırındaki "✓ toplam N olay" sayısı
# aynısı --gec-orani 0.3 ile: konu satislar_gec_030, kök s3a://tablolar/deney_gec_030, etiket gec_030

# Yeniden başlatma deneyi — geç veri kapalı (fark yalnızca kayıp/çift sayımı göstersin), asıl konu ve kök
docker compose exec araclar python araclar/uretici.py --grup B231210560 --sablon satis --hiz 50 --sure 300 --gec-orani 0
docker compose exec spark spark-submit akis_sorular.py --cikti s3 --sifirla     # ~90 sn sonra Ctrl+C
docker compose exec spark spark-submit akis_sorular.py --cikti s3 --sure 360    # --sifirla YOK: checkpoint'ten devam
docker compose exec spark spark-submit is/adim11_akis_olcum.py --konu satislar --kok s3a://tablolar --etiket yeniden --gonderilen <N>
```

### 7. Kırılma deneyi (Adım 14, Z11)

Asıl veriye dokunmaz (ayrı Kafka konusu ve ayrı S3 kökü); kanıtlar `kanit/kirilma-deneyi-*` altına yazılır.
Kırılma noktaları tablosu: raporun 11. bölümü (Tablo 11.1).

```powershell
.\analiz\kirilma_deneyi.ps1                 # akış çalışırken Kafka 60 sn durdurulur
.\analiz\kirilma_deneyi.ps1 -Deney tepe     # 120 sn tepe yük (3.600 olay/sn)
```

### 8. Durdurma

```bash
docker compose down                                                   # durdur, veri kalır
docker compose --profile arama --profile pano --profile servis down -v  # durdur ve BÜTÜN veriyi sil
```

---

## Depo düzeni

| Yol | İçerik |
|---|---|
| `docker-compose.yml`, `spark-defaults.conf`, `log4j2.properties`, `dogrula.sh`, `bin/`, `araclar/` | Başlangıç kitinden (`docker-compose.yml`'deki tek değişiklik aşağıda; diğerleri değiştirilmedi) |
| `is/` | Kitin iskeletleri (`toplu_is.py`, `akis_iskelet.py`, `dogrula_spark.py`) ve projenin toplu işleri (aşağıda) |
| `is/toplu_donusum.py` | Adım 6 — ham → temiz Parquet, kirli kayıt karantinası, boyut ve süre ölçümü |
| `is/toplu_sorular.py` | Adım 8 — iki toplu soru |
| `is/adim8_analiz.py` | Adım 8 — `explain()` ve servis tablosu gecikmesi |
| `is/adim6_7_8_olcum.py` | Z2 kodek, Z3 bölümleme/tuzlama, Z5 performans kararı ölçümleri |
| `is/veri_kalitesi.py` | Adım 13 (Z10) — kirli veri tablosu ve grafik verisi |
| `analiz/grafikler.py` | Adım 13 (Z10) — iki toplu soru grafiği (+ akış grafiği) ve bulgu cümleleri |
| `analiz/kusur_ornekleri.py` | Adım 3 — dört kusura Kafka'dan örnek (çarpık anahtar, geç, tekrar, kirli) |
| `kanit/mimari.md`, `analiz/mimari_sema.py` | Adım 5/15 (Z0) — omurga şeması, bileşen sürümleri, garanti tablosu, kit sadeleştirmeleri |
| `kanit/veri_sozlugu.md` | Adım 3 — veri sözlüğü (olay ve boyut tabloları) |
| `analiz/kirilma_deneyi.ps1` | Adım 14 (Z11) — kırılma deneyi (Kafka kesintisi, tepe yük) |
| `adim9_servis.py` | Adım 9 — gerçek hat çıktısını MongoDB'ye yükleme (gömülü belge modeli) ve p99 ölçümü |
| `adim10_delta.py` | Adım 10 — Delta Lake sürümleri, zaman yolculuğu ve Ctrl+C atomiklik deneyi |
| `akis_sorular.py` | Adım 11 — iki akış sorusu (Kafka → Spark → Delta) |
| `is/adim11_akis_olcum.py` | Adım 11 — geç veri ve yeniden başlatma deneylerinin sayım ölçümü |
| `kanit/` | `ortam.png` (doğrulama), `senaryo.txt`, `spark-ui-*.png`, `explain-*.txt`, `olcumler.csv` (bütün ölçümler), `kirilma-deneyi-*` (Z11 kanıtı) ve adım çıktıları |
| `rapor/` | Proje raporu (DOCX ve PDF) |
| `sunum/` | Sunum (`…_sunum.pdf`, `…_sunum.pptx`) |

## Kitte yapılan değişiklikler

`araclar/` klasörü değiştirilmedi. `is/akis_iskelet.py` satış şablonu için uyarlandı (iki akış
sorusu, Parquet'e ekleme); projenin asıl akış işi kök klasördeki `akis_sorular.py`'dir. `docker-compose.yml` dosyasında tek bir değişiklik var:
S3 (SeaweedFS) sağlık denetimi `localhost:9333/cluster/status` yerine önce `127.0.0.1:8333/status`
adresini deniyor, o başarısız olursa kitin orijinal adresine düşüyor. Projeye ait kod kök klasördeki
betiklerde, `is/` altındaki toplu işlerde ve `analiz/` klasöründedir.
