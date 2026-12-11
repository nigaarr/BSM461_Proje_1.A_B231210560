"""Z10 — Veri kalitesi ölçümü ve grafik verisinin dışa aktarımı.

Ham satış verisindeki kusurları alan alan sayar (eksik alan / boş değer / tekrar),
toplu_donusum.py'nin karantinasıyla çapraz doğrular ve grafikler için toplu soru
sonuçlarını kanit/ altına küçük CSV'ler olarak yazar.

Çalıştırma : docker compose exec spark spark-submit is/veri_kalitesi.py
Ön koşul   : is/toplu_donusum.py ve is/toplu_sorular.py çalışmış olmalı
             (akış grafiği için isteğe bağlı: akis_sorular.py --cikti s3)
Çıktılar   : kanit/kirli_veri.csv, kanit/toplu_q1.csv, kanit/toplu_q2_magaza.csv,
             kanit/toplu_q2_sehir.csv, varsa kanit/akis_olay_sayisi.csv
Sonra      : python analiz/grafikler.py
"""
import csv
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

KANIT = "/kit/kanit"
# Üretici (araclar/uretici.py, kirlet) olay_zamani dışındaki bu alanlardan birini siler ya da null yapar
ALANLAR = ["siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]

spark = SparkSession.builder.appName("BSM461_Z10_Veri_Kalitesi").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
os.makedirs(KANIT, exist_ok=True)


def csv_yaz(ad, basliklar, satirlar):
    yol = f"{KANIT}/{ad}"
    with open(yol, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(basliklar)
        w.writerows(satirlar)
    print(f"  -> kanit/{ad} ({len(satirlar)} satir)")


# ───────────────────────────── 1. Kusurlar: ham JSONL metni üzerinden, alan alan
# Spark şemayla okununca "alan yok" ile "alan: null" ayırt edilemez; bu yüzden ham satıra bakılır.
# json.dumps varsayılan ayırıcısı ": " olduğundan boş değer '"alan": null' biçimindedir.
ham = (spark.read.text("s3a://ham/satis/*/*.jsonl")
       .withColumnRenamed("value", "satir")
       .filter(F.length("satir") > 0))

bayraklar = {}
for a in ALANLAR:
    bayraklar[f"eksik_{a}"] = ~F.col("satir").contains(f'"{a}":')
    bayraklar[f"bos_{a}"] = F.col("satir").contains(f'"{a}": null')
kusurlu = None
for b in bayraklar.values():
    kusurlu = b if kusurlu is None else (kusurlu | b)

isaretli = ham.select("satir", *[b.alias(k) for k, b in bayraklar.items()], kusurlu.alias("kusurlu"))
isaretli.cache()

ozet = isaretli.agg(
    F.count("*").alias("toplam"),
    F.sum(F.col("kusurlu").cast("int")).alias("kusurlu"),
    *[F.sum(F.col(k).cast("int")).alias(k) for k in bayraklar],
).first()
toplam, kusurlu_sayi = ozet["toplam"], ozet["kusurlu"]

# Tekrar: temiz satırlar içinde aynı siparis_id'nin fazladan kopyaları (toplu_donusum.py ile aynı kural)
sema = StructType([
    StructField("olay_zamani", StringType()), StructField("siparis_id", StringType()),
    StructField("magaza_id", IntegerType()), StructField("urun_id", IntegerType()),
    StructField("adet", IntegerType()), StructField("birim_fiyat", DoubleType()),
    StructField("tur", StringType()),
])
olaylar = isaretli.select(F.from_json("satir", sema).alias("o"), "kusurlu").select("o.*", "kusurlu")
gecerli = F.coalesce(
    F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull() &
    F.col("magaza_id").isNotNull() & F.col("urun_id").isNotNull() &
    F.col("adet").isNotNull() & (F.col("adet") > 0) &
    F.col("birim_fiyat").isNotNull() & (F.col("birim_fiyat") > 0) &
    F.col("tur").isin("satis", "iade", "stok_girisi"),
    F.lit(False))
temiz = olaylar.filter(gecerli)
temiz_sayi = temiz.count()
tekil_sayi = temiz.dropDuplicates(["siparis_id"]).count()
tekrar_sayi = temiz_sayi - tekil_sayi
karantina_sayi = olaylar.filter(~gecerli).count()
kirli_tekrar = (isaretli.filter("kusurlu").count()
                - isaretli.filter("kusurlu").select("satir").distinct().count())

# Düzeltilebilirlik: üreticide her ürünün fiyatı sabit mi? Öyleyse boş birim_fiyat ürünün fiyatından doldurulabilir.
fiyat_cesit = (temiz.groupBy("urun_id").agg(F.countDistinct("birim_fiyat").alias("n"))
               .agg(F.max("n")).first()[0])
fiyat_kurtarilir = ozet["eksik_birim_fiyat"] + ozet["bos_birim_fiyat"] if fiyat_cesit == 1 else 0


def yuzde(n):
    return round(100.0 * n / toplam, 4) if toplam else 0.0


ISLEM_KIRLI = "karantinaya ayrildi (s3a://islenmis/satis/kirli_kayitlar)"
satirlar = []
for a in ALANLAR:
    for tur_, ad in (("eksik", "eksik_alan"), ("bos", "bos_deger")):
        n = ozet[f"{tur_}_{a}"]
        satirlar.append([ad, a, n, yuzde(n), ISLEM_KIRLI])
satirlar += [
    ["toplam_kusurlu", "-", kusurlu_sayi, yuzde(kusurlu_sayi), ISLEM_KIRLI],
    ["kusurlu_icinde_tekrar", "-", kirli_tekrar, yuzde(kirli_tekrar), "karantinada (iki kopya birlikte)"],
    ["tekrar", "siparis_id", tekrar_sayi, yuzde(tekrar_sayi), "dropDuplicates(siparis_id) ile atildi"],
    ["birim_fiyat_kurtarilabilir", "birim_fiyat", fiyat_kurtarilir, yuzde(fiyat_kurtarilir),
     f"urun basina farkli fiyat sayisi en fazla {fiyat_cesit}; doldurulmadi, karantinada"],
    ["temiz_tekil", "-", tekil_sayi, yuzde(tekil_sayi), "s3a://islenmis/satis/temiz"],
    ["toplam_ham_satir", "-", toplam, 100.0, "-"],
]

print("\n=========== Z10 KIRLI VERI OZETI ===========")
print(f"Toplam ham satir        : {toplam:,}")
for a in ALANLAR:
    print(f"  {a:12s} eksik: {ozet['eksik_' + a]:6,}  bos: {ozet['bos_' + a]:6,}")
print(f"Kusurlu satir (metin)   : {kusurlu_sayi:,}")
print(f"Karantina (sema kurali) : {karantina_sayi:,}  "
      f"{'(esit, tutarli)' if karantina_sayi == kusurlu_sayi else '(FARKLI, incele!)'}")
print(f"Temiz satirda tekrar    : {tekrar_sayi:,}")
print(f"Temiz tekil kayit       : {tekil_sayi:,}")
print(f"Toplam kontrol          : {karantina_sayi:,} + {tekrar_sayi:,} + {tekil_sayi:,} = "
      f"{karantina_sayi + tekrar_sayi + tekil_sayi:,} (ham {toplam:,})")
csv_yaz("kirli_veri.csv", ["kusur", "alan", "kayit_sayisi", "oran_yuzde", "islem"], satirlar)
isaretli.unpersist()

# ───────────────────────────── 2. Grafik verisi: toplu soru sonuçları
print("\n=========== GRAFIK VERISI ===========")
q1 = spark.read.parquet("s3a://tablolar/satis/toplu_q1_kategori_marka")
q1_kol = ["kategori", "marka", "satis_adedi", "iade_adedi", "net_ciro_tl", "iade_orani_yuzde"]
csv_yaz("toplu_q1.csv", q1_kol,
        [[r[c] for c in q1_kol] for r in q1.orderBy(F.desc("net_ciro_tl")).collect()])

q2m = spark.read.parquet("s3a://tablolar/satis/toplu_q2_magaza_verimlilik")
q2m_kol = ["magaza_id", "sehir", "metrekare", "gunluk_ort_ciro_tl", "gunluk_m2_verimliligi_tl", "iade_orani_yuzde"]
csv_yaz("toplu_q2_magaza.csv", q2m_kol,
        [[r[c] for c in q2m_kol] for r in q2m.orderBy("magaza_id").collect()])

q2s = spark.read.parquet("s3a://tablolar/satis/toplu_q2_sehir_ozet")
q2s_kol = ["sehir", "magaza_sayisi", "toplam_net_ciro_tl", "iade_orani_yuzde"]
csv_yaz("toplu_q2_sehir.csv", q2s_kol,
        [[r[c] for c in q2s_kol] for r in q2s.orderBy(F.desc("toplam_net_ciro_tl")).collect()])

# ───────────────────────────── 3. (İsteğe bağlı) akış hattının çıktısı: 5 dk pencere başına olay
try:
    akis = spark.read.format("delta").load("s3a://tablolar/satis/akis_kritik_stok")
    pencere = (akis.groupBy("pencere_baslangic")
               .agg(F.sum("olay_sayisi").alias("olay_sayisi"))
               .orderBy("pencere_baslangic").collect())
    csv_yaz("akis_olay_sayisi.csv", ["pencere_baslangic", "olay_sayisi"],
            [[r["pencere_baslangic"].isoformat(), r["olay_sayisi"]] for r in pencere])
except Exception as e:  # akış hattı henüz S3'e yazmadıysa grafik atlanır
    print(f"  akis tablosu okunamadi, akis grafigi atlanacak ({type(e).__name__})")

spark.stop()
