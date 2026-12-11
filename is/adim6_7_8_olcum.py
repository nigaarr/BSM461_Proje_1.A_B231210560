import os
import csv
import time
import io
import contextlib
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder
    .appName("BSM461_Z2_Z3_Z5_Gercek_Olcumler")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

os.makedirs("/kit/kanit", exist_ok=True)
olcum_satirlari = []

# Mevcut temiz veriyi ve boyut tablolarini oku
df = spark.read.parquet("s3a://islenmis/satis/temiz")
urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv")
magazalar = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/magazalar.csv")

# Yardimci: Hadoop FileSystem ile S3 boyut olcumu (boto3 gerektirmez)
def s3_boyut_mb(s3_yol):
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(s3_yol)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)
    path = jvm.org.apache.hadoop.fs.Path(s3_yol)
    toplam_bayt = 0
    it = fs.listFiles(path, True)
    while it.hasNext():
        dosya = it.next()
        if dosya.isFile() and dosya.getPath().getName().endswith(".parquet"):
            toplam_bayt += dosya.getLen()
    return toplam_bayt / (1024 ** 2)

# ==============================================================================
# 1. Z2: SNAPPY vs ZSTD vs GZIP KODEK KARSILASTIRMASI
# ==============================================================================
print("\n=== 1. Z2: PARQUET KODEK KARSILASTIRMASI (SNAPPY / ZSTD / GZIP) ===")
kodekler = ["snappy", "zstd", "gzip"]
for kodek in kodekler:
    hedef_yol = f"s3a://islenmis/satis/test_kodek_{kodek}"
    
    t0 = time.time()
    df.write.mode("overwrite").option("compression", kodek).parquet(hedef_yol)
    yazma_sn = time.time() - t0
    
    boyut_mb = s3_boyut_mb(hedef_yol)
    
    # 3 tekrarli okuma + analitik sorgu ortalamasi
    okuma_sureleri = []
    for _ in range(3):
        t1 = time.time()
        (spark.read.parquet(hedef_yol)
            .filter(F.col("tur") == "satis")
            .groupBy("magaza_id", "kategori")
            .agg(F.sum("tutar").alias("ciro"))
            .collect())
        okuma_sureleri.append(time.time() - t1)
    ort_okuma_sn = sum(okuma_sureleri) / 3.0
    
    print(f"Kodek: {kodek:6s} | Boyut: {boyut_mb:6.2f} MB | Yazma: {yazma_sn:5.2f} sn | Ort. Okuma (3x): {ort_okuma_sn:5.2f} sn")
    olcum_satirlari.append(["Z2_Kodek", f"{kodek}_boyut_mb", 1, round(boyut_mb, 2), "MB"])
    olcum_satirlari.append(["Z2_Kodek", f"{kodek}_okuma_sn", 3, round(ort_okuma_sn, 2), "saniye"])

# ==============================================================================
# 2. Z3: BOLUMLEME, SICAK NOKTA (8 BOLUM DAGILIMI) VE TUZLAMA ONCESI / SONRASI
# ==============================================================================
print("\n=== 2. Z3: ADAY ANAHTARLARIN 8 BOLUME DAGILIMI VE SICAK NOKTA OLCUMU ===")
toplam_kayit = df.count()

for anahtar in ["urun_id", "magaza_id", "tarih"]:
    # En buyuk tekil anahtarin toplam icindeki payi
    en_buyuk_satir = df.groupBy(anahtar).count().orderBy(F.desc("count")).first()
    en_buyuk_pay = (en_buyuk_satir["count"] / toplam_kayit) * 100
    
    # 8 bolume hash dagilimi (en dolu bolum / ortalama bolum orani)
    bolum_dagilim = (df
        .withColumn("bolum", F.pmod(F.hash(F.col(anahtar)), F.lit(8)))
        .groupBy("bolum")
        .count()
        .collect())
    sayilar = [r["count"] for r in bolum_dagilim]
    en_dolu_ort_oran = max(sayilar) / (sum(sayilar) / 8.0)
    
    print(f"Anahtar: {anahtar:10s} | En Buyuk Pay: %{en_buyuk_pay:5.2f} ({en_buyuk_satir[anahtar]}) | En Dolu/Ort (8 bolum): {en_dolu_ort_oran:.2f}x")
    olcum_satirlari.append(["Z3_Bolumleme", f"{anahtar}_en_buyuk_anahtar_payi", 1, round(en_buyuk_pay, 2), "yuzde"])
    olcum_satirlari.append(["Z3_Bolumleme", f"{anahtar}_en_dolu_ort_orani", 1, round(en_dolu_ort_oran, 2), "kat"])

# Tuzlama (Salting) Oncesi ve Sonrasi Olcumu (urun_id icin 0..7 tuz)
df_tuzlu = df.withColumn("tuzlu_urun_id", F.concat_ws("_", F.col("urun_id"), (F.rand(42) * 8).cast("int")))
tuzlu_dagilim = (df_tuzlu
    .withColumn("bolum", F.pmod(F.hash(F.col("tuzlu_urun_id")), F.lit(8)))
    .groupBy("bolum")
    .count()
    .collect())
tuzlu_sayilar = [r["count"] for r in tuzlu_dagilim]
tuzlu_oran = max(tuzlu_sayilar) / (sum(tuzlu_sayilar) / 8.0)
print(f"Tuzlama Sonrasi (urun_id + salt 0..7) | En Dolu/Ort (8 bolum): {tuzlu_oran:.2f}x")
olcum_satirlari.append(["Z3_Bolumleme", "urun_id_tuzlama_sonrasi_oran", 1, round(tuzlu_oran, 2), "kat"])

# ==============================================================================
# 3. Z5: EXPLAIN() KAYDI VE 3 TEKRARLI PERFORMANS KARARI OLCUMU
# ==============================================================================
print("\n=== 3. Z5: PERFORMANS KARARI (ONCE vs SONRA - 3 TEKRAR) VE EXPLAIN ===")

# ONCE: Varsayilan 200 shuffle partition + Broadcast kapali (SortMergeJoin zorlamasi)
spark.conf.set("spark.sql.shuffle.partitions", "200")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

once_sureler = []
for i in range(3):
    t0 = time.time()
    (df.filter((F.col("tur") == "satis") & (F.col("tarih") >= "2026-11-27"))
        .drop("kategori", "marka", "sehir", "metrekare")
        .join(urunler, on="urun_id", how="inner")
        .join(magazalar, on="magaza_id", how="inner")
        .groupBy("sehir", "kategori")
        .agg(F.sum("tutar").alias("toplam_ciro"), F.count("*").alias("islem"))
        .orderBy(F.desc("toplam_ciro"))
        .collect())
    once_sureler.append(time.time() - t0)
ort_once = sum(once_sureler) / 3.0

# SONRA: 8 shuffle partition + BroadcastHashJoin etkin
spark.conf.set("spark.sql.shuffle.partitions", "8")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))

sonra_sorgu = (df.filter((F.col("tur") == "satis") & (F.col("tarih") >= "2026-11-27"))
    .drop("kategori", "marka", "sehir", "metrekare")
    .join(F.broadcast(urunler), on="urun_id", how="inner")
    .join(F.broadcast(magazalar), on="magaza_id", how="inner")
    .groupBy("sehir", "kategori")
    .agg(F.sum("tutar").alias("toplam_ciro"), F.count("*").alias("islem"))
    .orderBy(F.desc("toplam_ciro")))

# explain(mode="formatted") ciktisini kanit/explain-1.txt dosyasina kaydet
f_buf = io.StringIO()
with contextlib.redirect_stdout(f_buf):
    sonra_sorgu.explain(mode="formatted")
with open("/kit/kanit/explain-1.txt", "w", encoding="utf-8") as f_exp:
    f_exp.write(f_buf.getvalue())

sonra_sureler = []
for i in range(3):
    t0 = time.time()
    sonra_sorgu.collect()
    sonra_sureler.append(time.time() - t0)
ort_sonra = sum(sonra_sureler) / 3.0

print(f"Once  (200 shuffle + SortMergeJoin)   : {[round(x, 2) for x in once_sureler]} -> Ort: {ort_once:.2f} sn")
print(f"Sonra (8 shuffle + BroadcastHashJoin) : {[round(x, 2) for x in sonra_sureler]} -> Ort: {ort_sonra:.2f} sn (Hizlanma: {ort_once/ort_sonra:.2f}x)")
print("kanit/explain-1.txt basariyla kaydedildi.")

olcum_satirlari.append(["Z5_Toplu", "once_200part_sortmerge_ort_sn", 3, round(ort_once, 2), "saniye"])
olcum_satirlari.append(["Z5_Toplu", "sonra_8part_broadcast_ort_sn", 3, round(ort_sonra, 2), "saniye"])

# Tum olcumleri kanit/olcumler.csv dosyasina ekle
zaman = time.strftime("%Y-%m-%d %H:%M")
with open("/kit/kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f_csv:
    csv.writer(f_csv).writerows([s + [f"is/adim6_7_8_olcum.py {zaman}"] for s in olcum_satirlari])

print("kanit/olcumler.csv guncellendi.")
print("\nSpark UI goruntusu icin 120 sn bekleniyor: http://localhost:4040 -> Stages -> en uzun asamaya tiklayin "
      "(Summary Metrics: gorev suresi dagilimi) ve ekran goruntusunu kanit/spark_ui_2.png olarak kaydedin.")
time.sleep(120)
spark.stop()