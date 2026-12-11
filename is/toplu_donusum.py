import csv
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.sql import functions as F

spark = (SparkSession.builder
    .appName("BSM461_Adim6_JSONL_vs_Parquet")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# 1. Ham Sema (Kirli kayitlari yakalamak icin esnek okuma)
sema = StructType([
    StructField("olay_zamani", StringType(), True),
    StructField("siparis_id", StringType(), True),
    StructField("magaza_id", IntegerType(), True),
    StructField("urun_id", IntegerType(), True),
    StructField("adet", IntegerType(), True),
    StructField("birim_fiyat", DoubleType(), True),
    StructField("tur", StringType(), True),
])

def olcum_ekle(satirlar, kaynak):
    """kanit/olcumler.csv'ye [Bilesen, Metrik, Tekrar, Sonuc, Birim] satırları + Kaynak sütunu ekler."""
    yol = "/kit/kanit/olcumler.csv"
    yeni = not os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["Bilesen", "Metrik", "Tekrar", "Sonuc", "Birim", "Kaynak"])
        w.writerows([list(s) + [f"{kaynak} {time.strftime('%Y-%m-%d %H:%M')}"] for s in satirlar])


print("--- 1. HAM JSONL OKUMA VE SORGU HIZI OLCUMU ---")
t0 = time.time()
ham_df = spark.read.schema(sema).json("s3a://ham/satis/*/*.jsonl")
json_sorgu = (ham_df
    .filter(F.col("tur").isin("satis", "iade") & F.col("birim_fiyat").isNotNull())
    .groupBy("magaza_id", "tur")
    .agg(F.count("*").alias("islem_sayisi"), F.sum(F.col("adet") * F.col("birim_fiyat")).alias("toplam_tutar"))
    .collect())
t_json = time.time() - t0
print(f"JSONL Okuma + Gruplama Sorgu Suresi: {t_json:.2f} saniye")

# 2. Veri Temizleme ve Karantina Ayrimi
print("\n--- 2. VERI TEMIZLEME, TEKILLESTIRME VE BOYUT JOIN ---")
# coalesce(..., False): tur bos (null) iken isin() null doner; ~null da null oldugundan
# o kayitlar hem kirli hem temiz filtresinden dusup "tekrar" sayisina karisiyordu.
gecerli_kosul = F.coalesce(
    F.col("olay_zamani").isNotNull() &
    F.col("siparis_id").isNotNull() &
    F.col("magaza_id").isNotNull() &
    F.col("urun_id").isNotNull() &
    F.col("adet").isNotNull() & (F.col("adet") > 0) &
    F.col("birim_fiyat").isNotNull() & (F.col("birim_fiyat") > 0) &
    F.col("tur").isin("satis", "iade", "stok_girisi"),
    F.lit(False))

kirli_df = ham_df.filter(~gecerli_kosul)
temiz_ham_df = ham_df.filter(gecerli_kosul)

toplam_ham_sayisi = ham_df.count()
kirli_sayisi = kirli_df.count()
tekil_df = temiz_ham_df.dropDuplicates(["siparis_id"])
tekil_sayisi = tekil_df.count()
tekrar_sayisi = (toplam_ham_sayisi - kirli_sayisi) - tekil_sayisi

# Boyut tablolari ile zenginlestirme
urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv")
magazalar = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/magazalar.csv")

zengin_df = (tekil_df
    .join(F.broadcast(urunler), on="urun_id", how="left")
    .join(F.broadcast(magazalar), on="magaza_id", how="left")
    .withColumn("tarih", F.to_date(F.col("olay_zamani")))
    .withColumn("tutar", F.round(F.col("adet") * F.col("birim_fiyat"), 2))
)

print(f"Toplam Ham Kayit : {toplam_ham_sayisi:,}")
print(f"Kirli Kayit      : {kirli_sayisi:,} (Karantinaya ayrildi)")
print(f"Tekrar Kayit     : {tekrar_sayisi:,} (Elendi)")
print(f"Temiz Tekil Kayit: {tekil_sayisi:,}")

# 3. Parquet (Snappy) Yazimi
print("\n--- 3. PARQUET FORMATINDA S3'E YAZIM ---")
t_yaz_bas = time.time()
kirli_df.write.mode("overwrite").parquet("s3a://islenmis/satis/kirli_kayitlar")
# Küçük dosya birleştirme (Z4): repartition("tarih") her tarih klasörüne tek dosya yazar
# (önceki çalıştırmada 14 tarih x 8 görev = 112 dosya, ortalama 0,63 MiB idi).
zengin_df.repartition("tarih").write.mode("overwrite").partitionBy("tarih").parquet("s3a://islenmis/satis/temiz")
t_yaz = time.time() - t_yaz_bas
print(f"Parquet Yazim Suresi: {t_yaz:.2f} saniye")

# 4. Parquet Sorgu Hizi Olcumu (Ayni analitik sorgu)
print("\n--- 4. PARQUET SORGU HIZI OLCUMU ---")
t1 = time.time()
pq_df = spark.read.parquet("s3a://islenmis/satis/temiz")
pq_sorgu = (pq_df
    .filter(F.col("tur").isin("satis", "iade"))
    .groupBy("magaza_id", "tur")
    .agg(F.count("*").alias("islem_sayisi"), F.sum("tutar").alias("toplam_tutar"))
    .collect())
t_pq = time.time() - t1
print(f"Parquet Okuma + Gruplama Sorgu Suresi: {t_pq:.2f} saniye (Hizlanma: {t_json / max(t_pq, 0.01):.2f}x)")

# 5. Depolama Boyutu ve Dosya Sayisi Karsilastirmasi (Spark Hadoop FileSystem API - boto3 gerektirmez)
def s3_boyut_ve_sayi(s3_yol, uzanti):
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI(s3_yol)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)
    path = jvm.org.apache.hadoop.fs.Path(s3_yol)
    toplam_bayt = 0
    dosya_sayisi = 0
    it = fs.listFiles(path, True)
    while it.hasNext():
        dosya = it.next()
        isim = dosya.getPath().getName()
        if dosya.isFile() and isim.endswith(uzanti):
            toplam_bayt += dosya.getLen()
            dosya_sayisi += 1
    return toplam_bayt / (1024**2), dosya_sayisi

ham_mb, ham_dosya = s3_boyut_ve_sayi("s3a://ham/satis", ".jsonl")
pq_mb, pq_dosya = s3_boyut_ve_sayi("s3a://islenmis/satis/temiz", ".parquet")
ort_pq_mb = pq_mb / pq_dosya if pq_dosya > 0 else 0

print("\n================ ADIM 6 OZET SONUCLAR ================")
print(f"Ham JSONL Boyutu   : {ham_mb:.2f} MB ({ham_dosya} dosya)")
print(f"Temiz Parquet Boyut: {pq_mb:.2f} MB ({pq_dosya} dosya, ort. {ort_pq_mb:.2f} MB/dosya)")
print(f"Depolama Tasarrufu : %{(1 - pq_mb/ham_mb)*100:.1f}")
print(f"JSONL Sorgu Suresi : {t_json:.2f} sn")
print(f"Parquet Sorgu Sure : {t_pq:.2f} sn ({t_json / max(t_pq, 0.01):.2f}x daha hizli)")
print("======================================================")
olcum_ekle([
    ["Z1_Olcek", "ham_satir", 1, toplam_ham_sayisi, "olay"],
    ["Z1_Olcek", "ham_jsonl_boyut", 1, round(ham_mb, 2), "MiB"],
    ["Z1_Olcek", "olay_basina_bayt", 1, round(ham_mb * 1024 ** 2 / toplam_ham_sayisi), "bayt"],
    ["Z2_Bicim", "jsonl_sorgu_sn", 1, round(t_json, 2), "saniye"],
    ["Z2_Bicim", "parquet_sorgu_sn", 1, round(t_pq, 2), "saniye"],
    ["Z2_Bicim", "parquet_hizlanma", 1, round(t_json / max(t_pq, 0.01), 2), "kat"],
    ["Z2_Bicim", "temiz_parquet_snappy_boyut", 1, round(pq_mb, 2), "MiB"],
    ["Z2_Bicim", "depolama_tasarrufu", 1, round((1 - pq_mb / ham_mb) * 100, 1), "yuzde"],
    ["Z2_Bicim", "parquet_yazim_sn", 1, round(t_yaz, 2), "saniye"],
    ["Z4_NesneDeposu", "ham_jsonl_dosya_sayisi", 1, ham_dosya, "dosya"],
    ["Z4_NesneDeposu", "temiz_parquet_dosya_sayisi", 1, pq_dosya, "dosya"],
    ["Z4_NesneDeposu", "temiz_parquet_ort_dosya", 1, round(ort_pq_mb, 2), "MiB"],
    ["Z10_Kalite", "kirli_kayit", 1, kirli_sayisi, "kayit"],
    ["Z10_Kalite", "tekrar_kayit", 1, tekrar_sayisi, "kayit"],
    ["Z10_Kalite", "temiz_tekil_kayit", 1, tekil_sayisi, "kayit"],
], "is/toplu_donusum.py")
print("kanit/olcumler.csv guncellendi.")
spark.stop()