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

print("--- 1. HAM JSONL OKUMA VE SORGU HIZI OLCUMU ---")
t0 = time.time()
ham_df = spark.read.schema(sema).json("s3a://ham/satis/*/*.jsonl")
# JSONL uzerinde analitik sorgu (kategori/urun bazli net ciro ve adet)
json_sorgu = (ham_df
    .filter(F.col("tur").isin("satis", "iade") & F.col("birim_fiyat").isNotNull())
    .groupBy("magaza_id", "tur")
    .agg(F.count("*").alias("islem_sayisi"), F.sum(F.col("adet") * F.col("birim_fiyat")).alias("toplam_tutar"))
    .collect())
t_json = time.time() - t0
print(f"JSONL Okuma + Gruplama Sorgu Suresi: {t_json:.2f} saniye")

# 2. Veri Temizleme ve Karantina Ayrimi
print("\n--- 2. VERI TEMIZLEME, TEKILLESTIRME VE BOYUT JOIN ---")
gecerli_kosul = (
    F.col("olay_zamani").isNotNull() &
    F.col("siparis_id").isNotNull() &
    F.col("magaza_id").isNotNull() &
    F.col("urun_id").isNotNull() &
    F.col("adet").isNotNull() & (F.col("adet") > 0) &
    F.col("birim_fiyat").isNotNull() & (F.col("birim_fiyat") > 0) &
    F.col("tur").isin("satis", "iade", "stok_girisi")
)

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
zengin_df.write.mode("overwrite").partitionBy("tarih").parquet("s3a://islenmis/satis/temiz")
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

# 5. Depolama Boyutu ve Dosya Sayisi (Spark'in Hadoop FS API'si; boto3 Spark imajinda yok)
def boyut_ve_sayi(yol, uzanti):
    """Klasordeki (alt klasorler dahil) uzantisi uyan dosyalarin toplam MB'si ve sayisi."""
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    it = fs.listFiles(p, True)
    toplam, adet = 0, 0
    while it.hasNext():
        f = it.next()
        if f.getPath().getName().endswith(uzanti):
            toplam += f.getLen()
            adet += 1
    return toplam / (1024 ** 2), adet

ham_mb, ham_dosya = boyut_ve_sayi("s3a://ham/satis/", ".jsonl")
pq_mb, pq_dosya = boyut_ve_sayi("s3a://islenmis/satis/temiz/", ".parquet")

print("\n================ ADIM 6 OZET SONUCLAR ================")
print(f"Ham JSONL Boyutu   : {ham_mb:.2f} MB ({ham_dosya} dosya)")
print(f"Temiz Parquet Boyut: {pq_mb:.2f} MB ({pq_dosya} dosya, ort. {pq_mb / max(pq_dosya, 1):.2f} MB/dosya)"
      f" (Tasarruf: %{(1 - pq_mb/ham_mb)*100:.1f})")
print(f"JSONL Sorgu Suresi : {t_json:.2f} sn")
print(f"Parquet Sorgu Sure : {t_pq:.2f} sn ({t_json / max(t_pq, 0.01):.2f}x daha hizli)")
print("======================================================")
spark.stop()
