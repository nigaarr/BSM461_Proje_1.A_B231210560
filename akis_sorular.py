import time
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.sql import functions as F

spark = (SparkSession.builder
    .appName("BSM461_Adim7_Akis_Sorulari")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Olay Semasi
sema = StructType([
    StructField("olay_zamani", StringType(), True),
    StructField("siparis_id", StringType(), True),
    StructField("magaza_id", IntegerType(), True),
    StructField("urun_id", IntegerType(), True),
    StructField("adet", IntegerType(), True),
    StructField("birim_fiyat", DoubleType(), True),
    StructField("tur", StringType(), True),
])

# Baslangic Stok ve Boyut Tablolari
baslangic_stok = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/satis_baslangic_stok.csv")
urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv")
magazalar = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/magazalar.csv")

# Kafka'dan Akis Okuma
ham_akis = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "satislar")
    .option("startingOffsets", "earliest")
    .load())

olaylar = (ham_akis
    .select(F.from_json(F.col("value").cast("string"), sema).alias("d"))
    .select("d.*")
    .filter(
        F.col("olay_zamani").isNotNull() &
        F.col("siparis_id").isNotNull() &
        F.col("magaza_id").isNotNull() &
        F.col("urun_id").isNotNull() &
        F.col("adet").isNotNull() & (F.col("adet") > 0) &
        F.col("birim_fiyat").isNotNull() & (F.col("birim_fiyat") > 0) &
        F.col("tur").isin("satis", "iade", "stok_girisi")
    )
    .withColumn("event_time", F.to_timestamp("olay_zamani"))
    .withWatermark("event_time", "2 minutes")
    .dropDuplicates(["siparis_id", "event_time"])
)

# AKIS SORUSU 1: Son 5 dakikalik pencerede kritik stok (< 20) altina dusenler
stok_degisim = olaylar.withColumn(
    "stok_farki",
    F.when(F.col("tur") == "satis", -F.col("adet"))
     .when(F.col("tur").isin("iade", "stok_girisi"), F.col("adet"))
     .otherwise(0)
)

pencere_stok = (stok_degisim
    .groupBy(F.window("event_time", "5 minutes"), "magaza_id", "urun_id")
    .agg(F.sum("stok_farki").alias("net_stok_degisimi"))
)

def kritik_stok_isle(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    sonuc = (batch_df
        .join(F.broadcast(baslangic_stok), on=["magaza_id", "urun_id"], how="inner")
        .withColumn("guncel_stok", F.col("baslangic_stok") + F.col("net_stok_degisimi"))
        .filter(F.col("guncel_stok") < 20)
        .join(F.broadcast(urunler), on="urun_id", how="left")
        .join(F.broadcast(magazalar), on="magaza_id", how="left")
        .select(
            F.col("window.start").alias("pencere_baslangic"),
            F.col("window.end").alias("pencere_bitis"),
            "magaza_id", "sehir", "urun_id", "kategori", "marka",
            "baslangic_stok", "net_stok_degisimi", "guncel_stok"
        )
        .orderBy("guncel_stok")
    )
    print(f"\n=== [Batch {batch_id}] AKIS SORUSU 1: Kritik Stok (< 20) Uyarilari ===")
    sonuc.show(10, truncate=False)
    sonuc.write.mode("overwrite").parquet("s3a://tablolar/satis/akis_kritik_stok")

# AKIS SORUSU 2: Magaza bazinda saatlik net ciro ve ilk 5 magaza
saatlik_ciro = (olaylar
    .filter(F.col("tur").isin("satis", "iade"))
    .withColumn("net_tutar", F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
                               .otherwise(-F.col("adet") * F.col("birim_fiyat")))
    .groupBy(F.window("event_time", "1 hour"), "magaza_id")
    .agg(
        F.count("*").alias("islem_sayisi"),
        F.round(F.sum("net_tutar"), 2).alias("saatlik_net_ciro_tl")
    )
)

def saatlik_ciro_isle(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    sonuc = (batch_df
        .join(F.broadcast(magazalar), on="magaza_id", how="left")
        .select(
            F.col("window.start").alias("saat_baslangic"),
            F.col("window.end").alias("saat_bitis"),
            "magaza_id", "sehir", "islem_sayisi", "saatlik_net_ciro_tl"
        )
        .orderBy(F.desc("saatlik_net_ciro_tl"))
    )
    print(f"\n=== [Batch {batch_id}] AKIS SORUSU 2: Saatlik Net Ciro (Ilk 5 Magaza) ===")
    sonuc.show(5, truncate=False)
    sonuc.write.mode("overwrite").parquet("s3a://tablolar/satis/akis_saatlik_ciro")

q1 = (pencere_stok.writeStream
    .outputMode("update")
    .foreachBatch(kritik_stok_isle)
    .option("checkpointLocation", "/tmp/chk_q1")
    .start())

q2 = (saatlik_ciro.writeStream
    .outputMode("update")
    .foreachBatch(saatlik_ciro_isle)
    .option("checkpointLocation", "/tmp/chk_q2")
    .start())

print("Akis sorgulari baslatildi (45 saniye boyunca mikro-yiginlar islenecek)...")
time.sleep(45)
q1.stop()
q2.stop()
print("Akis islemi tamamlandi ve sonuclar S3 tablolarina kaydedildi.")
spark.stop()
