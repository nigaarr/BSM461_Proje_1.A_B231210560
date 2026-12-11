import time
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.sql import functions as F

spark = (SparkSession.builder
    .appName("BSM461_Adim7_Akis_Q1")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

sema = StructType([
    StructField("olay_zamani", StringType(), True),
    StructField("siparis_id", StringType(), True),
    StructField("magaza_id", IntegerType(), True),
    StructField("urun_id", IntegerType(), True),
    StructField("adet", IntegerType(), True),
    StructField("birim_fiyat", DoubleType(), True),
    StructField("tur", StringType(), True),
])

baslangic_stok = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/satis_baslangic_stok.csv")
urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv")
magazalar = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/magazalar.csv")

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
        .join(F.broadcast(baslangic_stok), on="urun_id", how="inner")  # stok dosyası yalnızca urun_id,baslangic_stok içerir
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

q1 = (pencere_stok.writeStream
    .outputMode("update")
    .foreachBatch(kritik_stok_isle)
    .option("checkpointLocation", "/tmp/chk_q1_yeni")
    .start())

time.sleep(20)
q1.stop()
spark.stop()
