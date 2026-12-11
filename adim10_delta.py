import argparse
from pyspark.sql import SparkSession
from delta.tables import DeltaTable

ap = argparse.ArgumentParser()
ap.add_argument("--mod", default="surum", choices=["surum", "kesinti"],
                help="surum: v0/v1 ve time travel · kesinti: buyuk veride Ctrl+C atomik yazma deneyi")
args = ap.parse_args()

spark = (SparkSession.builder
    .appName("BSM461_Adim10_DeltaLake")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

delta_tablo_yolu = "s3a://tablolar/satis_delta_demo"

if args.mod == "surum":
    print("=== 1. ADIM: Delta Tablosuna İlk Yazma (v0) ===")
    veri_v1 = [
        ("2026-12-04", "S001", 1, 10, 150.0, "satis"),
        ("2026-12-04", "S002", 2, 5,  300.0, "satis")
    ]
    columns = ["tarih", "siparis_id", "magaza_id", "urun_id", "birim_fiyat", "tur"]
    spark.createDataFrame(veri_v1, columns).write.format("delta").mode("overwrite").save(delta_tablo_yolu)
    print("Ilk surum (v0) Delta tablosuna basariyla yazildi.")

    print("\n=== 2. ADIM: Delta Tablosuna İkinci Yazma (v1 - Yeni Gün) ===")
    veri_v2 = [("2026-12-05", "S003", 1, 3, 450.0, "satis")]
    spark.createDataFrame(veri_v2, columns).write.format("delta").mode("append").save(delta_tablo_yolu)
    print("Ikinci surum (v1) eklendi.")

    print("\n=== 3. ADIM: Tablo Tarihçesi (DESCRIBE HISTORY) ===")
    deltaTable = DeltaTable.forPath(spark, delta_tablo_yolu)
    deltaTable.history().select("version", "timestamp", "operation", "operationParameters").show(truncate=False)

    print("\n=== 4. ADIM: Zaman Yolculuğu (versionAsOf=0) ===")
    print("Surum 0 (Eski Hali):")
    spark.read.format("delta").option("versionAsOf", 0).load(delta_tablo_yolu).show()
    print("Guncel Surum (Tum Veriler):")
    spark.read.format("delta").load(delta_tablo_yolu).show()

elif args.mod == "kesinti":
    buyuk_yol = "s3a://tablolar/satis_atomik_deney"
    df = spark.read.format("delta").load(buyuk_yol)
    print("SATIR SAYISI:", df.count())
