import argparse
from pyspark.sql import SparkSession
from delta.tables import DeltaTable

ap = argparse.ArgumentParser()
ap.add_argument("--mod", default="surum", choices=["surum", "hazirla", "kesinti", "kontrol"],
                help="surum: v0/v1 ve time travel | Ctrl+C atomiklik deneyi (Z7), sirayla: "
                     "hazirla (temiz veriden v0) -> kesinti (buyuk ustune yazma; Ctrl+C ile kesin) "
                     "-> kontrol (satir sayisi + DESCRIBE HISTORY)")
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

else:
    # Z7 deneyi: büyük bir üstüne yazma (overwrite) yarıda kesilirse okuyucu ne görür?
    # Delta'da sürüm, _delta_log'a commit dosyası yazılınca oluşur; kesilen yazma commit edemez,
    # yarım Parquet dosyaları günlükte olmadığı için okunmaz -> tablo son sağlam sürümde kalır.
    buyuk_yol = "s3a://tablolar/satis_atomik_deney"
    if args.mod == "hazirla":
        temiz = spark.read.parquet("s3a://islenmis/satis/temiz")
        temiz.write.format("delta").mode("overwrite").save(buyuk_yol)
        print("v0 yazildi. SATIR SAYISI:", spark.read.format("delta").load(buyuk_yol).count())
    elif args.mod == "kesinti":
        temiz = spark.read.parquet("s3a://islenmis/satis/temiz")
        buyuk = temiz.unionByName(temiz).unionByName(temiz)     # 3 kat: yazma yeterince uzun sürsün
        print("Uste yazma basladi (3 kat veri). Ilerlemeyi gorunce Ctrl+C ile KESIN.", flush=True)
        buyuk.write.format("delta").mode("overwrite").save(buyuk_yol)
        print("Yazma kesilmeden bitti; deneyi tekrarlayin ve daha erken kesin.")
    else:  # kontrol
        df = spark.read.format("delta").load(buyuk_yol)
        print("SATIR SAYISI:", df.count())
        DeltaTable.forPath(spark, buyuk_yol).history() \
            .select("version", "timestamp", "operation", "operationMetrics.numOutputRows").show(truncate=False)
