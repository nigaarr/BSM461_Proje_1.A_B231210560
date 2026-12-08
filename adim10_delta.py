from pyspark.sql import SparkSession

# 1. Spark Oturumu Başlat (Delta Lake eklentisiyle birlikte)
spark = SparkSession.builder \
    .appName("BSM461_Adim10_DeltaLake") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.catalog.catalogs.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Delta tablo yolu 
delta_tablo_yolu = "/tmp/delta_satis_v0_v1"

print("=== 1. ADIM: Delta Tablosuna İlk Yazma ===")
# Örnek başlangıç satış verisi oluşturalım
veri_v1 = [
    ("2026-12-04", "S001", 1, 10, 150.0, "satis"),
    ("2026-12-04", "S002", 2, 5,  300.0, "satis")
]
columns = ["tarih", "siparis_id", "magaza_id", "urun_id", "birim_fiyat", "tur"]

df_v1 = spark.createDataFrame(veri_v1, columns)
df_v1.write.format("delta").mode("overwrite").save(delta_tablo_yolu)
print("Ilk surum (v0) Delta tablosuna basariyla yazildi.")

print("\n=== 2. ADIM: Delta Tablosuna İkinci Yazma (Güncelleme/Yeni Gün) ===")
veri_v2 = [
    ("2026-12-05", "S003", 1, 3,  450.0, "satis") # Yeni günün verisi ekleniyor
]
df_v2 = spark.createDataFrame(veri_v2, columns)
# Append (ekleme) modu ile tabloya yeni veri ekliyoruz
df_v2.write.format("delta").mode("append").save(delta_tablo_yolu)
print("Ikinci surum (v1) eklendi.")

print("\n=== 3. ADIM: Tablo Tarihçesi (DESCRIBE HISTORY) ===")
from delta.tables import DeltaTable
deltaTable = DeltaTable.forPath(spark, delta_tablo_yolu)
history_df = deltaTable.history()
history_df.select("version", "timestamp", "operation", "operationParameters").show(truncate=False)

print("\n=== 4. ADIM: Zaman Yolculuğu (Time Travel - Eski Sürümü Okuma) ===")
print("Surum 0 (Eski Hali):")
df_eski = spark.read.format("delta").option("versionAsOf", 0).load(delta_tablo_yolu)
df_eski.show()

print("Guncel Surum (Tum Veriler):")
df_guncel = spark.read.format("delta").load(delta_tablo_yolu)
df_guncel.show()