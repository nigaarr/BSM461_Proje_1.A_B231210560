import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder
    .appName("BSM461_Adim8_Explain_ve_Gecikme")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

pq_df = spark.read.parquet("s3a://islenmis/satis/temiz")
urunler = spark.read.option("header", True).option("inferSchema", True).csv("s3a://ham/boyut/satis/urunler.csv").select("urun_id")

# Bolum budama (Partition Pruning) + Sutun budama + Broadcast Join iceren sorgu
sorgu = (pq_df
    .filter((F.col("tarih") >= "2026-11-27") & (F.col("tur") == "satis"))
    .join(F.broadcast(urunler), on="urun_id", how="inner")
    .groupBy("sehir", "kategori")
    .agg(F.sum("tutar").alias("toplam_ciro"))
)

print("================ SPARK FIZIKSEL SORGU PLANI (EXPLAIN) ================")
sorgu.explain(mode="formatted")

# Servis tablosu okuma gecikmesi (p99 < 2000 ms dogrulamasi)
sureler_ms = []
for _ in range(10):
    t0 = time.time()
    spark.read.parquet("s3a://tablolar/satis/toplu_q1_kategori_marka").orderBy(F.desc("net_ciro_tl")).limit(10).collect()
    sureler_ms.append((time.time() - t0) * 1000)

sureler_ms.sort()
print("\n================ SERVIS TABLOSU OKUMA GECIKMESI ================")
print(f"Ortalama Sure: {sum(sureler_ms)/len(sureler_ms):.2f} ms | p99 (Maks): {sureler_ms[-1]:.2f} ms (Hedef: < 2000 ms)")
spark.stop()
