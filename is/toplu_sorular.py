import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder
    .appName("BSM461_Adim7_Toplu_Sorular")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("s3a://islenmis/satis/temiz")

print("=================================================================")
print("TOPLU SORU 1: Kategori & Marka Bazinda Satis Hacmi ve Iade Orani")
print("=================================================================")
t0 = time.time()
q1_df = (df
    .filter(F.col("tur").isin("satis", "iade"))
    .groupBy("kategori", "marka")
    .agg(
        F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adedi"),
        F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adedi"),
        F.round(F.sum(F.when(F.col("tur") == "satis", F.col("tutar")).otherwise(0)), 2).alias("brut_ciro_tl"),
        F.round(F.sum(F.when(F.col("tur") == "iade", F.col("tutar")).otherwise(0)), 2).alias("iade_tutari_tl")
    )
    .withColumn("net_ciro_tl", F.round(F.col("brut_ciro_tl") - F.col("iade_tutari_tl"), 2))
    .withColumn("iade_orani_yuzde", F.round((F.col("iade_adedi") / F.col("satis_adedi")) * 100, 2))
)

print("\n--- En Yuksek Net Ciroya Sahip Ilk 10 Kategori-Marka ---")
q1_df.orderBy(F.desc("net_ciro_tl")).show(10, truncate=False)

print("--- En Yuksek Iade Oranina Sahip Ilk 10 Kategori-Marka ---")
q1_df.orderBy(F.desc("iade_orani_yuzde")).show(10, truncate=False)

q1_df.write.mode("overwrite").parquet("s3a://tablolar/satis/toplu_q1_kategori_marka")
print(f"Toplu Soru 1 Suresi: {time.time() - t0:.2f} sn\n")

print("=================================================================")
print("TOPLU SORU 2: Magaza m2 Verimliligi ve Sehir Bazli Iade Oranlari")
print("=================================================================")
t1 = time.time()
q2_magaza_df = (df
    .filter(F.col("tur").isin("satis", "iade"))
    .groupBy("magaza_id", "sehir", "metrekare")
    .agg(
        F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adedi"),
        F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adedi"),
        F.round(F.sum(F.when(F.col("tur") == "satis", F.col("tutar")).otherwise(-F.col("tutar"))), 2).alias("toplam_net_ciro_tl")
    )
    .withColumn("gunluk_ort_ciro_tl", F.round(F.col("toplam_net_ciro_tl") / 14.0, 2))
    .withColumn("gunluk_m2_verimliligi_tl", F.round(F.col("gunluk_ort_ciro_tl") / F.col("metrekare"), 2))
    .withColumn("iade_orani_yuzde", F.round((F.col("iade_adedi") / F.col("satis_adedi")) * 100, 2))
    .orderBy(F.desc("gunluk_m2_verimliligi_tl"))
)

print("\n--- Magaza Bazinda m2 Verimliligi Siralamasi (Ilk 10) ---")
q2_magaza_df.show(10, truncate=False)

q2_sehir_df = (df
    .filter(F.col("tur").isin("satis", "iade"))
    .groupBy("sehir")
    .agg(
        F.countDistinct("magaza_id").alias("magaza_sayisi"),
        F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adedi"),
        F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adedi"),
        F.round(F.sum(F.when(F.col("tur") == "satis", F.col("tutar")).otherwise(-F.col("tutar"))), 2).alias("toplam_net_ciro_tl")
    )
    .withColumn("iade_orani_yuzde", F.round((F.col("iade_adedi") / F.col("satis_adedi")) * 100, 2))
    .orderBy(F.desc("toplam_net_ciro_tl"))
)

print("--- Sehir Bazinda Ciro ve Iade Oranlari ---")
q2_sehir_df.show(20, truncate=False)

q2_magaza_df.write.mode("overwrite").parquet("s3a://tablolar/satis/toplu_q2_magaza_verimlilik")
q2_sehir_df.write.mode("overwrite").parquet("s3a://tablolar/satis/toplu_q2_sehir_ozet")
print(f"Toplu Soru 2 Suresi: {time.time() - t1:.2f} sn")

spark.stop()
