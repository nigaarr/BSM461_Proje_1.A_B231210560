# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Kafka -> Spark Structured Streaming -> Pencere + Watermark -> Çıktı."""
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3"],
                help="konsol: ekrana yaz · s3: nesne deposuna (s3a://) yaz")
a = ap.parse_args()

KONU = {"log": "web-loglari", "satis": "satislar", "iot": "sensorler", "haber": "haberler"}[a.sablon]

SEMA = {
    "log":   "olay_zamani STRING, ip STRING, yontem STRING, yol STRING, durum INT, bayt LONG, sure_ms DOUBLE, ajan STRING",
    "satis": "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING",
    "iot":   "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE",
    "haber": "olay_zamani STRING, haber_id STRING, kaynak STRING, kategori STRING, baslik STRING, metin STRING",
}[a.sablon]

spark = SparkSession.builder.appName(f"akis-{a.sablon}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", KONU)
       .option("startingOffsets", "latest")
       .load())

olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                      F.col("timestamp").alias("islem_zamani"))
              .select("o.*", "islem_zamani")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
              .filter(F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull()))

# 1) Önce watermark, sonra tekilleştirme (State Store şişmesini önlemek için)
tekil_olaylar = (olaylar
                 .withWatermark("olay_zamani", "2 minutes")
                 .dropDuplicates(["siparis_id", "olay_zamani"]))

# Akış Q1 (5 dk pencere): Mağaza-ürün bazında net stok değişimi
stok_akisi = (tekil_olaylar
              .groupBy(
                  F.window("olay_zamani", "5 minutes"),
                  F.col("magaza_id"),
                  F.col("urun_id")
              )
              .agg(
                  F.sum(
                      F.when(F.col("tur") == "stok_girisi", F.col("adet"))
                       .when(F.col("tur") == "iade", F.col("adet"))
                       .otherwise(-F.col("adet"))
                  ).alias("net_stok_degisimi")
              ))

# Akış Q2 (1 saat pencere): Mağaza bazında net ciro (satış - iade)
ciro_akisi = (tekil_olaylar
              .groupBy(
                  F.window("olay_zamani", "1 hour"),
                  F.col("magaza_id")
              )
              .agg(
                  F.sum(
                      F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
                       .when(F.col("tur") == "iade", -(F.col("adet") * F.col("birim_fiyat")))
                       .otherwise(F.lit(0.0))
                  ).alias("saatlik_net_ciro")
              ))

if a.cikti == "konsol":
    q1 = (stok_akisi.writeStream.outputMode("update").format("console")
          .option("truncate", False).option("numRows", 20)
          .trigger(processingTime="10 seconds").start())
    q2 = (ciro_akisi.writeStream.outputMode("update").format("console")
          .option("truncate", False).option("numRows", 20)
          .trigger(processingTime="10 seconds").start())
    spark.streams.awaitAnyTermination()
else:
    q1 = (stok_akisi.writeStream.outputMode("append").format("parquet")
          .option("path", f"s3a://islenmis/akis/{a.sablon}/stok_5dk/")
          .option("checkpointLocation", f"s3a://islenmis/_checkpoint/{a.sablon}/stok_5dk/")
          .trigger(processingTime="30 seconds").start())
    q2 = (ciro_akisi.writeStream.outputMode("append").format("parquet")
          .option("path", f"s3a://islenmis/akis/{a.sablon}/ciro_1sa/")
          .option("checkpointLocation", f"s3a://islenmis/_checkpoint/{a.sablon}/ciro_1sa/")
          .trigger(processingTime="30 seconds").start())
    spark.streams.awaitAnyTermination()
