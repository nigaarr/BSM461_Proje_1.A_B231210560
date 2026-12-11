# -*- coding: utf-8 -*-
"""Adım 10 (Z7) — Tablo biçimi: Delta Lake sürümleri, zaman yolculuğu ve yarıda kesme deneyi.

Girdi elle yazılmış örnek değil, Adım 6'nın gerçek çıktısıdır: s3a://islenmis/satis/temiz (~3 milyon satır).

  --mod surum    : v0 = son gün HARİÇ toplu çıktı (overwrite) · v1 = son gün eklenir (append, "yeni gün")
                   → DESCRIBE HISTORY + versionAsOf=0 ile eski sürümü okuma
  Yarıda kesme deneyi, sırayla (--bicim delta ya da parquet):
  --mod hazirla  : temiz veriyi hedefe yazar (v0) ve satır sayısını yazdırır
  --mod kesinti  : aynı hedefin üstüne 3 kat veri yazar → ilerlemeyi görünce Ctrl+C ile KESİN
  --mod kontrol  : hedef hâlâ okunabiliyor mu, kaç satır var, klasörde kaç dosya kaldı?

Delta'da sürüm, _delta_log'a commit dosyası yazılınca oluşur; kesilen yazma commit edemez, yarım
Parquet dosyaları günlükte olmadığı için okunmaz → tablo v0'da kalır. Çıplak Parquet'te overwrite önce
eski dosyaları siler, sonra yazar; kesilirse eski veri gitmiş, yenisi yarım kalmış olur.
"""
import argparse
import csv
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

ap = argparse.ArgumentParser()
ap.add_argument("--mod", default="surum", choices=["surum", "hazirla", "kesinti", "kontrol"])
ap.add_argument("--bicim", default="delta", choices=["delta", "parquet"],
                help="yarıda kesme deneyinin hedef biçimi (Delta ile çıplak Parquet karşılaştırması)")
args = ap.parse_args()

spark = (SparkSession.builder
    .appName(f"BSM461_Adim10_{args.mod}_{args.bicim}")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

TEMIZ = "s3a://islenmis/satis/temiz"


def olcum_ekle(satirlar, kaynak):
    """kanit/olcumler.csv'ye [Bilesen, Metrik, Tekrar, Sonuc, Birim] + Kaynak satırları ekler."""
    yol = "/kit/kanit/olcumler.csv"
    yeni = not os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["Bilesen", "Metrik", "Tekrar", "Sonuc", "Birim", "Kaynak"])
        w.writerows([list(s) + [f"{kaynak} {time.strftime('%Y-%m-%d %H:%M')}"] for s in satirlar])


def klasor_dosyalari(yol):
    """Klasördeki fiziksel .parquet dosyalarını sayar (_temporary içindekiler ayrıca)."""
    p = spark._jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return 0, 0
    it = fs.listFiles(p, True)
    parquet, gecici = 0, 0
    while it.hasNext():
        ad = it.next().getPath().toString()
        if ad.endswith(".parquet"):
            parquet += 1
            if "/_temporary/" in ad:
                gecici += 1
    return parquet, gecici


if args.mod == "surum":
    yol = "s3a://tablolar/satis_delta"
    temiz = spark.read.parquet(TEMIZ)
    son_gun = temiz.agg(F.max("tarih")).first()[0]
    print(f"Kaynak: {TEMIZ} · son gün = {son_gun}")

    print("\n=== 1. Delta tablosuna ilk yazma (v0): son gün hariç ===")
    t0 = time.time()
    temiz.filter(F.col("tarih") != son_gun).write.format("delta") \
        .mode("overwrite").partitionBy("tarih").save(yol)
    print(f"v0 yazıldı ({time.time() - t0:.1f} sn)")

    print(f"\n=== 2. İkinci yazma (v1): yeni gün {son_gun} eklenir (append) ===")
    t0 = time.time()
    temiz.filter(F.col("tarih") == son_gun).write.format("delta").mode("append").save(yol)
    print(f"v1 yazıldı ({time.time() - t0:.1f} sn)")

    print("\n=== 3. DESCRIBE HISTORY ===")
    spark.sql(f"DESCRIBE HISTORY delta.`{yol}`") \
        .select("version", "timestamp", "operation", "operationParameters.mode",
                "operationMetrics.numOutputRows", "operationMetrics.numFiles") \
        .orderBy("version").show(truncate=False)

    print("=== 4. Zaman yolculuğu: versionAsOf=0 ile güncel sürümün karşılaştırması ===")
    v0 = spark.read.format("delta").option("versionAsOf", 0).load(yol)
    v1 = spark.read.format("delta").load(yol)
    n0, n1 = v0.count(), v1.count()
    g0, g1 = v0.select("tarih").distinct().count(), v1.select("tarih").distinct().count()
    print(f"versionAsOf=0 : {n0:,} satır · {g0} gün".replace(",", "."))
    print(f"güncel (v1)   : {n1:,} satır · {g1} gün".replace(",", "."))
    print(f"fark          : {n1 - n0:,} satır = {son_gun} günü".replace(",", "."))
    print(f"versionAsOf=0 içinde {son_gun} satırı: {v0.filter(F.col('tarih') == son_gun).count()}")
    v1.groupBy("tarih").count().orderBy(F.desc("tarih")).show(3)
    olcum_ekle([
        ("Z7_Delta", "v0_satir", 1, n0, "satir"),
        ("Z7_Delta", "v1_satir", 1, n1, "satir"),
        ("Z7_Delta", "v1_eklenen_gun_satir", 1, n1 - n0, "satir"),
    ], "adim10_delta.py --mod surum")

else:
    yol = f"s3a://tablolar/satis_atomik_deney_{args.bicim}"

    def yaz(df):
        if args.bicim == "delta":
            df.write.format("delta").mode("overwrite").save(yol)
        else:
            df.write.mode("overwrite").parquet(yol)

    def oku():
        return spark.read.format("delta").load(yol) if args.bicim == "delta" else spark.read.parquet(yol)

    if args.mod == "hazirla":
        yaz(spark.read.parquet(TEMIZ))
        n = oku().count()
        print(f"[{args.bicim}] v0 yazıldı. SATIR SAYISI: {n:,}".replace(",", "."))
        olcum_ekle([("Z7_Atomiklik", f"{args.bicim}_once_satir", 1, n, "satir")],
                   f"adim10_delta.py --mod hazirla --bicim {args.bicim}")

    elif args.mod == "kesinti":
        temiz = spark.read.parquet(TEMIZ)
        buyuk = temiz.unionByName(temiz).unionByName(temiz)      # 3 kat: yazma yeterince uzun sürsün
        print(f"[{args.bicim}] Üste yazma başladı (3 kat veri, {time.strftime('%H:%M:%S')}). "
              "İlerleme çubuğunu görünce Ctrl+C ile KESİN.", flush=True)
        yaz(buyuk)
        print("Yazma kesilmeden bitti; 'hazirla' adımından tekrarlayın ve daha erken kesin.")

    else:  # kontrol
        parquet, gecici = klasor_dosyalari(yol)
        print(f"[{args.bicim}] klasördeki .parquet dosyası: {parquet} (_temporary içinde: {gecici})")
        try:
            n = oku().count()
            print(f"[{args.bicim}] tablo OKUNABİLİYOR · SATIR SAYISI: {n:,}".replace(",", "."))
        except Exception as e:                                   # çıplak Parquet'te klasör boş/yarım kalabilir
            n = -1
            print(f"[{args.bicim}] tablo OKUNAMADI: {str(e).splitlines()[0][:200]}")
        satirlar = [("Z7_Atomiklik", f"{args.bicim}_kesinti_sonrasi_satir", 1, n, "satir (-1 = okunamadi)"),
                    ("Z7_Atomiklik", f"{args.bicim}_klasordeki_parquet", 1, parquet, "dosya")]
        if args.bicim == "delta":
            aktif = DeltaTable.forPath(spark, yol).detail().first()["numFiles"]
            print(f"[delta] günlükteki (aktif) dosya: {aktif} · günlükte olmayan yetim dosya: {parquet - aktif}")
            satirlar.append(("Z7_Atomiklik", "delta_yetim_dosya", 1, parquet - aktif, "dosya"))
            spark.sql(f"DESCRIBE HISTORY delta.`{yol}`") \
                .select("version", "timestamp", "operation", "operationMetrics.numOutputRows") \
                .orderBy("version").show(truncate=False)
        olcum_ekle(satirlar, f"adim10_delta.py --mod kontrol --bicim {args.bicim}")

spark.stop()
