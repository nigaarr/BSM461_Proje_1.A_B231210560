# -*- coding: utf-8 -*-
"""AKIŞ HATTI (Z8) — Kafka 'satislar' → Spark Structured Streaming → Delta tabloları.

Çalıştırma (iki ayrı terminalde):
  1) docker compose exec araclar python araclar/uretici.py --grup B231210560 --sablon satis --hiz 50
  2) docker compose exec spark spark-submit akis_sorular.py --cikti s3 --sure 300

Akış Sorusu 1 — 5 dakikalık pencerede güncel stoğu kritik eşiğin (20 adet) altına düşen mağaza-ürün ikilileri.
Akış Sorusu 2 — mağaza bazında saatlik net ciro (satış − iade) ve en yüksek ciroya ulaşan mağazalar.

Teslim garantisi (tam bir kez) üç parçadan oluşur:
  1. Checkpoint S3'te (s3a://tablolar/checkpoint/...) → iş yeniden başlayınca Kafka ofsetinden devam eder.
  2. Her mikro-yığın Delta tablosuna MERGE ile yazılır (anahtar: pencere + mağaza [+ ürün]) → aynı yığın
     yeniden işlense bile sonuç ikinci kez eklenmez, üzerine yazılır (idempotent, atomik commit).
  3. Üreticinin bilerek iki kez gönderdiği olaylar watermark destekli dropDuplicates ile elenir.
"""
import argparse
import json
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from delta.tables import DeltaTable

ap = argparse.ArgumentParser()
ap.add_argument("--cikti", default="s3", choices=["konsol", "s3"],
                help="konsol: yalnızca ekrana yaz · s3: Delta tablolarına MERGE et")
ap.add_argument("--sure", type=int, default=0,
                help="saniye cinsinden çalışma süresi; 0 = durdurulana kadar (Ctrl+C)")
ap.add_argument("--watermark", default="2 minutes", help="watermark süresi (geç veri deneyi için)")
ap.add_argument("--konu", default="satislar", help="Kafka konusu (kırılma deneyi ayrı konu kullanır)")
ap.add_argument("--kok", default="s3a://tablolar",
                help="çıktı tabloları ve checkpoint kökü (kırılma deneyi asıl tabloları bozmasın diye)")
ap.add_argument("--sifirla", action="store_true",
                help="başlamadan önce bu kökteki checkpoint ve akış tablolarını sil (konu silinip yeniden "
                     "oluşturulduysa eski ofsetler geçersizdir; deneyler temiz başlasın diye)")
ap.add_argument("--ilerleme", default=None,
                help="her mikro-yığının ilerleme özetini (girdi, hız, gecikme, geride kalan ofset) JSONL olarak ekle")
a = ap.parse_args()

KRITIK_ESIK = 20
CHECKPOINT = f"{a.kok}/checkpoint/satis"
TABLO_Q1 = f"{a.kok}/satis/akis_kritik_stok"
TABLO_Q2 = f"{a.kok}/satis/akis_saatlik_ciro"

spark = SparkSession.builder.appName("BSM461_Akis_Sorulari").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

if a.sifirla:
    for yol in (CHECKPOINT, TABLO_Q1, TABLO_Q2):
        p = spark._jvm.org.apache.hadoop.fs.Path(yol)
        fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
        if fs.exists(p):
            fs.delete(p, True)
            print(f"silindi: {yol}", flush=True)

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

# İlk çalıştırmada konunun başından okur; yeniden başlatmada checkpoint'teki ofset bu ayarı geçersiz kılar.
ham_akis = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", a.konu)
    .option("startingOffsets", "earliest")
    .load())

gecerli = (
    F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull() &
    F.col("magaza_id").isNotNull() & F.col("urun_id").isNotNull() &
    F.col("adet").isNotNull() & (F.col("adet") > 0) &
    F.col("birim_fiyat").isNotNull() & (F.col("birim_fiyat") > 0) &
    F.col("tur").isin("satis", "iade", "stok_girisi")
)

olaylar = (ham_akis
    .select(F.from_json(F.col("value").cast("string"), sema).alias("d"))
    .select("d.*")
    .filter(gecerli)
    .withColumn("event_time", F.to_timestamp("olay_zamani"))
    .withWatermark("event_time", a.watermark)
    .dropDuplicates(["siparis_id", "event_time"]))


def delta_merge(batch_df, yol, anahtarlar):
    """Mikro-yığını Delta tablosuna anahtar üzerinden MERGE eder (yoksa oluşturur)."""
    if DeltaTable.isDeltaTable(spark, yol):
        kosul = " AND ".join(f"h.{k} = y.{k}" for k in anahtarlar)
        (DeltaTable.forPath(spark, yol).alias("h")
            .merge(batch_df.alias("y"), kosul)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    else:
        batch_df.write.format("delta").mode("overwrite").save(yol)


# ── AKIŞ SORUSU 1: 5 dakikalık pencerede kritik stok ─────────────────────────
pencere_stok = (olaylar
    .withColumn("stok_farki",
                F.when(F.col("tur") == "satis", -F.col("adet"))
                 .when(F.col("tur").isin("iade", "stok_girisi"), F.col("adet"))
                 .otherwise(0))
    .groupBy(F.window("event_time", "5 minutes"), "magaza_id", "urun_id")
    .agg(F.sum("stok_farki").alias("net_stok_degisimi"),
         F.count("*").alias("olay_sayisi")))          # watermark deneyinde "sayıma giren olay" toplamı


def kritik_stok_isle(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    sonuc = (batch_df
        .join(F.broadcast(baslangic_stok), on="urun_id", how="inner")  # stok dosyası: urun_id,baslangic_stok (ürün başına)
        .withColumn("guncel_stok", F.col("baslangic_stok") + F.col("net_stok_degisimi"))
        .withColumn("kritik", F.col("guncel_stok") < KRITIK_ESIK)
        .join(F.broadcast(urunler), on="urun_id", how="left")
        .join(F.broadcast(magazalar), on="magaza_id", how="left")
        .select(F.col("window.start").alias("pencere_baslangic"),
                F.col("window.end").alias("pencere_bitis"),
                "magaza_id", "sehir", "urun_id", "kategori", "marka",
                "baslangic_stok", "net_stok_degisimi", "guncel_stok", "kritik", "olay_sayisi"))
    print(f"\n=== [Yığın {batch_id}] AKIŞ SORUSU 1: Kritik stok (< {KRITIK_ESIK}) ===")
    sonuc.filter("kritik").orderBy("guncel_stok").show(10, truncate=False)
    if a.cikti == "s3":
        # Kritik olmayan satırlar da yazılır: pencere sonradan eşiğin üstüne çıkarsa satır güncellenir.
        delta_merge(sonuc, TABLO_Q1, ["pencere_baslangic", "magaza_id", "urun_id"])


# ── AKIŞ SORUSU 2: mağaza bazında saatlik net ciro ───────────────────────────
saatlik_ciro = (olaylar
    .filter(F.col("tur").isin("satis", "iade"))
    .withColumn("net_tutar",
                F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
                 .otherwise(-F.col("adet") * F.col("birim_fiyat")))
    .groupBy(F.window("event_time", "1 hour"), "magaza_id")
    .agg(F.count("*").alias("islem_sayisi"),
         F.round(F.sum("net_tutar"), 2).alias("saatlik_net_ciro_tl")))


def saatlik_ciro_isle(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    sonuc = (batch_df
        .join(F.broadcast(magazalar), on="magaza_id", how="left")
        .select(F.col("window.start").alias("saat_baslangic"),
                F.col("window.end").alias("saat_bitis"),
                "magaza_id", "sehir", "islem_sayisi", "saatlik_net_ciro_tl"))
    print(f"\n=== [Yığın {batch_id}] AKIŞ SORUSU 2: Saatlik net ciro (ilk 5 mağaza) ===")
    sonuc.orderBy(F.desc("saatlik_net_ciro_tl")).show(5, truncate=False)
    if a.cikti == "s3":
        delta_merge(sonuc, TABLO_Q2, ["saat_baslangic", "magaza_id"])


q1 = (pencere_stok.writeStream.outputMode("update")
      .foreachBatch(kritik_stok_isle)
      .option("checkpointLocation", f"{CHECKPOINT}/q1")
      .trigger(processingTime="30 seconds")       # 120 sn uyarı sınırının altında
      .start())

q2 = (saatlik_ciro.writeStream.outputMode("update")
      .foreachBatch(saatlik_ciro_isle)
      .option("checkpointLocation", f"{CHECKPOINT}/q2")
      .trigger(processingTime="30 seconds")
      .start())

print(f"Akış sorguları başladı (konu={a.konu}, watermark={a.watermark}, çıktı={a.cikti}, "
      f"süre={'sınırsız' if a.sure == 0 else str(a.sure) + ' sn'}).", flush=True)


def ilerleme_yaz(q, ad, son):
    """Yeni bir mikro-yığın bittiyse özetini yazar (Z11 kırılma deneyinin kanıtı)."""
    p = q.lastProgress
    if not p or p["batchId"] == son.get(ad):
        return
    son[ad] = p["batchId"]
    m = (p["sources"][0].get("metrics") or {}) if p.get("sources") else {}
    kayit = {"saat": time.strftime("%H:%M:%S"), "sorgu": ad, "yigin": p["batchId"],
             "girdi_satir": p.get("numInputRows"),
             "girdi_hiz": round(p.get("inputRowsPerSecond") or 0, 1),
             "islem_hiz": round(p.get("processedRowsPerSecond") or 0, 1),
             "sure_ms": (p.get("durationMs") or {}).get("triggerExecution"),
             "geride_kalan_max": m.get("maxOffsetsBehindLatest"),
             "watermark": (p.get("eventTime") or {}).get("watermark")}
    print("ILERLEME " + json.dumps(kayit, ensure_ascii=False), flush=True)
    if a.ilerleme:
        with open(a.ilerleme, "a", encoding="utf-8") as f:
            f.write(json.dumps(kayit, ensure_ascii=False) + "\n")


baslangic, son, hata = time.time(), {}, False
try:
    while q1.isActive and q2.isActive:
        if a.sure and time.time() - baslangic >= a.sure:
            break
        time.sleep(5)
        ilerleme_yaz(q1, "q1", son)
        ilerleme_yaz(q2, "q2", son)
except KeyboardInterrupt:
    pass
finally:
    for ad, q in (("q1", q1), ("q2", q2)):
        if q.exception() is not None:
            hata = True
            print(f"HATA {ad} ({time.strftime('%H:%M:%S')}): {q.exception()}", flush=True)
        q.stop()
spark.stop()
sys.exit(1 if hata else 0)
