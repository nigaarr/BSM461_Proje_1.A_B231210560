# -*- coding: utf-8 -*-
"""Adım 11 (Z8) — Akış hattının sayım ölçümü: kaç olay sayıma girdi, kaçı kaçtı, kaçı iki kez sayıldı?

Kafka konusundaki HER mesajı toplu (batch) okur, akış işiyle aynı geçerlilik süzgecini ve aynı
tekilleştirme anahtarını (siparis_id + olay zamanı) uygular → "sayılması gereken" olay sayısı.
Akış işinin Delta tablosundaki olay_sayisi toplamı → "sayılan" olay sayısı. Fark:
  > 0 : watermark'tan geç kalıp atılan olaylar (geç veri deneyi)
  < 0 : iki kez sayılan olaylar (yeniden başlatma deneyinde tam bir kez bozulursa)

Kullanım (akış işi --sure ile bittikten SONRA):
  docker compose exec spark spark-submit is/adim11_akis_olcum.py --konu satislar_gec_kart \
      --kok s3a://tablolar/deney_gec_kart --etiket gec_kart --gonderilen 15000
"""
import argparse
import csv
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

ap = argparse.ArgumentParser()
ap.add_argument("--konu", required=True, help="akış işinin okuduğu Kafka konusu")
ap.add_argument("--kok", required=True, help="akış işinin --kok değeri (Delta tabloları bunun altında)")
ap.add_argument("--etiket", required=True, help="olcumler.csv'deki metrik öneki, ör. gec_kart / gec_030 / yeniden")
ap.add_argument("--gonderilen", type=int, default=None, help="üreticinin yazdığı '✓ toplam N olay' sayısı")
ap.add_argument("--watermark-dk", type=float, default=2.0, help="akış işinde kullanılan watermark (dakika)")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"BSM461_Adim11_Olcum_{a.etiket}").getOrCreate()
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
gecerli = (
    F.col("olay_zamani").isNotNull() & F.col("siparis_id").isNotNull() &
    F.col("magaza_id").isNotNull() & F.col("urun_id").isNotNull() &
    F.col("adet").isNotNull() & (F.col("adet") > 0) &
    F.col("birim_fiyat").isNotNull() & (F.col("birim_fiyat") > 0) &
    F.col("tur").isin("satis", "iade", "stok_girisi")
)

ham = (spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", a.konu)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
    .select(F.col("timestamp").alias("kafka_zamani"),
            F.from_json(F.col("value").cast("string"), sema).alias("d"))
    .select("kafka_zamani", "d.*")
    .withColumn("event_time", F.to_timestamp("olay_zamani"))
    .cache())

mesaj = ham.count()
temiz = ham.filter(gecerli)
gecerli_n = temiz.count()
tekil = temiz.dropDuplicates(["siparis_id", "event_time"])
tekil_n = tekil.count()
gecikme_sn = F.col("kafka_zamani").cast("double") - F.col("event_time").cast("double")
gec_n = tekil.filter(gecikme_sn > 30).count()                       # üretici geç olayı ≥30 sn geriye atar
wm_asan_n = tekil.filter(gecikme_sn > a.watermark_dk * 60).count()

q1 = spark.read.format("delta").load(f"{a.kok}/satis/akis_kritik_stok")
sayilan = q1.agg(F.sum("olay_sayisi")).first()[0] or 0
kacan = tekil_n - sayilan


def yuzde(x, y):
    return round(100.0 * x / y, 3) if y else 0.0


print(f"=== ADIM 11 AKIŞ ÖLÇÜMÜ · {a.etiket} · konu={a.konu} · kök={a.kok} ===")
if a.gonderilen is not None:
    print(f"Üreticinin 'gönderilen' sayısı        : {a.gonderilen:>10,}".replace(",", "."))
print(f"Kafka'daki mesaj (tekrarlar dahil)     : {mesaj:>10,}".replace(",", "."))
print(f"  kusurlu (süzgeçte atılan)            : {mesaj - gecerli_n:>10,}".replace(",", "."))
print(f"  tekrar (aynı siparis_id + zaman)     : {gecerli_n - tekil_n:>10,}".replace(",", "."))
print(f"Sayılması gereken tekil geçerli olay   : {tekil_n:>10,}".replace(",", "."))
print(f"  geç gelen (>30 sn)                   : {gec_n:>10,}  (%{yuzde(gec_n, tekil_n)})".replace(",", "."))
print(f"  gecikmesi watermark'ı ({a.watermark_dk:g} dk) aşan   : {wm_asan_n:>10,}  (%{yuzde(wm_asan_n, tekil_n)})"
      .replace(",", "."))
print(f"Akış tablosunda sayılan (olay_sayisi)  : {sayilan:>10,}".replace(",", "."))
print(f"FARK (gereken − sayılan)               : {kacan:>10,}  (%{yuzde(kacan, tekil_n)})".replace(",", "."))
if kacan > 0:
    print("→ fark > 0: bu olaylar watermark'tan sonra geldiği için pencereye girmedi (kayıp sınırı kartta %0,1).")
elif kacan < 0:
    print("→ fark < 0: bazı olaylar İKİ KEZ sayıldı (tam bir kez bozuldu).")
else:
    print("→ fark = 0: her olay sonuca tam bir kez yansıdı.")

yol = "/kit/kanit/olcumler.csv"
yeni = not os.path.exists(yol)
with open(yol, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if yeni:
        w.writerow(["Bilesen", "Metrik", "Tekrar", "Sonuc", "Birim", "Kaynak"])
    kaynak = f"is/adim11_akis_olcum.py --konu {a.konu} {time.strftime('%Y-%m-%d %H:%M')}"
    satirlar = [
        ("Z8_Akis", f"{a.etiket}_kafka_mesaj", 1, mesaj, "mesaj"),
        ("Z8_Akis", f"{a.etiket}_tekil_gecerli", 1, tekil_n, "olay"),
        ("Z8_Akis", f"{a.etiket}_gec_olay", 1, gec_n, "olay"),
        ("Z8_Akis", f"{a.etiket}_wm_asan_olay", 1, wm_asan_n, "olay"),
        ("Z8_Akis", f"{a.etiket}_sayilan", 1, sayilan, "olay"),
        ("Z8_Akis", f"{a.etiket}_fark", 1, kacan, "olay"),
        ("Z8_Akis", f"{a.etiket}_fark_orani", 1, yuzde(kacan, tekil_n), "yuzde"),
    ]
    if a.gonderilen is not None:
        satirlar.insert(0, ("Z8_Akis", f"{a.etiket}_uretici_gonderilen", 1, a.gonderilen, "olay"))
    w.writerows([list(s) + [kaynak] for s in satirlar])
spark.stop()
