"""Adım 9 — Servis deposu (MongoDB): hat çıktılarını yükler ve sorgu gecikmesini (p99) ölçer.

Elle yazılmış örnek kayıt yoktur; belgeler S3'teki gerçek çıktılardan üretilir:
  - kritik_stok_uyarilari   ← s3://tablolar/satis/akis_kritik_stok (akış Q1, Delta, yalnızca kritik=true)
  - magaza_verimlilik_ozeti ← s3://tablolar/satis/toplu_q2_magaza_verimlilik (toplu Q2, Parquet)

Çalıştırma:
  docker compose --profile servis up -d
  docker compose exec araclar python adim9_servis.py
Ön koşul: is/toplu_sorular.py çalışmış olmalı; kritik stok için akis_sorular.py --cikti s3.
"""
import csv
import json
import os
import sys
import time
from urllib.parse import unquote

import duckdb
import numpy as np
from pymongo import MongoClient, UpdateOne

sys.path.insert(0, "/kit/araclar")
from ortak import MONGO_ADRES, S3_ADRES, S3_ANAHTAR, S3_GIZLI, s3  # noqa: E402

# ── S3 okuma (DuckDB, kapsayıcıya gömülü httpfs eklentisi)
con = duckdb.connect()
con.execute("LOAD httpfs")
con.execute(f"""SET s3_endpoint='{S3_ADRES.split('://')[-1]}'; SET s3_access_key_id='{S3_ANAHTAR}';
                SET s3_secret_access_key='{S3_GIZLI}'; SET s3_use_ssl=false;
                SET s3_url_style='path'; SET s3_region='us-east-1';""")


def delta_dosyalari(kova, onek):
    """Delta günlüğünü (_delta_log/*.json) baştan oynatıp tablonun GÜNCEL Parquet dosyalarını döndürür.
    MERGE eski dosyaları 'remove' ile işaretler; klasördeki bütün dosyaları okumak eski satırları da getirirdi."""
    ist = s3()
    anahtarlar = sorted(
        o["Key"]
        for sayfa in ist.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=f"{onek}/_delta_log/")
        for o in sayfa.get("Contents", []) if o["Key"].endswith(".json"))
    aktif = set()
    for k in anahtarlar:
        for satir in ist.get_object(Bucket=kova, Key=k)["Body"].read().decode("utf-8").splitlines():
            e = json.loads(satir)
            if "add" in e:
                aktif.add(unquote(e["add"]["path"]))
            elif "remove" in e:
                aktif.discard(unquote(e["remove"]["path"]))
    return [f"s3://{kova}/{onek}/{p}" for p in sorted(aktif)]


def yukle(koleksiyon, belgeler):
    """Idempotent yükleme: _id ile upsert; artık çıktıda olmayan belgeler silinir."""
    if belgeler:
        for i in range(0, len(belgeler), 1000):
            koleksiyon.bulk_write([UpdateOne({"_id": b["_id"]}, {"$set": b}, upsert=True)
                                   for b in belgeler[i:i + 1000]])
    koleksiyon.delete_many({"_id": {"$nin": [b["_id"] for b in belgeler]}})


def olc(koleksiyon, sorgu, tekrar=100):
    sureler = []
    for _ in range(tekrar):
        t0 = time.perf_counter()
        sonuc = list(koleksiyon.find(sorgu))
        sureler.append((time.perf_counter() - t0) * 1000)
    return float(np.mean(sureler)), float(np.percentile(sureler, 99)), sonuc


client = MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=3000)
client.server_info()
db = client["bsm461_satis_servis"]

# ── 1. Akış Q1: kritik stok uyarıları (gömülü mağaza/ürün alt belgeleri)
kritik = db["kritik_stok_uyarilari"]
dosyalar = delta_dosyalari("tablolar", "satis/akis_kritik_stok")
if dosyalar:
    df = con.execute(f"SELECT * FROM read_parquet({dosyalar!r}) WHERE kritik").fetchdf()
    belgeler = [{
        "_id": f"{r.pencere_baslangic:%Y-%m-%dT%H:%M:%S}Z_{int(r.magaza_id)}_{int(r.urun_id)}",  # pencere_magaza_urun
        "pencere_baslangic": r.pencere_baslangic.to_pydatetime(),
        "pencere_bitis": r.pencere_bitis.to_pydatetime(),
        "magaza": {"magaza_id": int(r.magaza_id), "sehir": r.sehir},
        "urun": {"urun_id": int(r.urun_id), "kategori": r.kategori, "marka": r.marka},
        "baslangic_stok": int(r.baslangic_stok),
        "net_degisim": int(r.net_stok_degisimi),
        "guncel_stok": int(r.guncel_stok),
    } for r in df.itertuples()]
    yukle(kritik, belgeler)
    kritik.create_index([("magaza.magaza_id", 1), ("guncel_stok", 1)])
else:
    print("UYARI: s3://tablolar/satis/akis_kritik_stok yok (akis_sorular.py --cikti s3 çalışmadı); "
          "kritik stok koleksiyonu boş kalır.")

# ── 2. Toplu Q2: mağaza m² verimliliği
magaza = db["magaza_verimlilik_ozeti"]
df = con.execute("SELECT * FROM read_parquet('s3://tablolar/satis/toplu_q2_magaza_verimlilik/*.parquet')").fetchdf()
yukle(magaza, [{
    "_id": f"magaza_{int(r.magaza_id)}", "magaza_id": int(r.magaza_id), "sehir": r.sehir,
    "alan_m2": int(r.metrekare), "gunluk_ort_ciro_tl": float(r.gunluk_ort_ciro_tl),
    "gunluk_m2_verimlilik": float(r.gunluk_m2_verimliligi_tl), "iade_orani": float(r.iade_orani_yuzde),
} for r in df.itertuples()])
magaza.create_index([("sehir", 1), ("gunluk_m2_verimlilik", -1)])

# ── 3. Sorgu gecikmesi (100 tekrar): servis sorusu "bu mağazada kritik stoktaki ürünler"
print("=== ADIM 9 SERVIS DEPOSU (MONGODB) OLCUM SONUCLARI ===")
print(f"Kritik Stok Kaydi Sayisi          : {kritik.count_documents({})}")
print(f"Magaza Verimlilik Kaydi Sayisi    : {magaza.count_documents({})}")
if kritik.count_documents({}):
    en_cok = next(kritik.aggregate([{"$group": {"_id": "$magaza.magaza_id", "n": {"$sum": 1}}},
                                    {"$sort": {"n": -1}}, {"$limit": 1}]))["_id"]
    ort, p99, sonuc = olc(kritik, {"magaza.magaza_id": en_cok, "guncel_stok": {"$lt": 20}})
    print(f"Sorgu: magaza {en_cok} kritik stok    -> {len(sonuc)} belge")
else:
    sehir = magaza.find_one()["sehir"]
    ort, p99, sonuc = olc(magaza, {"sehir": sehir})
    print(f"Sorgu: {sehir} magazalari          -> {len(sonuc)} belge")
print(f"Ortalama Sorgu Gecikmesi          : {ort:.2f} ms")
print(f"p99 Sorgu Gecikmesi (Hedef <=2000): {p99:.2f} ms")
print("Ornek Sorgu Ciktisi               :", sonuc[0] if sonuc else "-")

# ── 4. Kanıt: kanit/olcumler.csv (rapor tablosu bu satırlardan doldurulur)
yol = "/kit/kanit/olcumler.csv"
yeni = not os.path.exists(yol)
kaynak = f"adim9_servis.py {time.strftime('%Y-%m-%d %H:%M')}"
with open(yol, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if yeni:
        w.writerow(["Bilesen", "Metrik", "Tekrar", "Sonuc", "Birim", "Kaynak"])
    w.writerows([
        ["Z6_Servis", "kritik_stok_belge", 1, kritik.count_documents({}), "belge", kaynak],
        ["Z6_Servis", "magaza_verimlilik_belge", 1, magaza.count_documents({}), "belge", kaynak],
        ["Z6_Servis", "sorgu_sonuc_belge", 1, len(sonuc), "belge", kaynak],
        ["Z6_Servis", "mongo_ort_sorgu_ms", 100, round(ort, 2), "ms", kaynak],
        ["Z6_Servis", "mongo_p99_sorgu_ms", 100, round(p99, 2), "ms", kaynak],
    ])
