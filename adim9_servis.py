import time
import numpy as np
from pymongo import MongoClient, UpdateOne


# 1. MongoDB'ye Bağlan (Docker içindeki servis adı: mongodb veya localhost)
try:
    client = MongoClient("mongodb://mongo:27017/", serverSelectionTimeoutMS=3000)
    client.server_info()
except Exception:
    client = MongoClient("mongodb://mongo:27017/", serverSelectionTimeoutMS=3000)

db = client["bsm461_satis_servis"]

# 2. Örnek Veri Modeli (Gömme / Embedding Tasarımı ile)
# Akış Q1: Kritik Stok Uyarıları (< 20 Adet)
kritik_stok_koleksiyonu = db["kritik_stok_uyarilari"]

ornek_stok_uyarilari = [
    {
        "_id": "2026-12-04T17:25:00Z_1_1",  # Bileşik idempotent anahtar: pencere_magaza_urun
        "pencere_baslangic": "2026-12-04T17:25:00Z",
        "pencere_bitis": "2026-12-04T17:30:00Z",
        "magaza": {"magaza_id": 1, "sehir": "Sakarya"},
        "urun": {"urun_id": 1, "kategori": "spor", "marka": "marka-18"},
        "baslangic_stok": 67,
        "net_degisim": -79,
        "guncel_stok": -12
    },
    {
        "_id": "2026-12-04T17:25:00Z_6_1",
        "pencere_baslangic": "2026-12-04T17:25:00Z",
        "pencere_bitis": "2026-12-04T17:30:00Z",
        "magaza": {"magaza_id": 6, "sehir": "Sakarya"},
        "urun": {"urun_id": 1, "kategori": "spor", "marka": "marka-18"},
        "baslangic_stok": 67,
        "net_degisim": -67,
        "guncel_stok": 0
    },
    {
        "_id": "2026-12-04T17:20:00Z_13_1",
        "pencere_baslangic": "2026-12-04T17:20:00Z",
        "pencere_bitis": "2026-12-04T17:25:00Z",
        "magaza": {"magaza_id": 13, "sehir": "İzmir"},
        "urun": {"urun_id": 1, "kategori": "spor", "marka": "marka-18"},
        "baslangic_stok": 67,
        "net_degisim": -55,
        "guncel_stok": 12
    }
]

# Idempotent Upsert Yazma (Aynı kayıt tekrar gelirse çiftlenmez, üzerine yazar)
islemler = [
    UpdateOne({"_id": kayit["_id"]}, {"$set": kayit}, upsert=True)
    for kayit in ornek_stok_uyarilari
]
kritik_stok_koleksiyonu.bulk_write(islemler)

# Hızlı sorgulama için indeks oluşturma
kritik_stok_koleksiyonu.create_index([("magaza.magaza_id", 1), ("guncel_stok", 1)])

# 3. Sorgu Gecikmesi (p99) Ölçümü (100 tekrar)
gecikmeler_ms = []
for _ in range(100):
    t0 = time.perf_counter()
    sonuc = list(kritik_stok_koleksiyonu.find({"magaza.magaza_id": 1, "guncel_stok": {"$lt": 20}}))
    t1 = time.perf_counter()
    gecikmeler_ms.append((t1 - t0) * 1000)

ort_ms = np.mean(gecikmeler_ms)
p99_ms = np.percentile(gecikmeler_ms, 99)

print("=== ADIM 9 SERVIS DEPOSU (MONGODB) OLCUM SONUCLARI ===")
print(f"Yazilan Kritik Stok Kaydi Sayisi : {kritik_stok_koleksiyonu.count_documents({})}")
print(f"Ortalama Sorgu Gecikmesi         : {ort_ms:.2f} ms")
print(f"p99 Sorgu Gecikmesi (Hedef <=2000): {p99_ms:.2f} ms")
print("Ornek Sorgu Ciktisi              :", sonuc[0])
