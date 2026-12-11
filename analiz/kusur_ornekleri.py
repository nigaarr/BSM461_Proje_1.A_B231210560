"""Adım 3 — Üreticinin dört kusuruna bizim verimizden birer örnek bulur.

Kafka 'satislar' konusunu baştan okur ve şunları arar:
  çarpık anahtar (urun_id payı ve bölüm dağılımı) · geç olay · tekrar eden olay · kirli kayıt

Çalıştırma (araclar kapsayıcısında):
  docker compose exec araclar python araclar/uretici.py --grup B231210560 --sablon satis --hiz 50 --sure 120
  docker compose exec araclar python analiz/kusur_ornekleri.py
Çıktı: kanit/kusur_ornekleri.txt
"""
import json
import os
import sys
from collections import Counter
from datetime import datetime

from confluent_kafka import Consumer

sys.stdout.reconfigure(encoding="utf-8")

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(KOK, "araclar"))
from ortak import KAFKA  # noqa: E402

ALANLAR = ["siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]
EN_FAZLA = 200_000
GEC_ESIK_SN = 30          # üretici geç olayları en az 30 sn geriye çeker

c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"kusur-ornekleri-{datetime.now():%H%M%S}",
              "auto.offset.reset": "earliest", "enable.auto.commit": False})
c.subscribe(["satislar"])

toplam = 0
urun, bolum = Counter(), Counter()
gorulen = {}
ornek = {"kirli": None, "tekrar": None, "gec": None}
kirli_n = tekrar_n = gec_n = 0
en_gec_sn = 0.0
bos_tur = 0
while toplam < EN_FAZLA:
    m = c.poll(5.0)
    if m is None:
        bos_tur += 1
        if bos_tur >= 2:          # 10 sn yeni mesaj yoksa konu bitti
            break
        continue
    bos_tur = 0
    if m.error():
        continue
    toplam += 1
    ham = m.value()
    o = json.loads(ham)
    bolum[m.partition()] += 1
    konum = f"bölüm {m.partition()} / ofset {m.offset()}"

    if ham in gorulen:
        tekrar_n += 1
        ornek["tekrar"] = ornek["tekrar"] or (gorulen[ham], konum, ham.decode("utf-8"))
    else:
        gorulen[ham] = konum

    eksik = [a for a in ALANLAR if a not in o]
    bos = [a for a in ALANLAR if a in o and o[a] is None]
    if eksik or bos:
        kirli_n += 1
        if ornek["kirli"] is None:
            ornek["kirli"] = (f"eksik alan: {eksik}" if eksik else f"boş değer: {bos}", konum, ham.decode("utf-8"))
    if o.get("urun_id") is not None:
        urun[o["urun_id"]] += 1

    kafka_ms = m.timestamp()[1]
    olay = datetime.fromisoformat(o["olay_zamani"].replace("Z", "+00:00"))
    gecikme = kafka_ms / 1000 - olay.timestamp()
    if gecikme > GEC_ESIK_SN:
        gec_n += 1
        en_gec_sn = max(en_gec_sn, gecikme)
        if ornek["gec"] is None:
            kafka_an = datetime.fromtimestamp(kafka_ms / 1000).astimezone().isoformat(timespec="seconds")
            ornek["gec"] = (f"{gecikme / 60:.1f} dk geç (Kafka'ya varış {kafka_an})", konum, ham.decode("utf-8"))
c.close()

if not toplam:
    sys.exit("satislar konusunda mesaj yok: önce üreticiyi çalıştırın (docstring'e bakın).")

ilk_urun, ilk_n = urun.most_common(1)[0]
ort_bolum = toplam / max(len(bolum), 1)
satirlar = [
    f"KUSUR ÖRNEKLERİ · grup B231210560 · Kafka 'satislar' · {toplam:,} mesaj · {datetime.now():%Y-%m-%d %H:%M}",
    "",
    "1) ÇARPIK ANAHTAR",
    f"   urun_id={ilk_urun} tek başına mesajların %{100 * ilk_n / toplam:.1f}'i ({ilk_n:,}/{toplam:,}); "
    f"ilk 10 ürün: %{100 * sum(n for _, n in urun.most_common(10)) / toplam:.1f}",
    "   Bölüm başına mesaj (anahtar urun_id): " + ", ".join(f"{b}: {n:,}" for b, n in sorted(bolum.items()))
    + f" · en dolu / ortalama = {max(bolum.values()) / ort_bolum:.2f}",
    "",
    f"2) GEÇ OLAY (Kafka'ya varış - olay_zamani > {GEC_ESIK_SN} sn): {gec_n:,} mesaj "
    f"(%{100 * gec_n / toplam:.2f}), en geç {en_gec_sn / 60:.1f} dk",
    "",
    f"3) TEKRAR EDEN OLAY (birebir aynı mesaj): {tekrar_n:,} (%{100 * tekrar_n / toplam:.2f})",
    "",
    f"4) KİRLİ KAYIT (eksik alan / boş değer): {kirli_n:,} (%{100 * kirli_n / toplam:.2f})",
    "",
    "ÖRNEKLER",
]
for ad, d in ornek.items():
    if d is None:
        satirlar.append(f"   {ad}: örnek bulunamadı")
    elif ad == "tekrar":
        satirlar.append(f"   tekrar: ilk {d[0]}, kopya {d[1]}\n      {d[2]}")
    else:
        satirlar.append(f"   {ad}: {d[0]} · {d[1]}\n      {d[2]}")

metin = "\n".join(satirlar)
print(metin)
with open(os.path.join(KOK, "kanit", "kusur_ornekleri.txt"), "w", encoding="utf-8") as f:
    f.write(metin + "\n")
print("\n-> kanit/kusur_ornekleri.txt")
