"""Rapor Şekil 3.1 — doldurulmuş omurga şeması (kanit/mimari.md ile aynı bileşenler)."""
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

plt.rcParams["font.family"] = "Calibri"
LACIVERT, GRI = "#0D465F", "#4a4a4a"

# 16 cm genişlikte basılacak: 6,3 inç tuval → yazılar basılı boyutta kalır
fig, ax = plt.subplots(figsize=(6.3, 3.5), dpi=300)
ax.set_xlim(-0.8, 127.5); ax.set_ylim(0, 70); ax.axis("off")


def kutu(x, y, w, h, baslik, satirlar, renk):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.3,rounding_size=1.2",
                                fc=renk, ec=LACIVERT, lw=0.9))
    ax.text(x + w / 2, y + h - 1.6, baslik, ha="center", va="top", fontsize=7.4,
            fontweight="bold", color=LACIVERT)
    ax.text(x + w / 2, y + h - 6.0, "\n".join(satirlar), ha="center", va="top",
            fontsize=6.0, color="#111111", linespacing=1.2)


def ok(x1, y1, x2, y2, stil="-|>", ls="-"):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1),
                arrowprops=dict(arrowstyle=stil, color=LACIVERT, lw=0.9, ls=ls,
                                shrinkA=0, shrinkB=0, mutation_scale=8))


def cizgi(xs, ys):
    ax.plot(xs, ys, color=LACIVERT, lw=0.9)


def etiket(x, y, yazi, **kw):
    ax.text(x, y, yazi, fontsize=6, color=GRI, style="italic", **kw)


W, BOS = 19.4, 1.9
xs = [0.6 + i * (W + BOS) for i in range(6)]
UST_Y, UST_H = 40, 28.5
ust = [
    ("Olay kaynağı", ["araclar/uretici.py", "Python 3.12", "şablon: satis", "grup B231210560",
                      "900 olay/sn", "(tepe 3.600)"], "#F3E8F7"),
    ("Toplama", ["confluent-kafka", "2.6.1 üreticisi", "acks=all", "idempotent"], "#E6F4F7"),
    ("Günlük / Kuyruk", ["Apache Kafka", "4.0.0 (KRaft)", "konu: satislar", "4 bölüm", "anahtar: urun_id"],
     "#E6F4F7"),
    ("Akış işleme", ["Spark 3.5.3", "Structured", "Streaming", "5 dk / 1 sa pencere", "watermark 2 dk"],
     "#FDF0E1"),
    ("Servis deposu", ["Delta Lake 3.2.1", "(s3://tablolar)", "→ MongoDB 7.0", "(idempotent", "upsert)"],
     "#E8F5E9"),
    ("Sunum (pano)", ["Python 3.12", "matplotlib", "grafikleri", "(analiz/", "grafikler.py)"], "#E8F5E9"),
]
for x, (b, s, r) in zip(xs, ust):
    kutu(x, UST_Y, W, UST_H, b, s, r)
orta = UST_Y + UST_H / 2
for i in range(5):
    ok(xs[i] + W + 0.35, orta, xs[i + 1] - 0.35, orta)

ALT_Y, ALT_H = 1, 22
HAM_X, HAM_W = 20, 34
TOP_X, TOP_W = 65, 38
kutu(HAM_X, ALT_Y, HAM_W, ALT_H, "Ham depolama",
     ["SeaweedFS 4.48 (S3 API)", "s3://ham/satis/tarih=…/*.jsonl", "s3://ham/boyut/satis/*.csv",
      "30 gün saklama"], "#E3F2FD")
kutu(TOP_X, ALT_Y, TOP_W, ALT_H, "Toplu işleme",
     ["Spark 3.5.3 Batch (sürücü 1 GB)", "toplu_donusum.py · toplu_sorular.py",
      "→ Parquet (Snappy)", "s3://islenmis/satis/temiz"], "#FDF0E1")

alt_orta = ALT_Y + ALT_H / 2
k0 = xs[0] + W / 2
cizgi([k0, k0, HAM_X - 1.5], [UST_Y - 0.4, alt_orta, alt_orta])
ok(HAM_X - 1.6, alt_orta, HAM_X - 0.3, alt_orta)
etiket(k0 - 1, alt_orta + 1.0, "toplu üretim:\n3.000.000 olay,\n14 gün", ha="right", va="bottom")
ok(HAM_X + HAM_W + 0.3, alt_orta, TOP_X - 0.3, alt_orta)
etiket((HAM_X + HAM_W + TOP_X) / 2, alt_orta + 1.2, "JSONL\n+ CSV", ha="center")

servis_x = xs[4] + W / 2
sag = TOP_X + TOP_W
cizgi([sag + 0.3, sag + 4.5, sag + 4.5, servis_x], [alt_orta, alt_orta, 32, 32])
ok(servis_x, 32, servis_x, UST_Y - 0.4)
etiket(sag + 5.2, alt_orta, "özet\ntablolar", va="center")

akis_x = xs[3] + W / 2
ok(akis_x, UST_Y - 0.4, akis_x, 29, stil="<|-|>", ls="--")
etiket(akis_x, 28.2, "checkpoint (s3://tablolar)", ha="center", va="top")

plt.savefig(sys.argv[1], bbox_inches="tight", pad_inches=0.03, facecolor="white")
