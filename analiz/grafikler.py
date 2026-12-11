"""Z10 — İki toplu soruyu cevaplayan grafikler (+ varsa akış grafiği) ve bulgu cümleleri.

Değerler elle yazılmaz: is/veri_kalitesi.py'nin kanit/ altına yazdığı CSV'lerden okunur.

Çalıştırma (depo kökünden, bilgisayarınızda):
    docker compose exec spark spark-submit is/veri_kalitesi.py   # önce CSV'ler
    python -m pip install matplotlib                              # bir kez
    python analiz/grafikler.py

Çıktılar: kanit/grafik_toplu_q1.png, kanit/grafik_toplu_q2.png,
          varsa kanit/grafik_akis_olay.png, kanit/grafik_bulgulari.txt
"""
import argparse
import csv
import os
import statistics
import sys
from datetime import datetime

sys.stdout.reconfigure(encoding="utf-8")   # Windows konsolu (cp1252) Türkçe harflerde hata vermesin

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import matplotlib.ticker  # noqa: E402

MAVI = "#257de0"        # tek seri: tek renk, gösterge yok
METIN = "#191919"
IKINCIL = "#666666"
IZGARA = "#e7e7e7"

plt.rcParams.update({
    "font.family": "DejaVu Sans", "axes.unicode_minus": False, "font.size": 9,
    "axes.edgecolor": IZGARA, "axes.labelcolor": IKINCIL, "xtick.color": IKINCIL,
    "ytick.color": IKINCIL, "axes.titlecolor": METIN, "axes.spines.top": False,
    "axes.spines.right": False,
})


def tr(x, ondalik=2):
    """Türkçe sayı biçimi: 1.234.567,89"""
    s = f"{x:,.{ondalik}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


def oku(yol):
    with open(yol, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def kaydet(fig, yol):
    fig.tight_layout()
    fig.savefig(yol, dpi=150, facecolor="white")
    plt.close(fig)
    print(f"  -> {yol}")


ap = argparse.ArgumentParser()
ap.add_argument("--kanit", default="kanit", help="CSV'lerin bulunduğu ve çıktının yazılacağı klasör")
k = ap.parse_args().kanit
bulgular = []

# ───────────────── Grafik 1 — Toplu Soru 1: kategori-marka bazında net ciro (ilk 10)
q1 = oku(os.path.join(k, "toplu_q1.csv"))
for r in q1:
    r["net"] = float(r["net_ciro_tl"])
q1.sort(key=lambda r: r["net"], reverse=True)
ilk = q1[:10]
toplam_net = sum(r["net"] for r in q1)
pay = 100 * sum(r["net"] for r in ilk) / toplam_net

fig, ax = plt.subplots(figsize=(8, 4.6))
etiket = [f"{r['kategori']} · {r['marka']}" for r in ilk][::-1]
deger = [r["net"] / 1e6 for r in ilk][::-1]
cubuk = ax.barh(etiket, deger, color=MAVI, height=0.6)
for c, v in zip(cubuk, deger):
    ax.annotate(f"{tr(v, 1)} M", (v, c.get_y() + c.get_height() / 2), xytext=(4, 0),
                textcoords="offset points", va="center", fontsize=8, color=METIN)
ax.set_xlabel("Net ciro (milyon TL)")
ax.set_xlim(0, max(deger) * 1.15)
ax.grid(axis="x", color=IZGARA, linewidth=0.8)
ax.set_axisbelow(True)
ax.set_title(f"Toplu Soru 1 — Net cirosu en yüksek 10 kategori-marka "
             f"(toplam net cirodaki payı %{tr(pay, 1)})", loc="left", fontsize=10)
kaydet(fig, os.path.join(k, "grafik_toplu_q1.png"))
b = ilk[0]
bulgular.append(
    f"Grafik 1: En yüksek net ciro {b['kategori']} · {b['marka']} kombinasyonunda "
    f"({tr(b['net'] / 1e6, 1)} milyon TL, iade oranı %{tr(float(b['iade_orani_yuzde']))}); "
    f"{len(q1)} kategori-marka kombinasyonu içinde ilk 10'un toplam net cirodaki payı %{tr(pay, 1)}.")

# ───────────────── Grafik 2 — Toplu Soru 2: mağaza metrekaresi ve günlük ciro ilişkisi
q2 = oku(os.path.join(k, "toplu_q2_magaza.csv"))
x = [float(r["metrekare"]) for r in q2]
y = [float(r["gunluk_ort_ciro_tl"]) / 1e6 for r in q2]
r_p = statistics.correlation(x, y) if len(q2) > 2 else float("nan")
egim, kesen = statistics.linear_regression(x, y) if len(q2) > 2 else (0, 0)

fig, ax = plt.subplots(figsize=(8, 4.6))
xs = [min(x), max(x)]
ax.plot(xs, [kesen + egim * v for v in xs], color=IKINCIL, linewidth=1, linestyle="--", zorder=1)
ax.scatter(x, y, s=44, color=MAVI, edgecolors="white", linewidths=1.5, zorder=2)
# Ciro düzeyleri: en düşük düzeyin katları (~1x, 2x, 3x) — mağazalar bu düzeylerde kümeleniyor
taban = min(y)
duzey = [round(v / taban) for v in y]
en = max(q2, key=lambda r: float(r["gunluk_m2_verimliligi_tl"]))
# Kalabalık en alt düzeyde yalnızca m² verimliliği en yüksek mağaza etiketlenir (etiketler üst üste binmesin)
etiketli = [(r, xi, yi) for r, xi, yi, d in zip(q2, x, y, duzey) if d > 1 or r is en]
for i, (r, xi, yi) in enumerate(sorted(etiketli, key=lambda t: t[1])):
    ax.annotate(f"M{r['magaza_id']}", (xi, yi), xytext=(5, 6 if i % 2 else -11), textcoords="offset points",
                fontsize=7.5, color=IKINCIL)
ax.set_xlabel("Mağaza alanı (m²)")
ax.set_ylabel("Günlük ortalama net ciro (milyon TL)")
ax.grid(color=IZGARA, linewidth=0.8)
ax.set_axisbelow(True)
ax.set_title(f"Toplu Soru 2 — Mağaza alanı ve günlük ciro ({len(q2)} mağaza, Pearson r = {tr(r_p)})",
             loc="left", fontsize=10)
kaydet(fig, os.path.join(k, "grafik_toplu_q2.png"))
gruplar = {}
for d, yi in zip(duzey, y):
    gruplar.setdefault(d, []).append(yi)
duzey_metni = ", ".join(f"{len(v)} mağaza ~{tr(statistics.mean(v), 1)} milyon TL"
                        for d, v in sorted(gruplar.items()))
bulgular.append(
    f"Grafik 2: Mağaza alanı ile günlük ortalama net ciro arasındaki Pearson korelasyonu r = {tr(r_p)} "
    f"({len(q2)} mağaza); m² verimliliği en yüksek mağaza M{en['magaza_id']} ({en['sehir']}, "
    f"{en['metrekare']} m², günde {tr(float(en['gunluk_m2_verimliligi_tl']))} TL/m²). Günlük ciro "
    f"{len(gruplar)} düzeyde kümeleniyor ({duzey_metni}); aynı düzey içinde alan büyüdükçe ciro artmadığı için "
    f"küçük mağazalar m² verimliliğinde öne çıkıyor.")

# ───────────────── Grafik 3 (isteğe bağlı) — akış hattı: 5 dakikalık pencere başına olay
akis_yol = os.path.join(k, "akis_olay_sayisi.csv")
if os.path.exists(akis_yol):
    ak = oku(akis_yol)
    t = [datetime.fromisoformat(r["pencere_baslangic"]) for r in ak]
    n = [int(r["olay_sayisi"]) for r in ak]
    fig, ax = plt.subplots(figsize=(8, 3.6))
    ax.plot(t, n, color=MAVI, linewidth=2, marker="o", markersize=4)
    ax.set_ylabel("Olay sayısı (5 dk pencere)")
    ax.set_xlabel("Pencere başlangıcı (UTC)")
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: tr(v, 0)))
    ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%d.%m %H:%M"))
    ax.grid(axis="y", color=IZGARA, linewidth=0.8)
    ax.set_title(f"Akış hattı — 5 dakikalık pencere başına işlenen olay ({len(ak)} pencere)",
                 loc="left", fontsize=10)
    fig.autofmt_xdate()
    kaydet(fig, os.path.join(k, "grafik_akis_olay.png"))
    bulgular.append(
        f"Grafik 3: Akış hattı {len(ak)} pencerede toplam {tr(sum(n), 0)} olay işledi; "
        f"pencere başına en az {tr(min(n), 0)}, en çok {tr(max(n), 0)} olay.")
else:
    print("  akis_olay_sayisi.csv yok, akış grafiği atlandı")

with open(os.path.join(k, "grafik_bulgulari.txt"), "w", encoding="utf-8") as f:
    f.write("\n".join(bulgular) + "\n")
print("\n".join(bulgular))
