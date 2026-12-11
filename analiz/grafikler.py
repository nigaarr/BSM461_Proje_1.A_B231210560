import os
import matplotlib.pyplot as plt

os.makedirs("kanit", exist_ok=True)
plt.rcParams["font.sans-serif"] = "DejaVu Sans"
plt.rcParams["axes.unicode_minus"] = False

# ==============================================================================
# GRAFIK 1: Toplu Soru 1 — En Yuksek Net Ciroya Sahip Ilk 5 Kategori-Marka
# ==============================================================================
kategoriler = [
    "spor\n(marka-18)",
    "ev\n(marka-33)",
    "elektronik\n(marka-36)",
    "ev\n(marka-37)",
    "gıda\n(marka-09)",
]
# Rapor Tablo 7.1'deki gercek net ciro degerleri (Milyon TL cinsinden)
net_ciro_milyon = [2559.31, 1739.12, 638.71, 388.40, 384.95]

fig, ax = plt.subplots(figsize=(9, 5), dpi=150)
renkler_1 = ["#1f4e78", "#2e75b6", "#5b9bd5", "#8faadc", "#b4c6e7"]
bars1 = ax.bar(kategoriler, net_ciro_milyon, color=renkler_1, width=0.55, edgecolor="#17375e")

ax.set_title("Toplu Soru 1: En Yüksek Net Ciroya Sahip İlk 5 Kategori-Marka (14 Günlük)", fontsize=12, fontweight="bold", pad=14)
ax.set_ylabel("Toplam Net Ciro (Milyon TL)", fontsize=10, fontweight="bold")
ax.set_xlabel("Ürün Kategorisi ve Marka", fontsize=10, fontweight="bold")
ax.set_ylim(0, max(net_ciro_milyon) * 1.15)
ax.grid(axis="y", linestyle="--", alpha=0.5)
ax.set_axisbelow(True)

for bar in bars1:
    h = bar.get_height()
    ax.annotate(
        f"{h:,.2f} M TL",
        xy=(bar.get_x() + bar.get_width() / 2, h),
        xytext=(0, 4),
        textcoords="offset points",
        ha="center",
        va="bottom",
        fontsize=9,
        fontweight="bold",
    )

plt.tight_layout()
plt.savefig("kanit/grafik_toplu_q1.png")
plt.close()

# ==============================================================================
# GRAFIK 2: Toplu Soru 2 — Metrekare Verimliligi En Yuksek Ilk 5 Magaza
# ==============================================================================
magazalar = [
    "Mağaza 8 (Adana)\n366 m²",
    "Mağaza 7 (Adana)\n367 m²",
    "Mağaza 10 (Kocaeli)\n370 m²",
    "Mağaza 3 (İstanbul)\n752 m²",
    "Mağaza 15 (Sakarya)\n401 m²",
]
# Rapor Tablo 7.3'teki gercek gunluk m2 verimliligi degerleri (TL / m2 / gun)
verimlilik_tl_m2 = [82099.27, 81228.73, 80501.24, 78771.73, 74452.27]

fig, ax = plt.subplots(figsize=(9, 5), dpi=150)
renkler_2 = ["#215968", "#31859c", "#4bacc6", "#93cddd", "#b7dee8"]
bars2 = ax.barh(magazalar[::-1], verimlilik_tl_m2[::-1], color=renkler_2[::-1], height=0.55, edgecolor="#17375e")

ax.set_title("Toplu Soru 2: Günlük Metrekare (m²) Verimliliği En Yüksek İlk 5 Mağaza", fontsize=12, fontweight="bold", pad=14)
ax.set_xlabel("Günlük Ortalama m² Verimliliği (TL / m² / gün)", fontsize=10, fontweight="bold")
ax.set_ylabel("Mağaza ID, Şehir ve Alan", fontsize=10, fontweight="bold")
ax.set_xlim(0, max(verimlilik_tl_m2) * 1.18)
ax.grid(axis="x", linestyle="--", alpha=0.5)
ax.set_axisbelow(True)

for bar in bars2:
    w = bar.get_width()
    ax.annotate(
        f"{w:,.2f} TL/m²",
        xy=(w, bar.get_y() + bar.get_height() / 2),
        xytext=(5, 0),
        textcoords="offset points",
        ha="left",
        va="center",
        fontsize=9,
        fontweight="bold",
    )

plt.tight_layout()
plt.savefig("kanit/grafik_toplu_q2.png")
plt.close()

print("Grafikler basariyla olusturuldu: kanit/grafik_toplu_q1.png ve kanit/grafik_toplu_q2.png")