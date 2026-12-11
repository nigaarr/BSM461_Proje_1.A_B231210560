# Z10 — Veri kalitesi ve bulgular (rapor 10. bölüm için malzeme)

Bu dosya rapora girecek üç parçanın kaynağıdır. Sayılar elle yazılmaz; `is/veri_kalitesi.py`
ve `analiz/grafikler.py` çalıştırıldıktan sonra `kanit/` altındaki dosyalardan alınır.

## 1. KVKK notu

**Verimizde kişiyi tanımlayan alan yok.** Satış olayının alanları:
`olay_zamani, siparis_id, magaza_id, urun_id, adet, birim_fiyat, tur`. Boyut tabloları
yalnızca ürün (`kategori, marka, birim_maliyet`) ve mağaza (`sehir, metrekare`) bilgisi taşır.
Müşteri adı, TC kimlik no, telefon, e-posta, kart numarası, IP adresi ya da konum yoktur.

Ne yaptık:

- **Hiç tutmamak:** Müşteriye ait hiçbir alanı veriye eklemedik; analizler mağaza ve ürün
  düzeyinde yapılır, kişi düzeyinde çıktı üretilmez.
- **`siparis_id`:** Kendi başına kişiyi tanımlamaz (üretici sıralı `S000000001` biçiminde
  üretir). Gerçek sistemde ödeme/sadakat kaydıyla birleştirilirse kişiye bağlanabilir; bu
  yüzden yalnızca tekilleştirme anahtarı olarak kullanılır, müşteri tablolarıyla
  birleştirilmez ve servis deposuna (MongoDB) / panoya taşınmaz.
- **Erişim:** Ham ve işlenmiş veri S3 kovalarında erişim anahtarıyla korunur; kirli kayıtlar
  ayrı bir karantina yolunda (`s3a://islenmis/satis/kirli_kayitlar`) tutulur.
- **Saklama:** Senaryo kartı 30 gün saklama istiyor. Kodda otomatik silme yok; bu, raporda
  plan olarak (ör. S3 yaşam döngüsü kuralı) yazılmalı, yapılmış gibi yazılmamalı.

> Gerçek bir zincirde müşteri kimliği eklenseydi: kimliği tuzlu karma (SHA-256 + gizli tuz)
> ile takma ada çevirir, ham kimliği hiç saklamazdık.

## 2. Kirli veri tablosu

Üretici (`araclar/uretici.py`, `kirlet`) kayıtların yaklaşık %0,2'sinde `olay_zamani`
dışındaki altı alandan birini ya **siler** (eksik alan) ya da **null** yapar (boş değer);
ayrıca olayların yaklaşık %0,2'sini **iki kez** yazar (tekrar).

`is/veri_kalitesi.py` ham JSONL metnine bakarak her alan için "eksik" ve "boş" sayısını
ayrı ayrı çıkarır, `toplu_donusum.py`'nin karantinasıyla karşılaştırır ve
`kanit/kirli_veri.csv` dosyasına yazar. Rapordaki tablo bu dosyadan doldurulur:

| Kusur | Alan | Kayıt | Oran | Ne yaptık |
|---|---|---|---|---|
| Eksik alan / boş değer | her alan için ayrı satır | `kirli_veri.csv` | | Karantinaya ayırdık |
| Tekrar | `siparis_id` | `kirli_veri.csv` | | `dropDuplicates` ile attık |
| Boş `birim_fiyat` | `birim_fiyat` | `kirli_veri.csv` | | Düzeltilebilirdi (ürün fiyatı sabit); karantinada bıraktık |

**Düzeltilen hata:** Eski `toplu_donusum.py`'de `tur` alanı boş olan kayıtlar için geçerlilik
koşulu `false` yerine `null` dönüyordu. Bu kayıtlar ne karantinaya ne temiz veriye giriyor,
"tekrar" sayısına karışıyordu (rapordaki 4.982 kirli / 7.002 tekrar; üretici oranlarına
göre ikisinin de ~6.000 olması beklenir). `F.coalesce(..., False)` ile düzeltildi; sayılar
yeniden çalıştırmayla güncellenmelidir.

## 3. Grafikler

`analiz/grafikler.py` değerleri `kanit/*.csv` dosyalarından okur ve her grafiğin bulgu
cümlesini veriden hesaplayıp `kanit/grafik_bulgulari.txt` dosyasına yazar:

| Dosya | Soru | Gösterdiği |
|---|---|---|
| `kanit/grafik_toplu_q1.png` | Toplu Soru 1 | Net cirosu en yüksek 10 kategori-marka ve toplam içindeki payı |
| `kanit/grafik_toplu_q2.png` | Toplu Soru 2 | Mağaza alanı (m²) ile günlük net ciro ilişkisi, Pearson r |
| `kanit/grafik_akis_olay.png` | Akış (isteğe bağlı) | 5 dakikalık pencere başına işlenen olay sayısı |
