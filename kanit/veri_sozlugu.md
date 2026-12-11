# Veri sözlüğü — Şablon 2 (satış), grup B231210560

Kaynak: `araclar/uretici.py` (`uretec`, `kirlet`, `baslangic_stok`) ve `araclar/grup.py`
(`veri_ayarlari`). Örnek değerler aynı kodun grup kodumuzla ürettiği ilk olaylardır.

## Olay (Kafka `satislar` konusu ve `s3://ham/satis/tarih=…/*.jsonl`)

| Alan | Tip | Anlamı | Değer aralığı / kural | Örnek |
|---|---|---|---|---|
| `olay_zamani` | metin (ISO-8601, UTC, ms) | Olayın kasada gerçekleştiği an (olay zamanı) | Akışta olayların %5'i 30 sn – 30 dk geç gönderilir; kusur eklenmez | `2026-12-04T14:00:00.000Z` |
| `siparis_id` | metin | Olayın tekil kimliği | `S` + 9 hane, her olayda bir artar; tekrar eden olayda aynıdır | `S000000001` |
| `magaza_id` | tam sayı | Olayın gerçekleştiği mağaza | 1–20; büyük şubeler (2, 13) 3 kat, orta şubeler (1, 3, 14, 19) 2 kat sık | `18` |
| `urun_id` | tam sayı | Satılan / iade edilen / stoğa giren ürün | 1–500, Zipf dağılımı (üs 1,12): küçük numaralar çok daha sık | `420` |
| `adet` | tam sayı | Hareket miktarı | satış/iade: 1–5 · stok girişi: 20–200 | `4` |
| `birim_fiyat` | ondalık (TL) | Ürünün birim satış fiyatı | 15–2.500; her ürün için sabit | `1413.32` |
| `tur` | metin | Hareket türü | `satis` %90 · `iade` %4 · `stok_girisi` %6 | `satis` |

Kafka mesaj anahtarı: `urun_id` (kitte sabit, `araclar/ortak.py` → `SABLONLAR["satis"]["anahtar"]`).

## Boyut tabloları (`s3://ham/boyut/satis/`)

| Tablo | Alan | Tip | Anlamı | Örnek |
|---|---|---|---|---|
| `urunler.csv` (500 satır) | `urun_id` | tam sayı | Ürün kimliği | `1` |
| | `kategori` | metin | elektronik, giyim, gıda, kozmetik, ev, kırtasiye, oyuncak, spor | `spor` |
| | `marka` | metin | `marka-01` … `marka-40` | `marka-18` |
| | `birim_maliyet` | ondalık (TL) | Satış fiyatının %45–80'i | `1236.51` |
| `magazalar.csv` (20 satır) | `magaza_id` | tam sayı | Mağaza kimliği | `1` |
| | `sehir` | metin | 10 şehirden biri | `Sakarya` |
| | `metrekare` | tam sayı | Mağaza alanı (büyük şubeler daha geniş) | `989` |
| `s3://ham/satis_baslangic_stok.csv` (500 satır) | `urun_id` | tam sayı | Ürün kimliği | `1` |
| | `baslangic_stok` | tam sayı | Dönem başı stok (30–189), **ürün başına tek değer**, mağazaya göre değişmez | `67` |

## Bilerek eklenen dört kusur

| Kusur | Nasıl oluşuyor | Hattaki karşılığı | Örnek |
|---|---|---|---|
| Çarpık anahtar | `urun_id` Zipf dağılımlı; anahtar `urun_id` olduğu için aynı ürün hep aynı Kafka bölümüne düşer | Z3 sıcak nokta / tuzlama (`is/adim6_7_8_olcum.py`), toplu join'de broadcast | `kanit/kusur_ornekleri.txt` |
| Geç olay | Akışta olayların %5'inin `olay_zamani` 30 sn – 30 dk geriye çekilir | Watermark (`akis_sorular.py --watermark`) | `kanit/kusur_ornekleri.txt` |
| Tekrar eden olay | Olayların ~%0,2'si birebir aynı içerikle ikinci kez gönderilir | `dropDuplicates` (toplu: `siparis_id`; akış: `siparis_id` + olay zamanı) | `kanit/kusur_ornekleri.txt` |
| Kirli kayıt | Olayların ~%0,2'sinde `olay_zamani` dışındaki bir alan silinir ya da `null` yapılır | Karantina (`s3a://islenmis/satis/kirli_kayitlar`), `is/veri_kalitesi.py` | `kanit/kusur_ornekleri.txt` |

## KVKK

Kişiyi tanımlayan alan yok (müşteri, IP, kart, konum tutulmuyor). Ayrıntı: raporun 10.1 bölümü (KVKK notu).
