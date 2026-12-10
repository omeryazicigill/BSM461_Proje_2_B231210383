---
lang: tr
---

<!-- Soru-cevap dahil 12 dakika. Her ikinci düzey başlık bir slayt. -->

## Satış ve stok veri hattı {data-kod="0–2 DK · MİMARİ"}

<div class="omurga">
<div><b>Canlı hat</b><span>Satış ve stok olayları</span><span>Toplama<br>Python 3.12</span><span>Kuyruk<br>Kafka 4.0.0</span><span>Akış<br>Spark 3.5.3</span></div>
<div><b>Toplu hat</b><span>Geçmiş olaylar</span><span>Toplama<br>JSONL üreticisi</span><span>Ham depo<br>SeaweedFS 4.48</span><span>Toplu iş<br>Spark 3.5.3</span></div>
<div><b>Çıktılar</b><span>Tablo<br>Delta 3.2.1</span><span>Servis<br>MongoDB 7.0.48</span><span>İndeks<br>Elasticsearch 8.15.3</span><span>Pano<br>Kibana 8.15.3</span></div>
</div>

**B231210383 · Şube 2**  
Kadir Duyan, Metehan Köse ve Ömer Yazıcıgil

## Tarihe göre 14 dosya {data-kod="2–5 DK · KARAR 1"}

- Aynı **3.000.000 olay**, ürüne göre **7.014** Parquet dosyası oluşturdu.
- Tarih bölümleri hedef günün dosyalarına doğrudan gitmeyi sağlar.
- Tarih düzenini **Parquet zstd** ile kullandık.

## Ciro için 25 dakika {data-kod="2–5 DK · KARAR 2"}

- Normal geç veri oranında **2 dk** watermark ile ciroya uygun olayların **%4,18’i** dışarıda kaldı.
- **25 dk** ile dışarıda kalan pay **%0,60** oldu. Kartta sınır **%1**.
- Geçici ciro erken güncellenir. Kesin ciro pencere kapanınca çıkar. Stok uyarısı bu kapanışı beklemez.

## Canlı gösterim {data-kod="5–7 DK · DEMO"}

1. Üretici olay gönderirken Spark’ın Kafka’dan yeni kayıtları işlediğini gösterin.
2. Kibana’da `kaynak: akis` filtresini açın.
3. Kritik stok ve mağaza başına saatlik geçici ciro panellerinin güncellenmesini gösterin.

## Kafka kesintisi {data-kod="7–9 DK · KIRILMA"}

- Kafka **84 saniye** kapalı kaldı.
- Akış güncellemeleri gecikti. Deneyde geçerli tekil stok hareketlerinde kayıp veya çift sayım görülmedi.
- Üretimde tüketici gecikmesini ve panonun son güncellemesini izler, Kafka’yı bağımsız kopyalarla çalıştırırız.

## Satışlar ilk üründe yoğunlaştı {data-kod="9–10 DK · BULGU"}

<div class="bulgu">
<img src="../analiz/cikti/grafik_1_en_cok_satan.png" alt="En çok satan on ürünün satış adetleri">
<p><strong>2,16 kat</strong><br>Ürün 1, ikinci üründen bu oranda daha çok sattı.</p>
</div>
