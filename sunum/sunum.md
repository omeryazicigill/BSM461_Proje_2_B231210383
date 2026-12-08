---
lang: tr
---

<!--
  BSM461_Proje_2_B231210383 — sunum kaynağı (Markdown + sunum.css).
  Her "## " başlığı bir slayttır; data-kod sol üstteki etikettir. PDF: ./calistir.sh pdf
  → teslim_taslak/BSM461_Proje_2_B231210383_sunum.pdf
  Bütün sayılar docs/rapor.md'de geçer (rapor sayıları analiz/rapor_sayi_kontrol.py ile denetlendi).
  Yönerge Bölüm 5: ilk slayt doldurulmuş omurga şeması.
-->

## Satış ve stok takibi: uçtan uca veri hattı {.kapak data-kod="MİMARİ"}

![](../kanit/mimari.png)

::: {.kunye}
[[DERS]{.kod}BSM461 · Proje 2]{} [[GRUP]{.kod}B231210383]{} [[ŞUBE]{.kod}2]{} [[ŞABLON]{.kod}satis]{} [[ÜYELER]{.kod}Kadir Duyan · Metehan Köse · Ömer Yazıcıgil]{}
:::

## Senaryo: bir mağaza zinciri {data-kod="SENARYO KARTI"}

::: {.sayilar}
::: {.s}
[40[olay/sn]{.small}]{.n} [ortalama hız]{.e} [tepe: 8 kat → 320]{.k}
:::
::: {.s .turuncu}
[120[sn]{.small}]{.n} [stok uyarısı en geç]{.e}
:::
::: {.s}
[%1]{.n} [en fazla atılan geç veri]{.e}
:::
::: {.s}
[200[ms]{.small}]{.n} [servis sorgusu p99]{.e}
:::
:::

::: {.etiketler}
[[AKIŞ-1]{.kod}Kritik stok]{.etiket} [[AKIŞ-2]{.kod}Saatlik ciro]{.etiket} [[TOPLU-1]{.kod}En çok satan]{.etiket} [[TOPLU-2]{.kod}İade oranı]{.etiket}
:::

## Ne kurduk? {data-kod="VERİ AKIŞI"}

::: {.hat}
[AKIŞ]{.ad} [Üretici]{.d} [ ]{.o} [Kafka]{.d} [ ]{.o} [Spark Streaming]{.d} [ ]{.o} [MongoDB]{.d} [ ]{.o} [Kibana]{.d}
:::

::: {.hat}
[TOPLU]{.ad} [S3 ham]{.d} [ ]{.o} [Spark toplu]{.d} [ ]{.o} [Parquet + Delta]{.d} [ ]{.o} [DuckDB]{.d}
:::

- Hepsi Docker'da, tek komutla: `./calistir.sh baslat`
- Aynı olay iki yoldan geçer: **anlık** uyarı ve **geçmiş** analiz

## Ölçek: tek makine yeter mi? {data-kod="Z1 ÖLÇEK"}

::: {.sayilar}
::: {.s}
[1×]{.k} [0,584[TB]{.small}]{.n} [tepe 320 olay/sn]{.e}
:::
::: {.s}
[10×]{.k} [5,84[TB]{.small}]{.n} [tepe 3.200 olay/sn]{.e}
:::
::: {.s .turuncu}
[100×]{.k} [58,4[TB]{.small}]{.n} [tepe 32.000 olay/sn]{.e}
:::
:::

- 1095 günlük ham JSON (hesap)
- Bugün tek makine yetiyor: Spark akışı **25.211 satır/sn**
- Saklama ve büyüme → **dağıtık** mimari

## Yapay zekâ ile nasıl çalıştık? {data-kod="Z12 BEYAN"}

::: {.iki}
::: {}
- **ChatGPT:** konu ve akış tartışması, iş tanımları
- **Claude Code:** kod ~%90 · rapor metni ~%85
- **Grup:** akış kararları, test ve onay
:::
::: {.s .turuncu .dar style="flex:0 0 4.2in"}
[0]{.n} [kanıt dosyasında bulunamayan sayı]{.e} [rapordaki her sayı denetlendi]{.k}
:::
:::

## Saklamak ve toplu işlemek {.bolum data-kod="BÖLÜM"}

[02]{.no}

Z2 · Z3 · Z4 · Z5 · Z7 · Z10

## JSON yerine Parquet {data-kod="Z2 BİÇİM"}

[3.000.000 satır, aynı veri]{.k}

::: {.cubuk}
[JSON]{.ad} [ ]{.c style="width:7.4in"} [463 MB]{.deg}
:::
::: {.cubuk}
[Parquet snappy]{.ad} [ ]{.c style="width:0.89in"} [8,35× küçük]{.deg}
:::
::: {.cubuk .t}
[Parquet zstd]{.ad} [ ]{.c style="width:0.48in"} [15,54× küçük]{.deg}
:::

- Tam tarama: **0,79 sn → 0,14 sn**
- Karar: **Parquet + zstd**

## Nereden bölmeli? {data-kod="Z3 Z4 BÖLÜMLEME"}

::: {.sayilar}
::: {.s .turuncu}
[%20,11]{.n} [ürün 1'in payı: sıcak nokta]{.e}
:::
::: {.s}
[14 → 7.014]{.n} [dosya: `tarih` yerine `urun_id`]{.e}
:::
::: {.s}
[4,5 → 68,7[sn]{.small}]{.n} [yazma süresi]{.e}
:::
:::

::: {.etiketler}
[[S3 / DELTA]{.kod}`tarih` ile böl]{.etiket} [[KAFKA]{.kod}`urun_id` anahtarı, 6 bölüm]{.etiket} [[EN DOLU BÖLÜM]{.kod}%41,21 → %27,59]{.etiket}
:::

## Spark toplu iş {data-kod="Z5 TOPLU"}

::: {.sayilar}
::: {.s}
[3.000.000]{.n} [ham satır]{.e}
:::
::: {.s .turuncu}
[2.991.041]{.n} [temiz satır]{.e} [tekrar ve kirli kayıt ayıklandı]{.k}
:::
:::

::: {.sayilar}
::: {.s}
[100,1[sn]{.small}]{.n} [önbellek kapalı]{.e}
:::
::: {.s}
[30,3[sn]{.small}]{.n} [önbellek açık]{.e}
:::
::: {.s .turuncu}
[3,31×]{.n} [hızlanma]{.e} [DuckDB ile 6 / 6 sonuç eşleşti]{.k}
:::
:::

## Delta Lake: yarım yazma görünmez {data-kod="Z7 ATOMİK YAZMA"}

[Yazma sırasında `kill -9`]{.k}

::: {.kars}
::: {}
[DÜZ PARQUET]{.bas}
[✗]{.n}
[Okunamadı, eski veri de kayboldu]{.e}
:::
::: {.iyi}
[DELTA LAKE]{.bas}
[2.991.041]{.n}
[satır sağlam okundu]{.e}
:::
:::

- Zaman yolculuğu: `RESTORE` hatalı yüklemeyi geri aldı

## Veri kalitesi ve KVKK {data-kod="Z10 KALİTE"}

::: {.iki}
::: {}
![](../analiz/cikti/grafik_4_saatlik_satis.png){.grafik}
:::
::: {}
![](../analiz/cikti/grafik_3_kusur_turleri.png){.grafik}
:::
:::

::: {.etiketler}
[[KARANTİNA]{.kod}3.082 satır]{.etiket} [[DÜZELTME]{.kod}1.015 fiyat]{.etiket} [[KVKK]{.kod}küçük grup ≥ 3 mağaza]{.etiket}
:::

## Akış, servis ve sınırlar {.bolum data-kod="BÖLÜM"}

[03]{.no}

Z8 · Z6 · Z9 · Z11

## Canlı akış: Kafka + Spark {data-kod="Z8 AKIŞ"}

::: {.sayilar}
::: {.s .turuncu}
[37,0[sn]{.small}]{.n} [en geç stok uyarısı]{.e} [sınır 120 sn]{.k}
:::
::: {.s}
[0 / 0]{.n} [`kill -9` sonrası kayıp / çift]{.e} [18.036 mesaj]{.k}
:::
:::

::: {.kars}
::: {}
[WATERMARK 2 DK]{.bas}
[%4,18]{.n}
[geç veri atıldı: sınır aşıldı]{.e}
:::
::: {.iyi}
[WATERMARK 25 DK]{.bas}
[%0,60]{.n}
[sınırın altında]{.e}
:::
:::

## Servis deposu ve pano {data-kod="Z6 Z9 SERVİS"}

::: {.iki}
::: {.dar}
![](../kanit/kibana-pano-tam.png){.pano}
:::
::: {}
::: {.s .turuncu}
[0,158[ms]{.small}]{.n} [MongoDB p99]{.e} [sınır 200 ms · 320 olay/sn yükte 0,414 ms]{.k}
:::

- Kibana: **8 görsel**, toplu + akış
- Olay → ES en geç **68,3 sn** (ölçüm)
- Tepe bellek **5,65 GiB** / 7,75
:::
:::

## Sistem nerede kırılır? {data-kod="Z11 KIRILMA"}

![](../kanit/kirilma-deneyi.png){.genis}

::: {.etiketler}
[[KAFKA 84 SN DURDU]{.kod}kayıp 0]{.etiket} [[S3 86 SN DURDU]{.kod}Spark 103,0 sn bekledi]{.etiket} [[~2.750 OLAY/SN]{.kod}kırılmadı]{.etiket} [[GEÇ VERİ %30]{.kod}%3,67 kayıp ✗]{.etiket}
:::

## Üç bulgu {data-kod="ÖZET"}

::: {.sayilar}
::: {.s .turuncu}
[01 · WATERMARK]{.k} [25 dk]{.n} [geç veri kaybını sınırın altında tutuyor]{.e}
:::
::: {.s}
[02 · ATOMİK YAZMA]{.k} [Delta]{.n} [yarım kalan yazmayı görünmez yapıyor]{.e}
:::
::: {.s}
[03 · TAM BİR KEZ]{.k} [0 / 0]{.n} [kesinti ve yükte kayıp ve çift yok]{.e}
:::
:::

[github.com/omeryazicigill/BSM461_Proje_2_B231210383]{.kod style="margin-top:auto;font-size:20pt"}
