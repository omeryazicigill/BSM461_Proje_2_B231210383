# -*- coding: utf-8 -*-
"""Z9 · "Satış ve Stok Takibi" Kibana panosunu saved objects API ile kurar ve dışa aktarır.

Ne yapar:
  1) Veri görünümleri (data view / index-pattern) — sabit kimliklerle:
       dv-satis-saatlik   satis_magaza_saatlik, zaman alanı "saat"  → zaman seçiciye bağlı (saatlik çizgi)
       dv-satis-saatlik-z satis_magaza_saatlik, zaman alanı YOK     → "tüm dönem" toplamları (toplam ciro)
       dv-satis-stok      satis_stok          (zamansız: stok bir anlık durumdur)
       dv-satis-urun      satis_urun_ozet     (zamansız: 14 günlük dönem özeti)
       dv-satis-magaza    satis_magaza_ozet   (zamansız: 14 günlük dönem özeti)
  2) 8 görsel (7 istenen + "kritik ürün sayısı"; 0 olan kaynak da görünsün diye ayrı sayaç)
  3) Pano: varsayılan zaman aralığı now-3d → now, otomatik yenileme 30 sn
  4) Hepsini pano/kibana_pano.ndjson'a dışa aktarır (başka bir Kibana'ya _import ile yüklenebilir)

Çalıştırma (bilgisayarda, Kibana localhost:5601'de açıkken):  python3 pano/pano_olustur.py
Yalnızca Python standart kitaplığı kullanır.
"""
import json, os, sys, urllib.request

KIBANA = os.environ.get("KIBANA", "http://localhost:5601")
KLASOR = os.path.dirname(os.path.abspath(__file__))
PANO_ID = "satis-ve-stok-takibi"


def istek(yol, govde=None, yontem="POST"):
    """Kibana API çağrısı (kbn-xsrf başlığı zorunlu)."""
    veri = json.dumps(govde).encode() if govde is not None else None
    r = urllib.request.Request(KIBANA + yol, data=veri, method=yontem,
                               headers={"kbn-xsrf": "bsm461", "Content-Type": "application/json"})
    with urllib.request.urlopen(r, timeout=60) as y:
        return y.read()


# ---------- 1) veri görünümleri ----------
VERI_GORUNUMLERI = [
    ("dv-satis-saatlik", "satis_magaza_saatlik", "satis_magaza_saatlik (saate göre)", "saat"),
    ("dv-satis-saatlik-z", "satis_magaza_saatlik", "satis_magaza_saatlik (tüm dönem)", None),
    ("dv-satis-stok", "satis_stok", "satis_stok", None),
    ("dv-satis-urun", "satis_urun_ozet", "satis_urun_ozet", None),
    ("dv-satis-magaza", "satis_magaza_ozet", "satis_magaza_ozet", None),
]
nesneler = []
for kimlik, indeks, ad, zaman in VERI_GORUNUMLERI:
    oz = {"title": indeks, "name": ad}
    if zaman:
        oz["timeFieldName"] = zaman
    nesneler.append({"type": "index-pattern", "id": kimlik, "attributes": oz})


# ---------- 2) görseller ----------
def arama_kaynagi(sorgu=""):
    return json.dumps({"query": {"query": sorgu, "language": "kuery"}, "filter": [],
                       "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})


def gorsel(kimlik, baslik, dv, vis_tipi, params, aggs, sorgu="", aciklama=""):
    """Klasik (aggregation tabanlı) görsel; veri görünümüne referansla bağlanır."""
    nesneler.append({
        "type": "visualization", "id": kimlik,
        "attributes": {"title": baslik, "description": aciklama, "uiStateJSON": "{}", "version": 1,
                       "visState": json.dumps({"title": baslik, "type": vis_tipi, "params": params, "aggs": aggs}),
                       "kibanaSavedObjectMeta": {"searchSourceJSON": arama_kaynagi(sorgu)}},
        "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": dv}]})


def metrik(i, tip, alan=None, etiket=""):
    p = {"customLabel": etiket}
    if alan:
        p["field"] = alan
    return {"id": str(i), "enabled": True, "type": tip, "schema": "metric", "params": p}


def terimler(i, alan, boy, sira_metrik="1", sema="segment", sira="desc", etiket=""):
    return {"id": str(i), "enabled": True, "type": "terms", "schema": sema,
            "params": {"field": alan, "size": boy, "order": sira, "orderBy": sira_metrik,
                       "otherBucket": False, "missingBucket": False, "customLabel": etiket}}


METRIK_PARAM = {"addTooltip": True, "addLegend": False, "type": "metric",
                "metric": {"percentageMode": False, "useRanges": False, "colorSchema": "Green to Red",
                           "metricColorMode": "None", "colorsRange": [{"from": 0, "to": 10000}],
                           "labels": {"show": True}, "invertColors": False,
                           "style": {"bgFill": "#000", "bgColor": False, "labelColor": False,
                                     "subText": "", "fontSize": 30}}}


def xy_param(tip, seriler, x_baslik, y_baslik, yatay=False, kip="normal"):
    """Klasik XY grafiği parametreleri (line / histogram / horizontal_bar)."""
    return {
        "type": tip, "grid": {"categoryLines": False},
        "categoryAxes": [{"id": "CategoryAxis-1", "type": "category", "position": "left" if yatay else "bottom",
                          "show": True, "style": {}, "scale": {"type": "linear"},
                          "labels": {"show": True, "filter": not yatay, "truncate": 100, "rotate": 0},
                          "title": {"text": x_baslik}}],
        "valueAxes": [{"id": "ValueAxis-1", "name": "LeftAxis-1", "type": "value",
                       "position": "bottom" if yatay else "left", "show": True, "style": {},
                       "scale": {"type": "linear", "mode": kip},
                       "labels": {"show": True, "rotate": 0, "filter": True, "truncate": 100},
                       "title": {"text": y_baslik}}],
        "seriesParams": [{"show": True, "type": "line" if tip == "line" else "histogram", "mode": kip,
                          "data": {"label": et, "id": i}, "valueAxis": "ValueAxis-1",
                          "drawLinesBetweenPoints": True, "lineWidth": 2, "showCircles": True,
                          "interpolate": "linear"} for i, et in seriler],
        "addTooltip": True, "addLegend": True, "legendPosition": "right", "times": [], "addTimeMarker": False,
        "labels": {"show": yatay}, "thresholdLine": {"show": False, "value": 10, "width": 1,
                                                    "style": "full", "color": "#E7664C"},
        "detailedTooltip": True, "palette": {"type": "palette", "name": "default"},
        "fittingFunction": "linear", "radiusRatio": 9, "isVislibVis": True}


# (1) Toplam ciro — tüm dönem, kaynağa göre ayrı (toplu: 05–18 Kasım Parquet; akış: canlı Kafka)
gorsel("g1-toplam-ciro", "Toplam ciro (tüm dönem, kaynağa göre)", "dv-satis-saatlik-z", "metric", METRIK_PARAM,
       [metrik(1, "sum", "net_ciro", "net ciro (₺)"), metrik(2, "sum", "brut_ciro", "brüt ciro (₺)"),
        terimler(3, "kaynak", 5, sema="group")])

# (2) Mağaza başına saatlik ciro — zaman seçiciye bağlı, 1 saatlik kova (UTC'de kesilmiş saat)
gorsel("g2-saatlik-ciro", "Mağaza başına saatlik net ciro", "dv-satis-saatlik", "line",
       xy_param("line", [("1", "net ciro (₺)")], "saat", "net ciro (₺)"),
       [metrik(1, "sum", "net_ciro", "net ciro (₺)"),
        {"id": "2", "enabled": True, "type": "date_histogram", "schema": "segment",
         "params": {"field": "saat", "useNormalizedEsInterval": True, "interval": "h", "drop_partials": False,  # boş saat 0 görünsün (çizgi boşluğu birleştirmesin)
                    "min_doc_count": 0, "extended_bounds": {}, "customLabel": "saat"}},
        terimler(3, "magaza_id", 20, sema="group", etiket="mağaza")])

# (3) Kritik stoktaki ürünler (guncel_stok < kritik_esik), en düşük stok üstte
gorsel("g3-kritik-stok", "Kritik stoktaki ürünler (güncel stok < eşik)", "dv-satis-stok", "table",
       {"perPage": 15, "showPartialRows": False, "showMetricsAtAllLevels": False, "showTotal": False,
        "totalFunc": "sum", "percentageCol": "", "autoFitRowToContent": False},
       [metrik(1, "min", "guncel_stok", "güncel stok"), metrik(2, "max", "kritik_esik", "kritik eşik"),
        metrik(4, "max", "guncelleme_zamani", "son güncelleme"),
        terimler(5, "kaynak", 5, sema="bucket", etiket="kaynak"),
        terimler(6, "urun_id", 100, sema="bucket", sira="asc", etiket="ürün")],
       sorgu="kritik : true")

# (3b) Kritik ürün SAYISI — filters toplaması 0 olan kaynağı da gösterir (toplu stokta kritik ürün yok)
gorsel("g3b-kritik-sayi", "Kritik ürün sayısı (kaynağa göre)", "dv-satis-stok", "metric", METRIK_PARAM,
       [metrik(1, "count", etiket="kritik ürün"),
        {"id": "2", "enabled": True, "type": "filters", "schema": "group",
         "params": {"filters": [{"input": {"query": "kaynak : toplu and kritik : true", "language": "kuery"},
                                 "label": "toplu (18 Kasım sonu)"},
                                {"input": {"query": "kaynak : akis and kritik : true", "language": "kuery"},
                                 "label": "akış (canlı)"}]}}])

# (4) En çok satan 10 ürün (dönem toplamı, adet)
gorsel("g4-cok-satan", "En çok satan 10 ürün (adet)", "dv-satis-urun", "horizontal_bar",
       xy_param("horizontal_bar", [("1", "satılan adet")], "ürün", "satılan adet", yatay=True),
       [metrik(1, "sum", "toplam_adet", "satılan adet"), terimler(2, "urun_adi", 10, etiket="ürün")])

# (5) En çok iade edilen 10 ürün (adet)
gorsel("g5-cok-iade", "En çok iade edilen 10 ürün (adet)", "dv-satis-urun", "horizontal_bar",
       xy_param("horizontal_bar", [("1", "iade adet")], "ürün", "iade adet", yatay=True),
       [metrik(1, "sum", "iade_adet", "iade adet"), terimler(2, "urun_adi", 10, etiket="ürün")])

# (6) Mağaza bazlı satış karşılaştırması (net ciro, büyükten küçüğe)
gorsel("g6-magaza", "Mağaza bazlı satış karşılaştırması (net ciro, 05–18 Kasım)", "dv-satis-magaza", "histogram",
       xy_param("histogram", [("1", "net ciro (₺)")], "mağaza", "net ciro (₺)"),
       [metrik(1, "sum", "net_ciro", "net ciro (₺)"), terimler(2, "magaza_adi", 20, etiket="mağaza")])

# (7) İade oranı = Σ iade adet / Σ satış adet — oran klasik görselde hesaplanamadığı için Vega-Lite.
#     Mağaza başına çubuk + kaynak başına genel oran (kesikli çizgi). Tüm dönem (zaman filtresi yok).
VEGA = {
    "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
    "title": {"text": "İade oranı = Σ iade adet / Σ satış adet (çizgi: kaynağın genel oranı)", "fontSize": 12},
    "data": {"url": {"index": "satis_magaza_saatlik", "body": {"size": 0, "aggs": {
        "k": {"terms": {"field": "kaynak", "size": 5}, "aggs": {
            "m": {"terms": {"field": "magaza_id", "size": 50}, "aggs": {
                "i": {"sum": {"field": "iade_adet"}}, "s": {"sum": {"field": "satis_adet"}}}}}}}}},
        "format": {"property": "aggregations.k.buckets"}},
    "transform": [
        {"flatten": ["m.buckets"], "as": ["mb"]},
        {"calculate": "datum.key", "as": "kaynak"},
        {"calculate": "'mağaza ' + datum.mb.key", "as": "magaza"},
        {"calculate": "datum.mb.i.value", "as": "iade"}, {"calculate": "datum.mb.s.value", "as": "satis"},
        {"calculate": "datum.satis > 0 ? datum.iade / datum.satis : null", "as": "oran"},
        {"joinaggregate": [{"op": "sum", "field": "iade", "as": "ti"}, {"op": "sum", "field": "satis", "as": "ts"}],
         "groupby": ["kaynak"]},
        {"calculate": "datum.ti / datum.ts", "as": "genel"}],
    "encoding": {"color": {"field": "kaynak", "type": "nominal", "title": "kaynak"}},
    "layer": [
        {"mark": {"type": "bar", "tooltip": True},
         "encoding": {"y": {"field": "magaza", "type": "nominal", "title": None,
                            "sort": {"field": "mb.key", "op": "min"}},
                      "yOffset": {"field": "kaynak"},
                      "x": {"field": "oran", "type": "quantitative", "title": "iade oranı",
                            "axis": {"format": ".1%"}}}},
        {"mark": {"type": "rule", "strokeDash": [4, 3], "strokeWidth": 2},
         "encoding": {"x": {"aggregate": "max", "field": "genel"}}},
        {"mark": {"type": "text", "align": "left", "dx": 4, "dy": -6, "fontWeight": "bold"},
         "encoding": {"x": {"aggregate": "max", "field": "genel"}, "y": {"value": 0},
                      "text": {"aggregate": "max", "field": "genel", "format": ".2%"}}}]}
nesneler.append({"type": "visualization", "id": "g7-iade-orani",
                 "attributes": {"title": "İade oranı (mağaza ve kaynak bazında, tüm dönem)", "description": "",
                                "uiStateJSON": "{}", "version": 1,
                                "visState": json.dumps({"title": "İade oranı", "type": "vega",
                                                        "params": {"spec": json.dumps(VEGA, ensure_ascii=False,
                                                                                      indent=1)}, "aggs": []}),
                                "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
                                    {"query": {"query": "", "language": "kuery"}, "filter": []})}},
                 "references": []})

# ---------- 3) pano ----------
# Izgara 48 sütun genişliğinde. (görsel kimliği, x, y, genişlik, yükseklik)
YERLESIM = [("g1-toplam-ciro", 0, 0, 30, 9), ("g3b-kritik-sayi", 30, 0, 18, 9),
            ("g2-saatlik-ciro", 0, 9, 48, 15),
            ("g4-cok-satan", 0, 24, 24, 14), ("g5-cok-iade", 24, 24, 24, 14),
            ("g6-magaza", 0, 38, 30, 15), ("g3-kritik-stok", 30, 38, 18, 15),
            ("g7-iade-orani", 0, 53, 48, 18)]
paneller, refs = [], []
for n, (kimlik, x, y, w, h) in enumerate(YERLESIM, 1):
    paneller.append({"version": "8.15.3", "type": "visualization", "panelIndex": str(n), "embeddableConfig": {},
                     "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(n)}, "panelRefName": f"panel_{n}"})
    refs.append({"name": f"{n}:panel_{n}", "type": "visualization", "id": kimlik})
nesneler.append({"type": "dashboard", "id": PANO_ID, "references": refs, "attributes": {
    "title": "Satış ve Stok Takibi",
    "description": "BSM461 · toplu (05–18 Kasım, kaynak=toplu) ve canlı akış (kaynak=akis) sonuçları. "
                   "Veri analiz/es_aktar.py ile MongoDB + S3 Parquet'ten eşitlenir.",
    "panelsJSON": json.dumps(paneller), "version": 1,
    "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True,
                               "syncTooltips": False, "hidePanelTitles": False}),
    "timeRestore": True, "timeFrom": "now-3d", "timeTo": "now",
    "refreshInterval": {"pause": False, "value": 30000},
    "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"},
                                                              "filter": []})}}})

# ---------- kur + dışa aktar ----------
sonuc = json.loads(istek("/api/saved_objects/_bulk_create?overwrite=true", nesneler))
hatalar = [o for o in sonuc["saved_objects"] if "error" in o]
for o in sonuc["saved_objects"]:
    print(f"  {o['type']:14} {o['id']:22} {'HATA ' + str(o['error']) if 'error' in o else 'tamam'}")
if hatalar:
    sys.exit(1)
ndjson = istek("/api/saved_objects/_export",
               {"objects": [{"type": "dashboard", "id": PANO_ID}], "includeReferencesDeep": True})
with open(os.path.join(KLASOR, "kibana_pano.ndjson"), "wb") as f:
    f.write(ndjson)
satir = ndjson.count(b"\n")
print(f"dışa aktarıldı: pano/kibana_pano.ndjson ({satir} satır) · "
      f"{KIBANA}/app/dashboards#/view/{PANO_ID}")
