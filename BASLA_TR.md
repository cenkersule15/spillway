# Spillway — Mac'te çalıştırma

Spillway Parquet dosyasından iki sütun okur, tutara göre filtreler ve grup bazında toplam alır. Satır tamponu dolduğunda sıralı parçaları diske yazar ve aynı gruba ait sonuçları birleştirir. Kodun kendisi Rust ile çalışır. Python ve DuckDB, örnek veri üretmek ve sonuçları doğrulamak için kullanılır.

1. ZIP dosyasını çıkar. Terminalde veya VS Code terminalinde `Spillway` klasörünü aç.
2. Mac'inde Cargo ve Python 3.12 veya üzeri kuruluysa şu komutları çalıştır:

```bash
cargo build --locked --release
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python tests/verify.py
python tools/benchmark.py
```

`benchmark-output/summary.csv` üç bellek bütçesinin sonucunu gösterir. `verified=True`, sonuç dosyasının DuckDB ile birebir eşleştiği anlamına gelir. `runs=0` olduğunda motor ara sonuçları diske yazmamıştır. `peak_rss_bytes_median` yalnızca satır tamponunun değil, Rust sürecinin toplam tepe bellek kullanımının medyanıdır.

Ölçümlerin örnekleri `docs/benchmark/` altında. Kendi Mac'inde süreler farklı çıkabilir.
