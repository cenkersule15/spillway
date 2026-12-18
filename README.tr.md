# Spillway

[Türkçe](README.tr.md) · [English](README.md) · [Deutsch](README.de.md) · [Polski](README.pl.md)

Spillway, Parquet dosyalarından filtreli grup toplamları hesaplayan bir Rust sorgu motorudur. Örneğin, tutarı en az 100 sent olan işlemleri seçer ve her grup için işlem sayısı ile toplam tutarı çıkarır. Satır tamponu dolunca ara sonuçları diske yazar ve sıralı parçaları birleştirir. DuckDB örnek veriyi üretir ve sonuçları doğrular; sorguyu Spillway çalıştırır.

## Desteklenen sorgu

```sql
SELECT group_id, COUNT(*) AS row_count, SUM(amount_cents) AS total_cents
FROM events
WHERE amount_cents >= 100
GROUP BY group_id
ORDER BY group_id;
```

`group_id` ve `amount_cents` sütunları boş değer içermeyen işaretli BIGINT olmalıdır. Sütun sırası önemli değildir. Tutarlar sent cinsinden tam sayıdır; toplamlar 128 bit işaretli tam sayı olarak hesaplanır. Diğer sütunlar okunmaz. Parquet için sıkıştırmasız, Snappy ve Zstd desteklenir; Arrow verileri en fazla 4.096 satırlık gruplar hâlinde okunur. Motor bu sorgu akışını uygular ve genel amaçlı bir SQL ayrıştırıcısı içermez.

## macOS veya Linux üzerinde çalıştırma

Kararlı Rust sürümünü, Cargo’yu ve Python 3.12’yi kur. Benchmark macOS’te BSD time, Linux’ta GNU time kullanır (gerekirse `time` paketini kur). Proje dizininde:

```sh
cargo build --locked --release
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python tests/verify.py
python tools/benchmark.py
```

Benchmark, `benchmark-output/` altında özet CSV’yi, tekil ölçümleri, ortam bilgilerini ve Parquet verisini oluşturur. Her denemede sıralı sonuç CSV’sinin SHA-256 özeti DuckDB çıktısıyla karşılaştırılır. Medyan çalışma süresi, medyan tepe süreç belleği (RSS) ve mantıksal disk yazma/okuma miktarı ayrı raporlanır. Süre, Parquet çözümlemeyi ve CSV yazımını içerir. Dosya sistemi önbelleği denetlenmez.

64 KiB satır tamponu ve 100 sent alt sınırıyla sorguyu doğrudan çalıştırmak için:

```sh
target/release/spillway 65536 100 benchmark-output/events.parquet > results.csv
```

İsteğe bağlı dördüncü argüman, geçici disk dosyaları için mevcut bir üst dizindir. Girdi yolu olarak `-` verilirse program standart girdiden başlıksız tam sayı çiftleri okur. Sonuç CSV’si stdout’a, sayaçlar JSON olarak stderr’e yazılır.

## Motor nasıl çalışır?

1. Yalnızca gerekli iki sütunu okur ve eşik altındaki satırları eler.
2. Tamponu grup anahtarına göre sıralar; aynı gruba ait satırların sayısını ve toplamını hesaplar. Tüm satırlar tampona sığarsa diske yazmaz.
3. Tampon dolduğunda sıralı ara sonuçları sabit boyutlu kayıtlar hâlinde diske yazar. Aynı birleştirme düzeyindeki parçaları işlem sırasında birleştirir.
4. Kalan parçaları iki okuyucu ve bir yazıcıyla birleştirip her grup için sıralı bir CSV satırı üretir. Normal çıkışta ve ele alınan hatalarda geçici dosyaları temizler.

Bellek bütçesi **satır tamponuna** uygulanır. Arrow, dosya tamponları ve diğer çalışma yapıları ayrıca bellek kullanır. Disk sayaçları fiziksel disk trafiğini değil, motorun okuduğu ve yazdığı mantıksal baytları sayar. Program zorla durdurulursa geçici dizin kalabilir.

## Ölçülen sonuç

Linux x86-64 üzerinde 1.000.000 girdi satırı, filtreden geçen 840.095 satır ve 100.000 çıktı grubu. Üç bütçenin her biri üç kez çalıştırıldı; dokuz çıktının tamamı DuckDB ile birebir eşleşti. [Ham ölçümler ve ortam bilgileri](docs/benchmark).

| Satır tamponu | Medyan süre | Medyan tepe RSS | Disk parçası | Mantıksal yazma |
| --- | ---: | ---: | ---: | ---: |
| 64 KiB | 265 ms | 4,82 MiB | 206 | 162,72 MiB |
| 1 MiB | 143 ms | 5,78 MiB | 13 | 60,31 MiB |
| 16 MiB | 72 ms | 17,27 MiB | 0 | 0 MiB |

Bu deneyde 64 KiB ayarı, 16 MiB’ye göre yaklaşık %72 daha düşük tepe RSS kullandı. Karşılığında daha çok disk trafiği oluştu ve sorgu daha uzun sürdü. DuckDB burada hız rakibi olarak değil, doğruluk referansı olarak kullanıldı.

### Daha büyük veriyle dene

```sh
python tools/benchmark.py --rows 5000000 --groups 200000 \
  --budgets-kib 64 1024 65536 --repeat 3 --out benchmark-large
```
