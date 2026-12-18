# Spillway

[Türkçe](README.tr.md) · [English](README.md) · [Deutsch](README.de.md) · [Polski](README.pl.md)

Spillway to silnik zapytań w Rust, który filtruje dane z plików Parquet i oblicza sumy w grupach. Może na przykład wybrać transakcje od 100 centów i policzyć liczbę oraz łączną wartość transakcji w każdej grupie. Gdy bufor wierszy się zapełni, silnik zapisuje posortowane wyniki pośrednie na dysku, a następnie je scala. DuckDB generuje dane testowe i sprawdza wyniki. Samo zapytanie wykonuje Spillway.

## Obsługiwane zapytanie

```sql
SELECT group_id, COUNT(*) AS row_count, SUM(amount_cents) AS total_cents
FROM events
WHERE amount_cents >= 100
GROUP BY group_id
ORDER BY group_id;
```

Kolumny `group_id` i `amount_cents` muszą mieć typ BIGINT ze znakiem i nie mogą zawierać wartości NULL. Kolejność kolumn jest dowolna. Kwoty to całkowite liczby centów, a sumy są przechowywane jako 128-bitowe liczby całkowite ze znakiem. Pozostałe kolumny są pomijane. Silnik obsługuje Parquet bez kompresji oraz z kompresją Snappy lub Zstd i odczytuje do 4096 wierszy w partii Arrow. Obsługuje ten konkretny rodzaj zapytania i nie zawiera uniwersalnego parsera SQL.

## Uruchomienie na macOS lub Linuksie

Zainstaluj stabilną wersję Rust z Cargo oraz Python 3.12. Benchmark korzysta z BSD time na macOS i GNU time na Linuksie (w razie potrzeby zainstaluj pakiet `time`). W katalogu projektu:

```sh
cargo build --locked --release
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python tests/verify.py
python tools/benchmark.py
```

W `benchmark-output/` znajdziesz podsumowanie, pojedyncze pomiary, informacje o środowisku i wygenerowany plik Parquet. Przy każdej próbie skrót SHA-256 całego posortowanego pliku CSV jest porównywany z wynikiem DuckDB. Raport obejmuje medianę czasu wykonania, medianę szczytowej pamięci rezydentnej (RSS) i logiczną liczbę bajtów operacji dyskowych. Pomiar czasu obejmuje dekodowanie Parquet i zapis CSV. Stan pamięci podręcznej systemu plików nie jest kontrolowany.

Bezpośrednie uruchomienie z buforem 64 KiB i progiem 100 centów:

```sh
target/release/spillway 65536 100 benchmark-output/events.parquet > results.csv
```

Opcjonalny czwarty argument wskazuje istniejący katalog na pliki tymczasowe. Ścieżka `-` oznacza odczyt par liczb całkowitych bez nagłówka ze stdin. Wynik CSV trafia na stdout, a liczniki w formacie JSON na stderr.

## Jak działa silnik?

1. Odczytuje tylko dwie potrzebne kolumny i odrzuca wiersze z kwotą poniżej progu.
2. Sortuje bufor według klucza grupy i agreguje wiersze o tym samym kluczu. Jeśli wszystkie wiersze mieszczą się w buforze, zapis na dysk nie jest potrzebny.
3. Po zapełnieniu bufora zapisuje posortowane serie rekordów o stałej długości. Serie z tego samego poziomu scala już podczas przetwarzania.
4. Scala pozostałe serie przy użyciu dwóch czytników i jednego programu zapisującego. Zwraca po jednym wierszu CSV na grupę, w kolejności kluczy. Usuwa pliki tymczasowe po normalnym zakończeniu i przy obsłużonych błędach.

Limit dotyczy **bufora wierszy**. Arrow, bufory wejścia i wyjścia oraz inne struktury potrzebują dodatkowej pamięci. Liczniki pokazują logiczną liczbę odczytanych i zapisanych bajtów, a nie fizyczny ruch na dysku. Nagłe przerwanie procesu może pozostawić katalog tymczasowy.

## Wyniki pomiaru

Linux x86-64: 1 000 000 wierszy wejściowych, 840 095 po filtrowaniu i 100 000 grup wynikowych. Dla każdego z trzech limitów wykonano trzy próby. Wszystkie dziewięć plików wynikowych dokładnie zgadzało się z DuckDB. [Surowe pomiary i informacje o środowisku](docs/benchmark).

| Bufor wierszy | Mediana czasu | Mediana szczytowego RSS | Serie na dysku | Logiczny zapis |
| --- | ---: | ---: | ---: | ---: |
| 64 KiB | 265 ms | 4,82 MiB | 206 | 162,72 MiB |
| 1 MiB | 143 ms | 5,78 MiB | 13 | 60,31 MiB |
| 16 MiB | 72 ms | 17,27 MiB | 0 | 0 MiB |

W tym pomiarze ustawienie 64 KiB dało około 72% niższy szczytowy RSS niż 16 MiB, kosztem większej liczby operacji dyskowych i dłuższego czasu wykonania. DuckDB służy do sprawdzania poprawności, a nie do porównywania szybkości.

### Próba na większym zbiorze

```sh
python tools/benchmark.py --rows 5000000 --groups 200000 \
  --budgets-kib 64 1024 65536 --repeat 3 --out benchmark-large
```
