# Spillway

[Türkçe](README.tr.md) · [English](README.md) · [Deutsch](README.de.md) · [Polski](README.pl.md)

Spillway ist eine Abfrage-Engine in Rust, die gefilterte Gruppensummen aus Parquet-Dateien berechnet. Sie kann beispielsweise alle Transaktionen ab 100 Cent auswählen und für jede Gruppe Anzahl und Summe berechnen. Ist der Zeilenpuffer voll, schreibt sie sortierte Zwischenergebnisse auf die Festplatte und führt sie anschließend zusammen. DuckDB erzeugt die Testdaten und prüft das Ergebnis. Die Abfrage selbst führt Spillway aus.

## Unterstützte Abfrage

```sql
SELECT group_id, COUNT(*) AS row_count, SUM(amount_cents) AS total_cents
FROM events
WHERE amount_cents >= 100
GROUP BY group_id
ORDER BY group_id;
```

Die Spalten `group_id` und `amount_cents` müssen vorzeichenbehaftete BIGINT-Werte ohne NULL enthalten. Die Spaltenreihenfolge ist beliebig. Beträge werden in ganzen Cent gespeichert und als vorzeichenbehaftete 128-Bit-Ganzzahlen summiert. Andere Spalten werden übersprungen. Unterstützt werden unkomprimierte Parquet-Dateien sowie Snappy und Zstd; die Arrow-Batches umfassen bis zu 4.096 Zeilen. Die Engine verarbeitet diesen festen Abfrageablauf und enthält keinen allgemeinen SQL-Parser.

## Ausführung unter macOS oder Linux

Installiere stabiles Rust mit Cargo und Python 3.12. Der Benchmark verwendet unter macOS BSD time und unter Linux GNU time (bei Bedarf das Paket `time` installieren). Im Projektverzeichnis:

```sh
cargo build --locked --release
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python tests/verify.py
python tools/benchmark.py
```

Unter `benchmark-output/` liegen die Zusammenfassung, Einzelmessungen, Umgebungsdaten und die erzeugte Parquet-Datei. Jeder Versuch vergleicht den SHA-256-Hash der vollständigen sortierten Ergebnis-CSV mit dem Ergebnis von DuckDB. Erfasst werden die Medianwerte der Laufzeit und des maximalen residenten Prozessspeichers (RSS) sowie die logischen Lese- und Schreibmengen der temporären Dateien. Die Laufzeit umfasst das Dekodieren von Parquet und die CSV-Ausgabe. Der Dateisystem-Cache wird nicht kontrolliert.

Direkte Ausführung mit 64 KiB Zeilenpuffer und einem Schwellenwert von 100 Cent:

```sh
target/release/spillway 65536 100 benchmark-output/events.parquet > results.csv
```

Als optionales viertes Argument kann ein vorhandenes Verzeichnis für temporäre Dateien angegeben werden. Mit `-` als Eingabepfad liest das Programm Ganzzahlpaare ohne Kopfzeile von stdin. Das Ergebnis erscheint als CSV auf stdout, die Zähler als JSON auf stderr.

## Ablauf

1. Nur die benötigten Spalten lesen und Zeilen unterhalb des Schwellenwerts verwerfen.
2. Gepufferte Zeilen nach Gruppenschlüssel sortieren und gleiche Schlüssel zusammenfassen. Passen alle Zeilen in den Puffer, entfällt das Schreiben temporärer Dateien.
3. Bei vollem Puffer sortierte Zwischenläufe mit fester Datensatzbreite schreiben. Läufe derselben Stufe werden bereits während der Verarbeitung zusammengeführt.
4. Die verbleibenden Läufe mit zwei Lesern und einem Schreiber zusammenführen. Pro Gruppe wird eine CSV-Zeile in Schlüsselreihenfolge ausgegeben. Temporäre Dateien werden bei regulärem Ende und behandelten Fehlern entfernt.

Das Budget begrenzt den **Zeilenpuffer**. Arrow, E/A-Puffer und weitere Datenstrukturen benötigen zusätzlichen Speicher. Die Zähler erfassen logische Bytes und keine physischen Datenträgerzugriffe. Nach einem abrupten Abbruch kann das temporäre Verzeichnis zurückbleiben.

## Messergebnis

Linux x86-64: 1.000.000 Eingabezeilen, davon 840.095 nach dem Filter, und 100.000 Ergebnisgruppen. Je Budget gab es drei Versuche. Alle neun Ausgaben stimmten exakt mit DuckDB überein. [Rohmessungen und Umgebungsdaten](docs/benchmark).

| Zeilenpuffer | Median der Laufzeit | Median des maximalen RSS | Zwischenläufe | Logisch geschrieben |
| --- | ---: | ---: | ---: | ---: |
| 64 KiB | 265 ms | 4,82 MiB | 206 | 162,72 MiB |
| 1 MiB | 143 ms | 5,78 MiB | 13 | 60,31 MiB |
| 16 MiB | 72 ms | 17,27 MiB | 0 | 0 MiB |

Bei 64 KiB lag der maximale RSS in diesem Versuch rund 72 % unter dem Wert bei 16 MiB. Dafür stiegen die Menge der temporären E/A und die Laufzeit. DuckDB dient der Korrektheitsprüfung; seine Geschwindigkeit wird hier nicht verglichen.

### Versuch mit mehr Daten

```sh
python tools/benchmark.py --rows 5000000 --groups 200000 \
  --budgets-kib 64 1024 65536 --repeat 3 --out benchmark-large
```
