# Bachelorarbeit-WI-HTW-WS2526

Dieses Repository enthält den vollständigen Implementierungs-, Benchmark- und Analysecode sowie die während der Experimente erhobenen Metrik-Logs für die Bachelorarbeit: **"Benchmarking Open Table Formats in a Streaming On-Premise Data Lakehouse"**. Ziel der Arbeit ist der Vergleich offener Tabellenformate (Delta Lake, Apache Iceberg, Apache Hudi) unter kontinuierlicher Dateningestion mithilfe von Apache Kafka und Apache Spark in einer "on-premise" Lakehouse-Umgebung

## Repository-Struktur

```text
benchmark/
├── data/metrics/              # Während der Benchmarks erfasste Metrik-Logs
├── tpcds/
│   ├── __init__.py
│   ├── build_tpcds.sh         # Kompilierung des TPC-DS-Datengenerators
│   └── data_utils.py
├── utils/                     # Hilfsfunktionen
├── requirements.txt           # Python-Abhängigkeiten
├── run_scenario_a.py          # Szenario A: Calibration Test
├── run_scenario_b.py          # Szenario B: Streaming Benchmark
└── analysis.ipynb             # Auswertung der Logs und Generierung der Diagramme

kafka/
└── docker-compose.yml         # Kafka-Setup

minio/
└── docker-compose.yml         # MinIO

latex/
├── .texbuild/
│   └── thesis.pdf             # Kompilierte PDF-Version der Arbeit
├── chapters/                  # Einzelne Kapitel (.tex)
├── pictures/                  # Abbildungen und Diagramme
├── references/                # Literaturverzeichnis (.bib)
├── settings/                  # LaTeX-Präambel
└── thesis.tex                 # Haupt-LaTeX-Datei

.gitignore
README.md
```   

## Prerequisite
Der TPC-DS Benchmark muss manuell heruntergeladen werden: https://www.tpc.org/tpc_documents_current_versions/current_specifications5.asp. Anschließend ist der Inhalt wie folgt platzieren:
```text
tpcds/
   ├── tcpds_kit/               ←----------- hier einfügen
   ├── __init__.py
   ├── build_tpcds.sh       
   └── data_utils.py
```   

## Ausführungsanleitung
1. TPC-DS herunterladen und Datengenerator mit folgendem Skript kompilieren:
   ```bash
   cd benchmark/tpcds
   ./build_tpcds.sh
   ```
2. Virtuelle Umgebung mit **requirements.txt** erstellen (Verwendete Versionen sind Python 3.11.14 und Java 17.0.17)
3. Kafka und MinIO starten (`docker compose up -d`)
4. Calibration Test:
   ```bash
   cd benchmark
   python run_scenario_a.py 
   ```
   Parameter: 
   - **--format**: type=str, required=True, choices=["delta", "hudi", "iceberg"]
   - **--count**: type=int, default=1_000_000, help="Records to preload into Kafka"
   - **--scale**: type=int, default=5, help="TPC-DS scale for generation if raw missing"
   - **--workload**: type=str, default="insert", choices=["insert", "upsert"]
   - **--optimized**: type=int, default=0, choices=[0, 1], help="0 = out-of-the-box/COW, 1 = tuned/MOR"
5. Streaming Benchmark:
   ```bash
   cd benchmark
   python run_scenario_b.py 
   ```
   Parameter: 
   - **--format**: type=str, required=True, choices=["delta", "hudi", "iceberg"]
   - **--workload**: type=str, default="insert", choices=["insert", "upsert"]
   - **--optimized**: type=int, default=0, choices=[0, 1], help="0 = out-of-the-box/COW, 1 = tuned/MOR"
   - **--rate**: type=int, default=20000, help="Kafka production rate (records/sec)"
   - **--duration**: type=int, default=3, help="Duration in minutes"

## Datenmanagementplan
- **Datenursprung/Softwarepaket**: Im Rahmen der Bachelorarbeit werden technische Log‑ und Metrikdaten aus Benchmarkläufen erhoben, die ausschließlich zu Forschungszwecken für diese Arbeit erhoben werden und keine personenbezogenen Daten enthalten. Die Benchmarks werden automatisiert über Python‑Skripte ausgeführt.
- **Zeitraum**: Die Datenerhebung erfolgt im Zeitraum von 01.01.2026 bis 06.02.2026
- **Datenformate und ‑größe**: Die Metrik‑ und Logdaten werden als CSV- und JSON-Dateien gespeichert. Der gesamte Ordner mit den Metriken wurde zu einer 1,92 MB großen zip-Datei komprimiert, und das gesamte Projekt in GitLab hat eine Größe von 16,2 MB.

## Lizenz
Dieses Projekt dient ausschließlich wissenschaftlichen Zwecken im Rahmen einer Bachelorarbeit.
- Autor: Thien Huong Pham
- Studiengang: Wirtschaftsinformatik
- Hochschule: HTW Berlin
- Erstgutachter: Prof. Dr. Martin Kempa
- Zweitgutachter: Gregor Maximilian Flachs
