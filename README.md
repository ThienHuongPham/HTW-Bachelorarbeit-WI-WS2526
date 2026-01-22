# Bachelorarbeit-WI-HTW-WS2526

## Project Structure

```text
benchmark/
├── tpcds/
│   ├── __init__.py
│   ├── build_tpcds.sh         # Compile TPC-DS data generator tool
│   └── data_utils.py
├── utils/
├── requirements.txt           # Python dependencies
├── run_scenario_a.py          # Calibration test
├── run_scenario_b.py          # Main benchmark scenario
└── analysis.ipynb             # For parsing logs and generating graphs
kafka/
└── docker-compose.yml
latex/
├── .texbuild/
│   └── thesis.pdf             # Compiled PDF output of the thesis
├── chapters/                  # Individual .tex files for each chapter
├── pictures/                  # Images and plotted graphs
├── references/                # Bibliography files (.bib)
├── settings/                  # Preamble
└── thesis.tex                 # Main LaTeX entry point
minio/
└── docker-compose.yml      
.gitignore                   
README.md       
```   

## Prerequisite
- Download TPC-DS benchmark from https://www.tpc.org/tpc_documents_current_versions/current_specifications5.asp and add inside **tpcds/** folder
```text
tpcds/
   ├── tcpds_kit/               ←----------- Add here
   ├── __init__.py
   ├── build_tpcds.sh       
   └── data_utils.py
```   

## Execution steps
1. Download TPC-DS benchmark as mentioned in Prerequisite and run **build_tpcds.sh** to compile data generator tool
2. Create virtual environment based on **requirements.txt** (The versions were used are Python 3.11.14 and Java 17.0.17)
3. Start MinIO and Kafka containers (`docker compose up -d`)
4. Copy test data into Kafka container (for main benchmark scenario):
```bash
cd benchmark
head -n 200000 data/raw/web_sales.jsonl > /tmp/web_sales_small.jsonl
docker cp /tmp/web_sales_small.jsonl broker:/tmp/web_sales_small.jsonl
```
5. Start calibration test by:
```bash
cd benchmark
python run_scenario_a.py 
```
Arguments here are: 
- **--format**: type=str, required=True, choices=["delta", "hudi", "iceberg"]
- **--count**: type=int, default=1_000_000, help="Records to preload into Kafka"
- **--scale**: type=int, default=5, help="TPC-DS scale for generation if raw missing"
- **--workload**: type=str, default="insert", choices=["insert", "upsert"]
- **--optimized**: type=int, default=0, choices=[0, 1], help="0 = out-of-the-box/COW, 1 = tuned/MOR"
6. Start main benchmark scenario by:
```bash
cd benchmark
python run_scenario_b.py 
```
Arguments here are: 
- **--format**: type=str, required=True, choices=["delta", "hudi", "iceberg"]
- **--workload**: type=str, default="insert", choices=["insert", "upsert"]
- **--optimized**: type=int, default=0, choices=[0, 1], help="0 = out-of-the-box/COW, 1 = tuned/MOR"
- **--rate**: type=int, default=20000, help="Kafka production rate (records/sec)"
- **--duration**: type=int, default=3, help="Duration in minutes"

