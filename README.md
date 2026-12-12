# Seattle_X_Persona

An end-to-end data pipeline that collects real-time Seattle transit data from the
[OneBusAway (OBA) API](https://developer.onebusaway.org/), builds a training dataset,
and trains machine learning models that predict **how many seconds a bus will take to reach a stop**.

The pipeline runs in **Apache Airflow**, validates data with **Pandera**, and stores its output in a
**bronze / silver / gold** layout. Every table is written as a Snappy-compressed Parquet file to S3
(`s3://seattle-x-persona/{bronze,silver,gold}`); the AWS Emulator stands in for S3 during local testing.

![pipeline diagram](orchestration/diagram.png)

---

## How it works

The project covers every route that serves stops within 2.5 km of the University District
(47.6593, -122.3132). That is currently about 25 routes, covering King County Metro buses and Sound Transit Link.

| Stage | Airflow DAG | Schedule | Output layer |
|---|---|---|---|
| 1. Static schedule | `elt_oba_static_schedule` ([makeden.py](orchestration/dags/makeden.py)) | daily | **bronze**: routes, trips, stops, stop/route links, scheduled timestamps |
| 2. Check schedule + features | `etl_training_features` ([build_training_features.py](orchestration/dags/build_training_features.py)) | daily at 00:04 | **silver**: when to poll each stop, plus the real-time features it collects |
| 3. Labels | `etl_training_labels` ([build_training_labels.py](orchestration/dags/build_training_labels.py)) | hourly at :55 | **gold**: features joined to the actual departure times (`trip_time`) |
| 4. Modelling | Jupyter notebooks in [ml/](ml/) | manual | trained and evaluated models |

### 1. Static schedule → bronze
[load_static.py](transformations/load_static.py)
- Finds the routes near the U-District (`stops_for_location`).
- For each route, it pulls the full schedule (`schedule_for_route`) and builds five tables:
  `route`, `trip`, `stop`, `stop_route` and `timestamp`.
- It decodes each trip's route polyline, projects it to metres with `pyproj`/`shapely`, and computes the
  **average distance between stops** for each trip.
- Pandera schemas in [load_static_schema.py](transformations/load_static_schema.py) check every table.

### 2. Check schedule and training features → silver
[load_check_schedule.py](transformations/load_check_schedule.py)
- Uses the static timestamps to plan when to poll each stop: 3 checks before and 3 after each scheduled
  departure, 5 minutes apart. Departures that are close together are merged so the same stop isn't requested twice.
- The checks are grouped into 20-minute **system check** windows, which keeps the number of API calls low.

[load_training_features.py](transformations/load_training_features.py)
- At each system check time, it calls `arrival_and_departure` for the scheduled stops and keeps only buses that report real-time data.
- It builds these features:

| Feature | Meaning |
|---|---|
| `route_id` | route (one-hot encoded for modelling) |
| `stop_seq` | position of the stop along the trip |
| `day_type` | `True` on a weekday |
| `rush_hour_status` | `True` during rush hour (06:30–09:30 and 15:00–18:30) |
| `far_status` | `True` when the bus is more than half the average stop spacing away |
| `distance` | metres between the bus and the stop |

### 3. Labels → gold
[load_training_labels.py](transformations/load_training_labels.py)
- Looks back over each stop's arrivals for the last N hours and finds the **actual** (predicted, then confirmed) departure time.
- Label: `trip_time` = actual departure − observation time, in seconds.
- New rows are added to `gold/training.parquet` and duplicates are removed.

### 4. Modelling
- [ml/exploring.ipynb](ml/exploring.ipynb): data checks, then Ridge, SVR, Random Forest and XGBoost,
  each tuned with a grid search and 5-fold cross-validation.
- [ml/deep.ipynb](ml/deep.ipynb): a fully connected neural network (PyTorch) with layers
  input → 320 → 200 → 100 → 50 → 5 → 1. It follows the paper's design: Min-Max scaling, an 80/20 split, and early stopping.

Results on the held-out 20% test set (about 77k gold rows):

| Model | Test RMSE (s) | Test R² |
|---|---|---|
| Baseline (predict the mean) | 294.9 | – |
| Linear (Ridge) | 260.9 | 0.22 |
| SVM (RBF SVR) | 245.4 | 0.31 |
| FCNN (PyTorch) | 229.3 | 0.40 |
| XGBoost | 220.8 | 0.44 |
| **Random Forest** | **214.6** | **0.47** |

> `rush_hour_status` is currently `True` for every row, so it adds no information yet.
> It will become useful once off-peak data is collected.

---

## Repository layout

```
Seattle_X_Persona/
├── orchestration/          # Airflow project (separate git repo)
│   ├── dags/               # DAG definitions
│   │   └── transformations/  # Airflow versions of the transformation scripts
│   ├── airflow_varibles.json # Airflow Variables to import
│   ├── airflow-setup.sh
│   └── diagram.png
├── transformations/        # standalone versions of the pipeline scripts (write to ./tables, ./training)
├── s3-storage/             # older local CSV copies of the layers (the pipeline now writes Parquet to S3)
│   ├── bronze/             # static schedule tables
│   ├── silver/             # check schedules and training features
│   └── gold/               # training data (features + trip_time label)
├── ml/                     # modelling notebooks
├── aws/                    # AWS Emulator docker-compose for local S3
└── Architecture.sba        # architecture diagram source
```

---

## Getting started

### Prerequisites
- Python 3.10+
- An OneBusAway API key ([request one here](https://www.soundtransit.org/help-contacts/business-information/open-transit-data-otd))

### Install
```bash
python -m venv venv
source venv/bin/activate
pip install apache-airflow onebusaway pandas pandera geopandas shapely pyproj polyline \
            sortedcontainers python-dotenv
# for the notebooks
pip install jupyter matplotlib scikit-learn xgboost torch
```

### Configure
Create a `.env` file in the project root:
```
ONEBUSAWAY_API_KEY=<your key>
```

### Run the standalone scripts
From [transformations/](transformations/), run them in order:
```bash
cd transformations
python load_static.py            # -> tables/*.csv
python load_check_schedule.py    # -> training/check_schedule.csv
python load_training_features.py # -> training/arrival_status.csv  (run during check windows)
python load_training_labels.py   # -> training/training.csv
```

### Run with Airflow
```bash
cd orchestration
airflow standalone
```
Then import the Variables from [airflow_varibles.json](orchestration/airflow_varibles.json)
(`oba_api_key`, `bronze_url`, `silver_url`, `gold_url`, `example_route`, `use_example_route`).
You can do this in the UI (Admin → Variables) or with `airflow variables import airflow_varibles.json`.
The `*_url` values point at the `s3://seattle-x-persona` bucket, where each layer is stored as `.parquet` objects.


## Roadmap
- Replace the daily feature task with polling at each system check time (possibly using Kafka streaming).
- Collect off-peak and weekend data so `rush_hour_status` and `day_type` carry information.
- Add Pandera schemas for the silver and gold layers.

## Data source
Real-time and schedule data comes from the Puget Sound
[OneBusAway](https://onebusaway.org/) API. It covers King County Metro and Sound Transit.
