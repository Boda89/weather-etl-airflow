# Weather Star Schema Pipeline

An Apache Airflow pipeline that pulls live weather data from the [Open-Meteo API](https://open-meteo.com/), parses the nested JSON response, and loads it into a PostgreSQL data warehouse modeled as a **star schema**.

Built as a hands-on project to practice API extraction, JSON parsing, dimensional modeling, and Airflow orchestration.

## Architecture

```
Open-Meteo API (JSON)
        │
        ▼
  extract_task()          -- pulls the current weather reading
        │
        ▼
  parse_task()             -- flattens the nested JSON into plain values
        │
        ▼
  load_task()                -- upserts dimensions, inserts the fact row
        │
        ▼
  PostgreSQL (star schema)
```

### Star Schema Design

| Table | Type | Key | Notes |
|---|---|---|---|
| `dim_location` | Dimension | Composite PK (`latitude`, `longitude`) | Location metadata (timezone, elevation). Upserted — one row per coordinate pair. |
| `dim_date` | Dimension | PK (`full_date`) | Calendar attributes (day of week, month, year). Upserted — one row per calendar day. |
| `fact_weather_readings` | Fact | PK (`reading_id`, auto-increment) | One row per reading. Foreign keys to both dimensions. Grows every run — this is the append-only measurement table. |

Dimensions are **upserted** (`INSERT ... ON CONFLICT DO UPDATE`) because the same location or date can recur across runs. The fact table is **insert-only**, since each pipeline run represents a new observation in time.

## Tech Stack

- **Python** — extraction, parsing, and loading logic
- **Apache Airflow (TaskFlow API)** — orchestration, hourly scheduling
- **PostgreSQL** — star schema warehouse
- **Astro CLI / Docker** — local Airflow runtime
- **Requests** — API calls

## Project Structure

```
weather-star-schema-pipeline/
├── README.md
├── requirements.txt
├── schema.sql          # CREATE TABLE statements for the star schema
└── dags/
    └── weather_dag.py   # Airflow DAG + extract/parse/load logic
```

## How to Run

1. **Set up an Astro / Airflow project** (or use an existing one):
   ```bash
   astro dev init
   astro dev start
   ```

2. **Create the star schema** — connect to the project's Postgres and run `schema.sql`:
   ```bash
   docker exec -it <your-postgres-container> psql -U postgres -f schema.sql
   ```

3. **Add the DAG** — copy `dags/weather_dag.py` into your Astro project's `dags/` folder.

4. **Install dependencies** inside the Airflow environment:
   ```bash
   pip install -r requirements.txt
   ```

5. **Trigger the DAG** — open the Airflow UI (usually `http://localhost:8080`), find `weather_pipeline`, and trigger it manually or let it run on its `@hourly` schedule.

## Key Design Decisions

- **Composite key for `dim_location`**: since `latitude`/`longitude` are naturally unique per location, there's no need for a surrogate `SERIAL` key.
- **Separate `dim_date` table**: splitting date attributes out of the fact table makes time-based analysis (e.g. "average temperature per weekday") a simple join instead of repeated date-extraction logic in every query.
- **Upsert vs. insert**: dimensions change rarely and should stay deduplicated; the fact table is a time series and should accumulate.
- **Error handling**: the extract step wraps the API call in a `try/except` so a failed request doesn't crash the DAG — it fails gracefully and logs the reason.

## Possible Next Steps

- Add data quality checks (e.g. reject readings with implausible temperature values)
- Backfill historical data instead of only capturing "current" readings
- Extend to multiple cities (the schema already supports it via the composite location key)
