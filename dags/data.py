from airflow.decorators import dag, task
from datetime import datetime
import requests
import psycopg2

def extract_weather():
    try:
        response = requests.get("https://api.open-meteo.com/v1/forecast?latitude=30.04&longitude=31.24&current=temperature_2m,wind_speed_10m,relative_humidity_2m&timezone=auto")
        data = response.json()
        return data
    except requests.exceptions.RequestException as e:
        print(f"Failed to fetch weather data: {e}")
        return None


def parse_weather_data(weather_data):
    latitude = weather_data['latitude']
    longitude = weather_data['longitude']
    timezone = weather_data['timezone']
    elevation = weather_data['elevation']

    time = weather_data['current']['time']
    temperature = weather_data['current']['temperature_2m']
    wind_speed = weather_data['current']['wind_speed_10m']
    humidity = weather_data['current']['relative_humidity_2m']

    return (latitude, longitude, timezone, elevation, time, temperature, wind_speed, humidity)


def load_to_star_schema(cursor, parsed_data):
    latitude, longitude, timezone, elevation, time, temperature, wind_speed, humidity = parsed_data

    full_date = time.split("T")[0]
    date_obj = datetime.strptime(full_date, "%Y-%m-%d")
    day_of_week = date_obj.strftime("%A")
    month = date_obj.month
    year = date_obj.year

    cursor.execute(
        """
        INSERT INTO dim_location (latitude, longitude, timezone, elevation)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (latitude, longitude)
        DO UPDATE SET
            timezone = EXCLUDED.timezone,
            elevation = EXCLUDED.elevation;
        """,
        (latitude, longitude, timezone, elevation)
    )

    cursor.execute(
        """
        INSERT INTO dim_date (full_date, day_of_week, month, year)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (full_date)
        DO UPDATE SET
            day_of_week = EXCLUDED.day_of_week,
            month = EXCLUDED.month,
            year = EXCLUDED.year;
        """,
        (full_date, day_of_week, month, year)
    )

    cursor.execute(
        """
        INSERT INTO fact_weather_readings (latitude, longitude, full_date, time, temperature, wind_speed, humidity)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        (latitude, longitude, full_date, time, temperature, wind_speed, humidity)
    )


@dag(
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["weather"]
)
def weather_pipeline():

    @task
    def extract_task():
        return extract_weather()

    @task
    def parse_task(raw_data):
        return parse_weather_data(raw_data)

    @task
    def load_task(parsed_data):
        conn = psycopg2.connect(
            host="postgres",
            port=5432,
            dbname="postgres",
            user="postgres",
            password="postgres"
        )
        cursor = conn.cursor()
        load_to_star_schema(cursor, parsed_data)
        conn.commit()
        cursor.close()
        conn.close()

    raw = extract_task()
    parsed = parse_task(raw)
    load_task(parsed)


weather_pipeline()