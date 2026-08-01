-- Weather Star Schema
-- Run this once against your PostgreSQL database before triggering the DAG.

-- Dimension: location metadata
CREATE TABLE dim_location (
    latitude DECIMAL,
    longitude DECIMAL,
    timezone TEXT,
    elevation DECIMAL,
    PRIMARY KEY (latitude, longitude)
);

-- Dimension: calendar attributes
CREATE TABLE dim_date (
    full_date DATE PRIMARY KEY,
    day_of_week TEXT,
    month INT,
    year INT
);

-- Fact: one row per weather reading
CREATE TABLE fact_weather_readings (
    reading_id SERIAL PRIMARY KEY,
    latitude DECIMAL,
    longitude DECIMAL,
    full_date DATE,
    time TIMESTAMP,
    temperature DECIMAL,
    wind_speed DECIMAL,
    humidity DECIMAL,
    FOREIGN KEY (latitude, longitude) REFERENCES dim_location(latitude, longitude),
    FOREIGN KEY (full_date) REFERENCES dim_date(full_date)
);
