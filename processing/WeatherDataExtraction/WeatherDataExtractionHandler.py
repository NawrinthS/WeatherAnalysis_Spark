import os
import requests
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    FloatType,
    StringType,
    StructField,
    StructType,
)

from WeatherDataExtractionArgs import WhetherDataExtractArgs

# Build Spark Session
def build_spark_session(is_local: bool) -> SparkSession:
    if is_local:
        return (
            SparkSession.builder.appName("OpenMeteoHourlyExtraction-Local")
            .master("local[*]")
            .getOrCreate()
        )
    
    return SparkSession.builder.appName("Open Meteo HourlyExtraction").getOrCreate()


#Method to fetch hourly weather data from Open-Metro API
WeatherRow = tuple[str, float, float, str, float, float, float]
def fetch_hourly_weather(rows, target_date: str, xbatch_size: int = 5) -> list[WeatherRow]:
    results: list[WeatherRow] = []
    rows_list = list(rows)
    api_url = "https://api.open-meteo.com/v1/forecast"

    with requests.Session() as session:
        for start_idx in range(0, len(rows_list), batch_size):
            batch = rows_list[start_idx : start_idx + batch_size]

            lats = ",".join(str(row["lat"]) for row in batch)
            lons = ",".join(str(row["lon"]) for row in batch)

            params = {
                "latitude": lats,
                "longitude": lons,
                "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m",
                "start_date": target_date,
                "end_date": target_date,
            }

            try:
                response = session.get(api_url, params=params, timeout=15)
                if response.status_code != 200:
                    cities = ", ".join(
                        f"{r['country']} -> {r['City']}" for r in batch
                    )
                    print(
                        f"API Error for batch [{cities}]: Status {response.status_code}"
                    )
                    continue

                payload = response.json()
                # Open-Meteo returns a dict for 1 location and a list for >1 locations
                location_items = payload if isinstance(payload, list) else [payload]

                if len(location_items) != len(batch):
                    print(
                        f"Warning: expected {len(batch)} location responses, got {len(location_items)}"
                    )

                for row, loc_data in zip(batch, location_items):
                    city = row["City"]
                    lat = float(row["lat"])
                    lon = float(row["lon"])
                    country = row["country"]

                    hourly = loc_data.get("hourly", {})
                    times = hourly.get("time", [])
                    temps = hourly.get("temperature_2m", [])
                    humidities = hourly.get("relative_humidity_2m", [])
                    winds = hourly.get("wind_speed_10m", [])

                    for t, temp, hum, wind in zip(times, temps, humidities, winds):
                        results.append((
                            str(country),
                            str(city),
                            lat,
                            lon,
                            str(t),
                            float(temp) if temp is not None else 0.0,
                            float(hum) if hum is not None else 0.0,
                            float(wind) if wind is not None else 0.0,
                        ))
            except Exception as e:
                cities = ", ".join(f"{r['country']} -> {r['City']}" for r in batch)
                print(f"Failed batch [{cities}]: {e}")

    return results


def main() -> None:
    args = WhetherDataExtractArgs.from_cli()
    spark = build_spark_session(args.is_local)

    df_coords = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(args.static_coord_file)
    )

    if "country" in df_coords.columns:
        df_coords = df_coords.filter(df_coords["country"].isin(list(args.countries)))

    rows = df_coords.collect()

    schema = StructType([
        StructField("country", StringType(), True),
        StructField("City", StringType(), True), 
        StructField("latitude", FloatType(), True),
        StructField("longitude", FloatType(), True),
        StructField("timestamp", StringType(), True),
        StructField("temperature_2m", FloatType(), True),
        StructField("relative_humidity_2m", FloatType(), True),
        StructField("wind_speed_10m", FloatType(), True),
    ])

    all_results = []
    for target_date in args.partition:
        all_results.extend(fetch_hourly_weather(rows, target_date))

    df_weather_final = spark.createDataFrame(all_results, schema)
    df_weather_final.show(24, truncate=False)

    if (not args.is_local):
        df_weather_final.write.mode("overwrite").parquet(args.output_path)
    else:
        print(f"Spark UI available at: {spark.sparkContext.uiWebUrl}")
        input("Press Enter to stop Spark and exit...")


if __name__ == "__main__":
    main()
