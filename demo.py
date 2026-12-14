from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
import os

# Set Hadoop home for local Windows execution if needed
if os.name == 'nt':
    os.environ["HADOOP_HOME"] = "C:\\hadoop"

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("DemoCountryColumn") \
    .master("local[*]") \
    .getOrCreate()

# Read the coordinates CSV file
input_path = "D:/Projects/WeatherAnalysis/pyspark/constants/latitude_longitude (1).csv"
df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)

# Add 'country' column with value 'ind'
df_with_country = df.withColumn("country", lit("ind"))

# Convert to Pandas to write the result (avoiding Spark/Hadoop write error on Windows)
output_path = "D:/Projects/WeatherAnalysis/pyspark/test/output_demo.csv"
df_with_country.toPandas().to_csv(output_path, index=False)

print(f"Processed data written to: {output_path}")
df_with_country.show(5)
