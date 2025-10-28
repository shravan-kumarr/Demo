import os
import sys
import uuid
import requests
import pygeohash as pgh
# from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
# from dotenv import load_dotenv

# Load environment variables
# load_dotenv()
# os.environ['HADOOP_HOME'] = 'C:\\hadoop'


def create_spark_session(storage_account_name, storage_account_key):
    """Create and configure a SparkSession for Azure Blob / ADLS Gen2."""
    spark = (
        SparkSession.builder
        .appName("AzureBlobFolderAccess")
        #.master("local[*]")  # ✅ ensures Spark runs locally (fixes BlockManager NullPointer)
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.memory", "4g")
        .config("spark.executor.memory", "4g")
        #.config("spark.local.dir", "C:/temp/spark")
        #.config("spark.sql.warehouse.dir", "C:/temp/spark-warehouse")
        # ✅ Ensure Azure FS connector
        .config("spark.hadoop.fs.abfss.impl", "org.apache.hadoop.fs.azurebfs.AzureBlobFileSystem")
        .config("spark.hadoop.fs.AbstractFileSystem.abfss.impl", "org.apache.hadoop.fs.azurebfs.Abfs")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.3.4,com.microsoft.azure:azure-storage:8.6.6")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.python.worker.reuse", "true")
        .config("spark.sql.execution.pyspark.udf.faulthandler.enabled", "true")

        .getOrCreate()
    )

    spark.conf.set(
        f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net",
        storage_account_key
    )
    return spark



def load_hotels_data(spark, container_name, storage_account_name, hotels_folder_path):
    """Load hotel data from Azure Blob Storage."""
    hotels_data_path = f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net/{hotels_folder_path}"
    print("Reading hotels data (CSV format)...")
    hotels_df = spark.read.format("csv") \
        .option("header", "true") \
        .option("recursiveFileLookup", "true") \
        .option("inferSchema", "true") \
        .load(hotels_data_path)
    hotels_df.show(5)
    return hotels_df


def load_weather_data(spark, container_name, storage_account_name, weather_folder_path):
    """Load weather data from Azure Blob Storage."""
    # f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net/clean"
    weather_data_path = f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net/{weather_folder_path}"
    print("Reading weather data (Parquet format with partitions)...")
    weather_df = spark.read.format("parquet") \
        .option("recursiveFileLookup", "true") \
        .option("inferSchema", "true") \
        .load(weather_data_path)
    weather_df.show(5)
    return weather_df


def get_coordinates_from_row(row, api_key):
    """Fetch coordinates for an address using OpenCage API."""
    address_components = [row['Address'], row['City'], row['Country']]
    address = ', '.join([str(comp) for comp in address_components if comp and comp.strip()])
    url = f"https://api.opencagedata.com/geocode/v1/json?q={address}&key={api_key}"
    try:
        response = requests.get(url)
        if response.status_code == 200:
            data = response.json()
            if data['results']:
                lat = data['results'][0]['geometry']['lat']
                lon = data['results'][0]['geometry']['lng']
                print(f"[INFO] Fetched coordinates for '{address}': ({lat}, {lon})")
                return lat, lon
            else:
                print(f"[WARN] No coordinates found for '{address}'.")
                return None, None
        else:
            print(f"[ERROR] Request failed for '{address}' with status code {response.status_code}")
            return None, None
    except Exception as e:
        print(f"[ERROR] Exception occurred for '{address}': {str(e)}")
        return None, None


def generate_geohash(lat, lon):
    """Generate a geohash from latitude and longitude safely."""
    try:
        if lat is None or lon is None:
            return None

        lat_str, lon_str = str(lat).strip(), str(lon).strip()
        if lat_str == "" or lon_str == "":
            return None

        lat, lon = float(lat_str), float(lon_str)
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            return None

        return pgh.encode(lat, lon, precision=4)

    except Exception as e:
        # Log the error to avoid crashing the worker
        # print(f"[WARN] Geohash generation failed for ({lat}, {lon}): {e}")
        return None



def update_missing_coordinates(spark, hotels_df, api_key):
    """Update hotels DataFrame with coordinates for rows missing them."""
    missing_coords_df = hotels_df.filter("Latitude IS NULL OR Longitude IS NULL")
    missing_coords_list = missing_coords_df.collect()
    updated_rows = []
    for row in missing_coords_list:
        lat, lon = get_coordinates_from_row(row, api_key)
        updated_row = row.asDict()
        updated_row['Latitude'] = str(lat) if lat is not None else None
        updated_row['Longitude'] = str(lon) if lon is not None else None
        updated_rows.append(updated_row)
    if updated_rows:
        updated_df = spark.createDataFrame(updated_rows, schema=hotels_df.schema)
        valid_coords_df = hotels_df.filter("Latitude IS NOT NULL AND Longitude IS NOT NULL")
        hotels_df_updated = valid_coords_df.union(updated_df)
    else:
        hotels_df_updated = hotels_df
    return hotels_df_updated


def add_geohash_column(df, lat_col, lon_col):
    """Add a geohash column to a DataFrame."""
    geohash_udf = udf(generate_geohash, StringType())
    return df.withColumn("geohash", geohash_udf(lat_col, lon_col))


def join_dataframes(hotels_df, weather_df):
    """Join hotels and weather DataFrames on geohash."""
    return hotels_df.join(weather_df, on="geohash", how="left")


def write_data(spark, df, container_name, storage_account_name, storage_account_key, output_path):
    """Write DataFrame to Azure Blob Storage."""
    # spark.conf.set(f"fs.azure.account.auth.type.{storage_account_name}.dfs.core.windows.net", "SharedKey")
    # spark.conf.set(f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net", storage_account_key)
    

    full_output_path = f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net/m06sparkbasics/{output_path}"
    # df.write.mode("overwrite").partitionBy("geohash").parquet(output_path)
    df.write.mode("overwrite").parquet(full_output_path)


def main():
    """Main function to orchestrate the data processing job."""
    # Load configurations from .env (optional, hardcoded for now)
    # load_dotenv()
    storage_account_name = "stdevwesteuropel9ey"
    storage_account_key = "QKbV5VliqiKMX/CN4f44/6uWaIAnc3O69Wg+eEbShR5/lHG5ynqQjYJWqcPG+fMHuO8NJo5nyQL5+AStsA4wBg=="
    opencage_api_key = "75228eb9e1374fdab0960b132a53caf0"
    container_name = "data"
    hotels_folder_path = "m06sparkbasics/hotels/"
    weather_folder_path = "m06sparkbasics/weather/"
    output_path = "output_final1"

    # Create temp directory
    # temp_dir = f"C:/sparktemp/{str(uuid.uuid4())}"

    # Create SparkSession
    print("########### Create Spark Builder ###########")
    spark = create_spark_session(storage_account_name, storage_account_key)

    # Load data
    print("########### Loading Data ###########")
    hotels_df = load_hotels_data(spark, container_name, storage_account_name, hotels_folder_path)
    weather_df = load_weather_data(spark, container_name, storage_account_name, weather_folder_path)
    print("########### Loaded Data ###########")

    # Process data
    print(" Geocoding missing coordinates using OpenCage API...")
    hotels_df_updated = update_missing_coordinates(spark, hotels_df, opencage_api_key)
    print("\n  Generating 4-character geohashes...")
    hotels_df_with_geohash = add_geohash_column(hotels_df_updated, "Latitude", "Longitude")
    weather_df_with_geohash = add_geohash_column(weather_df, "lat", "lng")
    
    
    # ✅ TEST geohash UDF on small sample before joining
    print("\n[TEST] Checking geohash generation on a small sample:")
    sample = hotels_df_with_geohash.select("Latitude", "Longitude", "geohash").limit(10)
    sample.show(truncate=False)
    
    
    print("Hotels schema:")
    hotels_df_with_geohash.printSchema()

    print("Weather schema:")
    weather_df_with_geohash.printSchema()

    print("Hotels sample geohash:")
    hotels_df_with_geohash.select("geohash").show(5, truncate=False)

    print("Weather sample geohash:")
    weather_df_with_geohash.select("geohash").show(5, truncate=False)

    
    
    print("\n Performing Left Join on geohash...")   
    joined_df = join_dataframes(hotels_df_with_geohash, weather_df_with_geohash)
    joined_df.show(5)
    # Write data
    print("########### Starting Data Push ###########")
    write_data(spark, joined_df, container_name, storage_account_name, storage_account_key, output_path)
    print("########### Data Pushed Successfully  ###########")

    # Stop SparkSession
    spark.stop()


if __name__ == "__main__":
    main()
 