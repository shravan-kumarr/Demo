import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../main/python')))


import pytest
from unittest.mock import patch, MagicMock
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import task  # Your main module

# -------------------------------
# Fixture to create SparkSession
# -------------------------------
@pytest.fixture(scope="module")
def spark():
    spark_session = SparkSession.builder \
        .master("local[*]") \
        .appName("SparkTestSession") \
        .getOrCreate()
    yield spark_session
    spark_session.stop()

# -------------------------------
# Test Spark Session Creation
# -------------------------------
def test_create_spark_session(spark):
    # Using mock keys
    storage_account_name = "testaccount"
    storage_account_key = "fakekey"
    spark_session = task.create_spark_session(storage_account_name, storage_account_key)
    assert spark_session is not None
    # Check config is set
    conf_value = spark_session.conf.get(f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net")
    assert conf_value == storage_account_key

# -------------------------------
# Test geohash generation
# -------------------------------
def test_generate_geohash_valid():
    lat, lon = 37.7749, -122.4194
    geohash = task.generate_geohash(lat, lon)
    assert geohash is not None
    assert len(geohash) == 4  # precision=4

def test_generate_geohash_invalid():
    geohash = task.generate_geohash(1000, 2000)  # invalid lat/lon
    assert geohash is None

# -------------------------------
# Test adding geohash column
# -------------------------------
def test_add_geohash_column(spark):
    data = [(37.7749, -122.4194), (40.7128, -74.0060)]
    df = spark.createDataFrame(data, ["Latitude", "Longitude"])
    df_with_hash = task.add_geohash_column(df, "Latitude", "Longitude")
    result = [row["geohash"] for row in df_with_hash.collect()]
    assert all(isinstance(g, str) for g in result)

# -------------------------------
# Mock OpenCage API
# -------------------------------
@patch("task.requests.get")
def test_get_coordinates_from_row(mock_get):
    # Mock API response
    mock_get.return_value.status_code = 200
    mock_get.return_value.json.return_value = {
        "results": [{"geometry": {"lat": 37.77, "lng": -122.42}}]
    }
    row = {"Address": "Market St", "City": "San Francisco", "Country": "USA"}
    lat, lon = task.get_coordinates_from_row(row, "fake_api_key")
    assert lat == 37.77
    assert lon == -122.42

# -------------------------------
# Test updating missing coordinates
# -------------------------------
@patch("task.get_coordinates_from_row")
def test_update_missing_coordinates(mock_get_coords, spark):
    # Mock returning coordinates
    mock_get_coords.return_value = (1.0, 2.0)

    # Create test DataFrame
    data = [(None, None), (3.0, 4.0)]
    df = spark.createDataFrame(data, ["Latitude", "Longitude"])
    updated_df = task.update_missing_coordinates(spark, df, "fake_api_key")
    # Check all rows have non-null coordinates
    latitudes = [row["Latitude"] for row in updated_df.collect()]
    longitudes = [row["Longitude"] for row in updated_df.collect()]
    assert all(lat is not None for lat in latitudes)
    assert all(lon is not None for lon in longitudes)

# -------------------------------
# Test joining DataFrames
# -------------------------------
def test_join_dataframes(spark):
    hotels = [(37.77, -122.42, "abcd")]
    weather = [("abcd", "Sunny")]
    hotels_df = spark.createDataFrame(hotels, ["Latitude", "Longitude", "geohash"])
    weather_df = spark.createDataFrame(weather, ["geohash", "Weather"])
    joined = task.join_dataframes(hotels_df, weather_df)
    assert joined.count() == 1
    assert "Weather" in joined.columns