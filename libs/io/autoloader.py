from pyspark.sql import SparkSession

def create_autoloader_read_stream(spark: SparkSession, format: str, schema_location: str, data_location: str):
    

    # When we use autoloader, we use a generic file format (cloudFiles), and we need to define the format in an option instead
    # We also need to store the schema of those files to be able to write their data in the destination (better put these files in the dest folder too)
    df = spark.readStream.format("cloudFiles")\
        .option("cloudFiles.format", format)\
        .option("cloudFiles.schemaLocation", schema_location)\
        .load(data_location)
    return df