from pyspark.sql import SparkSession
import pytest 

@pytest.fixture(scope="session")
def spark_session() -> SparkSession:
    session = SparkSession.builder.appName("pytest-pyspark-tests")\
        .getOrCreate()
    yield session
    session.stop()

