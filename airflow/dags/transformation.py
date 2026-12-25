from pathlib import Path

JAR_PATH = Path(__file__).resolve().parents[2] / "jars" / "postgresql-42.7.15.jar"
JDBC_URL = "jdbc:postgresql://localhost:5432/etl_pipeline"
JDBC_PROPERTIES = {
    "user": "etl_user",
    "password": "etl_pass",
    "driver": "org.postgresql.Driver",
}


def create_spark_session():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName("Movie ratings ETL")
        .config("spark.driver.extraClassPath", str(JAR_PATH))
        .getOrCreate()
    )


def extract(spark):
    movies_df = spark.read.jdbc(url=JDBC_URL, table="movies", properties=JDBC_PROPERTIES)
    users_df = spark.read.jdbc(url=JDBC_URL, table="users", properties=JDBC_PROPERTIES)
    return movies_df, users_df


def transform(movies_df, users_df):
    avg_rating = users_df.groupBy("movie_id").mean("rating")
    return movies_df.join(avg_rating, movies_df.id == avg_rating.movie_id).drop("movie_id")


def load(ratings_df):
    ratings_df.write.jdbc(
        url=JDBC_URL,
        table="avg_ratings",
        mode="overwrite",
        properties=JDBC_PROPERTIES,
    )
