##import required libraries
import pyspark.sql

from pathlib import Path

jar_path = Path(__file__).resolve().parent / "jars" / "postgresql-42.7.15.jar"

print(f"Using jar file: {jar_path}")


##create spark session
spark = pyspark.sql.SparkSession \
    .builder \
    .appName("Python Spark SQL basic example") \
    .config('spark.driver.extraClassPath', jar_path) \
    .getOrCreate()

##read movies table from db using spark
movies_df = spark.read \
    .format("jdbc") \
    .option("url", "jdbc:postgresql://localhost:5432/etl_pipeline") \
    .option("dbtable", "movies") \
    .option("user", "etl_user") \
    .option("password", "etl_pass") \
    .option("driver", "org.postgresql.Driver") \
    .load()

##read users table from db using spark
users_df = spark.read \
    .format("jdbc") \
    .option("url", "jdbc:postgresql://localhost:5432/etl_pipeline") \
    .option("dbtable", "users") \
    .option("user", "etl_user") \
    .option("password", "etl_pass") \
    .option("driver", "org.postgresql.Driver") \
    .load()


# Use groupBy and mean to aggregate the column
avg_rating = users_df.groupby('movie_id').mean('rating')

# Join the tables using the film_id column
df = movies_df.join(
    avg_rating,
    movies_df.id==avg_rating.movie_id
)


##print the final dataframe
print(df.show())





