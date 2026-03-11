# coding:utf8

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType
from pyspark.sql import functions as F
import time

if __name__ == '__main__':
    spark = SparkSession.builder.appName("MovieLens_Analysis").master("local[*]").getOrCreate()
    sc = spark.sparkContext

    # Read the MovieLens dataset
    schema = StructType()\
        .add("user_id", StringType(), True)\
        .add("movie_id", IntegerType(), True)\
        .add("rank", IntegerType(), True)\
        .add("ts", StringType(), True)

    # TODO 0:The .load method requires the data file path to be passed in
    df = spark.read.format("csv")\
        .option("sep", "\t")\
        .option("header", False)\
        .option("encoding", "utf-8")\
        .schema(schema)\
        .load("u.data") 

    # Task 1: Find the user with the most ratings and his average rating

    # TODO 1:Find the users with the most ratings
    top_user = None 
    print(f"The users with the most ratings are: {top_user}")

    # TODO 2:Calculate the average score of this user and display,For example:
    # df.filter(df.user_id == top_user).agg(...).show()


    # Task 2: High score movie ratio (>3) statistics
    total_movies = df.select("movie_id").distinct().count()

    # TODO 3:Complete the query on the number of high-scoring movies
    high_score_movies = None

    print(f"Proportion of movies with an average score >3:{round(high_score_movies / total_movies, 2)}")

    # Task 3: Find rating statistics for high-scoring movies (>3) by the most active users
    
    # TODO 4:Find the users who have rated the most high-scoring movies (rank>3)
    active_high_rater = None  

    print(f"The users with the most high-scoring movie ratings are:{active_high_rater}")

    # TODO 5:Output the user's average rating, minimum rating, and maximum rating,For example:
    # df.filter(df.user_id == active_high_rater).agg(...).show()

    # Task 4: Rating statistics for each user (average, minimum, maximum)

    # TODO 6:Calculate the average rating, minimum rating, maximum rating and number of ratings for each user (display the top 10 items in descending order by average rating)
    # df.groupBy(...).agg(...).orderBy(...).show(10)

    # Task 5: Top 10 movies rated more than 50 times
    

    # TODO 7:Find movies with ratings > 50, and calculate the average rating and b-number of ratings for these movies (display the top 10 in descending order of average rating)
    # df.groupBy(...).agg(...).where(...).orderBy(...).limit(10).show()