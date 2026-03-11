# coding:utf8

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType
from pyspark.sql import functions as F
import time

if __name__ == '__main__':
    spark = SparkSession.builder.appName("MovieLens_Analysis").master("local[*]").getOrCreate()
    sc = spark.sparkContext

    # 1. 读取 MovieLens 数据集
    schema = StructType()\
        .add("user_id", StringType(), True)\
        .add("movie_id", IntegerType(), True)\
        .add("rank", IntegerType(), True)\
        .add("ts", StringType(), True)

    df = spark.read.format("csv")\
        .option("sep", "\t")\
        .option("header", False)\
        .option("encoding", "utf-8")\
        .schema(schema)\
        .load("u.data")

    # TODO 1: 找出打分最多的用户以及他的平均打分
    top_user = df.groupBy("user_id")\
                 .count()\
                 .withColumnRenamed("count", "num_ratings")\
                 .orderBy("num_ratings", ascending=False)\
                 .limit(1)\
                 .first()['user_id']

    print(f"打分最多的用户是：{top_user}")
    df.filter(df.user_id == top_user)\
      .agg(F.round(F.avg("rank"), 2).alias("avg_rank"))\
      .show()

    # TODO 2: 高分电影比例（>3）统计
    total_movies = df.select("movie_id").distinct().count()
    high_score_movies = df.groupBy("movie_id")\
                          .agg(F.avg("rank").alias("avg_rank"))\
                          .where(F.col("avg_rank") > 3)\
                          .count()
    print(f"平均分>3的电影比例：{round(high_score_movies / total_movies, 2)}")

    # TODO 3: 查找最活跃用户对高分电影(>3)的评分统计
    active_high_rater = df.where("rank > 3")\
                          .groupBy("user_id")\
                          .count()\
                          .withColumnRenamed("count", "cnt")\
                          .orderBy("cnt", ascending=False)\
                          .limit(1)\
                          .first()['user_id']

    print(f"高分电影评分最多的用户是：{active_high_rater}")
    df.filter(df.user_id == active_high_rater)\
      .agg(F.round(F.avg("rank"), 2).alias("avg_rank"),
           F.min("rank").alias("min_rank"),
           F.max("rank").alias("max_rank"))\
      .show()

    # TODO 4: 每个用户的评分统计（平均、最小、最大）
    df.groupBy("user_id")\
      .agg(
          F.round(F.avg("rank"), 2).alias("avg_rank"),
          F.min("rank").alias("min_rank"),
          F.max("rank").alias("max_rank"),
          F.count("rank").alias("num_ratings")
      )\
      .orderBy("avg_rank", ascending=False)\
      .show(10)

    # TODO 5: 评分超过50次的电影 top10
    df.groupBy("movie_id")\
      .agg(
          F.count("rank").alias("num_ratings"),
          F.round(F.avg("rank"), 2).alias("avg_rank")
      ).where("num_ratings > 50")\
      .orderBy(F.col("avg_rank").desc(), F.col("num_ratings").desc())\
      .limit(10)\
      .show()

    time.sleep(10000)
