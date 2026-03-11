from pyspark.sql import SparkSession
from pyspark.sql import functions as F

if __name__ == '__main__':
    spark = SparkSession.builder.appName("wordcount_sql").master("local[*]").getOrCreate()
    sc = spark.sparkContext

    # ------------------------
    # SQL style
    # ------------------------
    rdd = sc.textFile("words.txt") \
            .flatMap(lambda x: x.split(" ")) \
            .map(lambda x: [x])
    df = rdd.toDF(["word"])

    # TODO 1:Use Spark SQL to complete word counting


    # ------------------------
    # DSL style
    # ------------------------
    df = spark.read.format("text").load("words.txt")
     # TODO 2:Complete word statistics using DataFrame API

    