from pyspark.sql import SparkSession
from pyspark.sql import functions as F

if __name__ == '__main__':
    spark = SparkSession.builder.appName("wordcount_sql").master("local[*]").getOrCreate()
    sc = spark.sparkContext

    # SQL 风格
    rdd = sc.textFile("words.txt") \
            .flatMap(lambda x: x.split(" ")) \
            .map(lambda x: [x])
    df = rdd.toDF(["word"])
    df.createTempView("words")

    spark.sql("""
        SELECT word, COUNT(*) AS cnt
        FROM words
        GROUP BY word
        ORDER BY cnt DESC
    """).show()

        # DSL 风格
    df = spark.read.format("text").load("words.txt")
    df2 = df.withColumn("value", F.explode(F.split(df['value'], " ")))

    df2.groupBy("value") \
       .count() \
       .withColumnRenamed("value", "word") \
       .withColumnRenamed("count", "cnt") \
       .orderBy("cnt", ascending=False) \
       .show()