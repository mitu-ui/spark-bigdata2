# coding:utf8
from pyspark.sql import SparkSession
import re

if __name__ == '__main__':

    spark = SparkSession.builder \
        .appName("WordCountWithFilter") \
        .master("local[*]") \
        .getOrCreate()

    sc = spark.sparkContext

    # TODO 1:read file
    file_rdd = sc.textFile("data.txt")

    # Exception symbol list
    abnormal_char = [",", ".", "!", "#", "$", "%"]

    # TODO 2:Create broadcast variables
    broadcast_chars = sc.broadcast(abnormal_char)
  
    # TODO 3:Create an accumulator
    abnormal_count = sc.accumulator(0)

    
    # TODO 4: Define a function to count abnormal characters in each line
    def count_abnormal(line):
        ...
        return line

    checked_rdd = file_rdd.map(count_abnormal)

    
    words_rdd = checked_rdd.flatMap(
        lambda line: re.findall(r"[A-Za-z0-9]+", line.lower())
    )

    
    word_counts_rdd = words_rdd.map(lambda w: (w, 1)) \
                               .reduceByKey(lambda a, b: a + b)


    print("Normal word statistics:", word_counts_rdd.collect())
    print("Abnormal number of characters:", abnormal_count.value)