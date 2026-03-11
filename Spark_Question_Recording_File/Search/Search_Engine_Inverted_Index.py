# coding:utf8
from pyspark.sql import SparkSession
from pyspark.storagelevel import StorageLevel
from defs import filter_words, append_words, extract_user_and_word,context
from operator import add
import time

# 所用数据列名分别为AnonID	Query	QueryTime	ItemRank	ClickURL

if __name__ == '__main__':
    spark = SparkSession.builder \
        .appName("AOL_Query_Analysis") \
        .master("local[*]") \
        .getOrCreate()
    sc = spark.sparkContext

    

    # -----------------------
    # 1. 读取数据
    filed_rdd = sc.textFile("aol_cleaned_data.sample")
    split_rdd = filed_rdd.map(lambda x: x.split("\t"))
    split_rdd = split_rdd.filter(lambda x: len(x) >= 3)  # 防止空行或异常行
    split_rdd.persist(StorageLevel.DISK_ONLY)

    # -----------------------
    # 需求1: 热门关键词分析
    query_rdd = split_rdd.map(lambda x: x[1])  # Query
    words_rdd = query_rdd.flatMap(context)
    filtered_rdd = words_rdd.filter(filter_words)
    final_words_rdd = filtered_rdd.map(append_words)

    result1 = final_words_rdd.reduceByKey(lambda a, b: a + b)\
                             .sortBy(lambda x: x[1], ascending=False, numPartitions=1)\
                             .take(10)
    print("热门关键词 Top10:", result1)

    # -----------------------
    # 需求2: 用户-关键词组合分析
    user_query_rdd = split_rdd.map(lambda x: (x[0], x[1]))
    user_word_rdd = user_query_rdd.flatMap(extract_user_and_word)

    result2 = user_word_rdd.reduceByKey(lambda a, b: a + b)\
                           .sortBy(lambda x: x[1], ascending=False, numPartitions=1)\
                           .take(10)
    print("用户-关键词组合 Top10:", result2)

    # -----------------------
    # 需求3: 热门搜索时间段分析（按小时）
    time_rdd = split_rdd.map(lambda x: x[2].split(" ")[1].split(":")[0])  # QueryTime -> HH
    hour_with_one_rdd = time_rdd.map(lambda x: (x, 1))
    result3 = hour_with_one_rdd.reduceByKey(add)\
                               .sortBy(lambda x: x[1], ascending=False, numPartitions=1)\
                               .collect()
    print("热门搜索时间段（小时）:", result3)

    time.sleep(10000)