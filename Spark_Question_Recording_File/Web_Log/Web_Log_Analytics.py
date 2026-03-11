# coding:utf8
from pyspark.sql import SparkSession
from defs import extract_ip_url
import re

if __name__ == '__main__':
    spark = SparkSession.builder \
        .appName("apache_log_analysis") \
        .master("local[*]") \
        .getOrCreate()
    sc = spark.sparkContext

    # 读取日志文件
    log_rdd = sc.textFile("apache_logs.log")

    # 提取 IP 和 URL
    ip_url_rdd = log_rdd.map(extract_ip_url).filter(lambda x: x is not None)

    # ----------------------------
    # 任务 1: 统计 URL 访问量 Top10
    url_count_rdd = ip_url_rdd.map(lambda x: (x[1], 1)) \
                              .reduceByKey(lambda a, b: a + b)
    top10_urls = url_count_rdd.sortBy(lambda x: x[1], ascending=False).take(10)
    print("访问量 Top10 的 URL:")
    for url, cnt in top10_urls:
        print(url, cnt)

    # ----------------------------
    # 任务 2: 访问次数最多的前 5 个 IP
    ip_count_rdd = ip_url_rdd.map(lambda x: (x[0], 1)) \
                             .reduceByKey(lambda a, b: a + b)
    top5_ips = ip_count_rdd.sortBy(lambda x: x[1], ascending=False).take(5)
    print("访问次数最多的前 5 个 IP:", top5_ips)

    # ----------------------------
    # 任务 3: 每天的 PV（访问量）
    time_pattern = r'\[(\d{2}/\w+/\d{4}):'
    date_rdd = log_rdd.map(lambda line: re.search(time_pattern, line)) \
                      .filter(lambda x: x is not None) \
                      .map(lambda x: (x.group(1), 1))
    daily_pv = date_rdd.reduceByKey(lambda a, b: a + b) \
                        .sortBy(lambda x: x[0])
    print("每天访问量 PV:")
    for date, cnt in daily_pv.collect():
        print(date, cnt)