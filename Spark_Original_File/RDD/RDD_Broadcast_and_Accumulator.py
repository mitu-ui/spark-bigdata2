# coding:utf8
from pyspark import SparkConf, SparkContext
import re

if __name__ == '__main__':
    # 1. 初始化 Spark
    conf = SparkConf().setAppName("WordCountWithFilter").setMaster("local[*]")
    sc = SparkContext(conf=conf)

    # 2. 读取文件
    file_rdd = sc.textFile("data.txt")

    # 3. 异常符号列表（广播变量）（保留）
    abnormal_char = [",", ".", "!", "#", "$", "%"]
    broadcast_chars = sc.broadcast(abnormal_char)

    # 4. 异常字符计数（累加器）
    abnormal_count = sc.accumulator(0)

    # 5 统计异常字符
    def count_abnormal(line):
        for ch in line:
            if ch in broadcast_chars.value:
                abnormal_count.add(1)
        return line

    checked_rdd = file_rdd.map(count_abnormal)

    # 6 正则提取正常单词（只保留字母和数字）
    words_rdd = checked_rdd.flatMap(
        lambda line: re.findall(r"[A-Za-z0-9]+", line.lower())
    )

    # 7 词频统计
    word_counts_rdd = words_rdd.map(lambda w: (w, 1)) \
                               .reduceByKey(lambda a, b: a + b)

    # 8. 输出结果
    print("正常单词统计：", word_counts_rdd.collect())
    print("异常字符数量：", abnormal_count.value)