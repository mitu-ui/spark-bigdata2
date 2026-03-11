#coding:utf8
from pyspark import SparkConf, SparkContext
from pyspark.storagelevel import StorageLevel
import re

if __name__ == '__main__':
    # Spark配置
    conf = SparkConf().setAppName("AOL_Data_Clean").setMaster("local[*]")
    conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")

    # 1. 读取原始数据（替换为你的数据文件路径）
    raw_rdd = sc.textFile("/Users/mitu/Desktop/Spark_BigData/Search/aol_20k copy.txt")

    # 2. 提取表头并过滤（跳过第一行字段名）
    header = raw_rdd.first()
    data_rdd = raw_rdd.filter(lambda x: x != header)

    # 3. 定义缺失值判断函数（空字符串、仅横线、纯空格均视为缺失）
    def is_valid_row(row):
        # 按制表符切分字段
        fields = row.split("\t")
        # 需确保5个字段均存在且有效
        if len(fields) != 5:
            return False
        # 遍历每个字段，判断是否为无效值
        for field in fields:
            clean_field = field.strip()
            if not clean_field or clean_field == "-":
                return False
        return True

    # 4. 过滤缺失值行 + 去重（可选，删除完全重复的行）
    clean_rdd = data_rdd.filter(is_valid_row).distinct()

    # 5. 保存整理后的数据（输出为制表符分隔的文本文件）
    output_path = "/Users/mitu/Desktop/Spark_BigData/Search/aol_cleaned_data"
    # 若输出路径已存在，先删除（避免报错）
    import shutil
    import os
    if os.path.exists(output_path):
        shutil.rmtree(output_path)
    # 保存为单个文件（coalesce(1)），方便后续使用
    clean_rdd.coalesce(1).saveAsTextFile(output_path)

    # 6. 输出统计信息
    print(f"原始数据总行数：{data_rdd.count()}")
    print(f"整理后数据总行数：{clean_rdd.count()}")
    print(f"删除的缺失值行数：{data_rdd.count() - clean_rdd.count()}")

    sc.stop()