# coding:utf8
import re

def context(query):
    """
    对英文 Query 进行分词
    """
    return query.lower().split()  # 全部转小写并按空格拆分

def filter_words(word):
    """
    过滤无效词
    - 过短词 (<2)
    - 纯符号
    - 英文停用词
    """
    if len(word) < 2:
        return False
    if not re.match(r'^[a-z0-9]+$', word):
        return False
    stopwords = ['the', 'and', 'of', 'to', 'a', 'in', 'for', 'on', 'with', 'is', 'it']
    if word in stopwords:
        return False
    return True

def append_words(word):
    """
    返回 (word, 1) 用于 reduceByKey 聚合
    """
    return (word, 1)

def extract_user_and_word(data):
    """
    data = (AnonID, Query)
    返回 [(AnonID_关键词, 1), ...]
    """
    user_id, query = data
    words = context(query)
    return [(user_id + "_" + w, 1) for w in words if filter_words(w)]

