# coding:utf8
import re

def context(query):
    return query.lower().split()  

def filter_words(word):
    if len(word) < 2:
        return False
    if not re.match(r'^[a-z0-9]+$', word):
        return False
    stopwords = ['the', 'and', 'of', 'to', 'a', 'in', 'for', 'on', 'with', 'is', 'it']
    if word in stopwords:
        return False
    return True

def append_words(word):
    return (word, 1)

def extract_user_and_word(data):
    user_id, query = data
    words = context(query)
    return [(user_id + "_" + w, 1) for w in words if filter_words(w)]

