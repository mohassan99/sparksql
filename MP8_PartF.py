from pyspark.sql.functions import col, lag
from pyspark import SparkContext
from pyspark.sql.types import StructType
from pyspark.sql.types import StructField
from pyspark.sql.types import StringType, IntegerType
from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import *

sc = SparkContext()
spark = SparkSession.builder.getOrCreate()

####
# 1. Setup : Write a function to load it in an RDD & DataFrame
####

# RDD API
# Columns:
# 0: word (string), 1: year (int), 2: frequency (int), 3: books (int)
# extract strings from text file
strings = sc.textFile("gbooks")
# split each line into a list of columns [word, year, frequency, books]
data = strings.map(lambda line: line.split("\t"))

# Spark SQL - DataFrame API
# Define the schema for the DataFrame
schema = StructType([
    StructField("word", StringType(), True),
    StructField("year", IntegerType(), True),
    StructField("frequency", IntegerType(), True),
    StructField("books", IntegerType(), True)
])
# Load the data into a DataFrame using the defined schema
df = spark.read.csv("gbooks", schema=schema, sep="\t")

# df.printSchema()

###
# 2. Frequency Increase : analyze the frequency increase of words starting from the year 1500 to the year 2000
###
# To clarify, we want to analyze the increase in word frequency between the first occurrence of a word 
# after 1500 and the last occurrence before the end of 2000 (inclusive of 2000). For simplicity, we c
# onsider the first occurrence of the word as the starting point to count frequency increases. For instance, 
# in the example below, we would treat the entry example1 1800 2 1 as the starting point:

# Hint: You can first create a window for each word, sorted by year, and use the lag function to calculate 
# the frequency increase for each year and then sum up the increases. Specifically, for the example above, 
# you can add an additional column named frequency_increase, as shown below. To obtain the total_increase 
# for each word, sum up the frequency_increase values and rename the resulting column as total_increase.

# +---------+----+---------+-----+------------------+
# |     word|year|frequency|books|frequency_increase|
# +---------+----+---------+-----+------------------+
# | example1|1800|        2|    1|                 3|
# | example1|1900|        3|    1|                 5|
# | example1|1980|        5|    1|                 2|
# | example1|1982|        2|    1|                 2|
# | example1|1985|        2|    1|                 2|
# | example1|1995|        2|    1|                 0|
# +---------+----+---------+-----+------------------+


# Spark SQL - DataFrame API

from pyspark.sql import functions as F
from pyspark.sql.window import Window


    # +--------------+--------------+
    # |          word|total_increase|
    # +--------------+--------------+
    # |   another_DET|       1176086|
    # |      actually|        366565|
    # |    abroad_ADV|        158396|
    # |      assembly|        110757|
    # |appointed_VERB|        102652|
    # +--------------+--------------+



# # df_word_increase.show()
# filter first
df_filtered = df.filter((F.col("year") >= 1500) & (F.col("year") <= 2000))

# get first frequency per word (min year)
df_first = df_filtered.groupBy("word").agg(
    F.min("year").alias("min_year"),
    F.sum("frequency").alias("total_freq")
)

# join back to get frequency at min year
df_min_freq = df_filtered.groupBy("word").agg(
    F.min_by("frequency", "year").alias("first_freq")
)

# subtract
df_word_increase = df_first.join(df_min_freq, "word") \
    .withColumn("total_increase", F.col("total_freq") - F.col("first_freq")) \
    .select("word", "total_increase") \
    .orderBy(F.col("total_increase").desc()) \
    .show(20)