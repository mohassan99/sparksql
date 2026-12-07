from pyspark import SparkContext
from pyspark.sql.types import StructType
from pyspark.sql.types import StructField
from pyspark.sql.types import StringType, IntegerType
from pyspark.sql import SparkSession
from pyspark.sql.functions import desc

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

####
#  4. MapReduce : List the top three words that have appeared in the
#  greatest number of years. 
#  Sorting order of the final answer should should be descending by word count,
#  then descending by word.

# Spark SQL
df.createOrReplaceTempView("gbooks")
query = "SELECT word, COUNT(1) FROM gbooks GROUP BY WORD ORDER BY COUNT(1) DESC, WORD DESC"
spark.sql(query).show(3) 

# +-------------+--------+
# |         word|count(1)|
# +-------------+--------+
# |    ATTRIBUTE|      11|
# |approximation|       4|
# |    agast_ADV|       4|
# +-------------+--------+
# only showing top 3 rows

