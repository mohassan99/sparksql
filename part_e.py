from pyspark import SparkContext
from pyspark.sql.types import StructType
from pyspark.sql.types import StructField
from pyspark.sql.types import StringType, IntegerType
from pyspark.sql import SparkSession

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
####
# 5. Joining : The following program construct a new dataframe out of 'df' with a much smaller size.
####

df2 = df.select("word", "year").distinct().orderBy("year", "word").limit(100)
df2.createOrReplaceTempView('gbooks2')

# Now we are going to perform a JOIN operation on 'df2'. 
# Do a self-join on 'df2' in lines with the same #'count1' values and 
# see how many lines this JOIN could produce. 
# Answer this question via Spark SQL API

# Spark SQL API
query = "SELECT COUNT(1) FROM gbooks2 AS g1 JOIN gbooks2 AS g2 ON g1.year = g2.year"
# spark.sql(query).show()
result = spark.sql(query).collect()[0][0]
print(result)
# output: 310

