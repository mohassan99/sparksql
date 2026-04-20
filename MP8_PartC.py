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

####
# 3. Filtering : Count the number of appearances of word 'ATTRIBUTE'
####

# Spark SQL
df.createOrReplaceTempView("gbooks")

# sqlContext.sql(query).show() or df.show()
query = "SELECT COUNT(1) FROM gbooks WHERE word = 'ATTRIBUTE'"
spark.sql(query).show()
# +--------+
# |count(1)|
# +--------+
# |      11|
# +--------+


