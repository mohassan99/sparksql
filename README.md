# Large-Scale Text Analysis with Apache Spark

Analysis of the Google Books 1-gram dataset using Apache Spark 3.5 and PySpark.

## Overview

This project implements a distributed data pipeline to analyze hundreds of millions of word occurrences spanning centuries of English text from the Google Books corpus.

## Parts

- **Part A:** Load raw tab-separated data into RDDs and typed DataFrames with explicit schema definition
- **Part B:** Count total rows using Spark SQL
- **Part C:** Filter and count occurrences of a specific word using Spark SQL
- **Part D:** Aggregate word frequencies with GroupBy, multi-column sorting, and LIMIT to find top words
- **Part E:** Spark SQL self-join on year to count word pairs that share a year
- **Part F:** DataFrame aggregations (`min_by`, grouped sums and a join) to rank words by frequency increase from their first appearance between 1500 and 2000

## Stack

- Apache Spark 3.5
- PySpark / SparkSQL
- Python 3
- Docker

## Environment

All code runs inside a Dockerized Spark environment. To run any part:

```bash
spark-submit part_a.py   # part_a.py … part_f.py
```

The scripts read the 1-gram data from a local `gbooks` file, which is not included.
