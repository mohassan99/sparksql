# Large-Scale Text Analysis with Apache Spark

Analysis of the Google Books 1-gram dataset using Apache Spark 3.5 and PySpark, completed as part of the MS in Computer Science program at the University of Illinois at Urbana-Champaign (CS 498 Cloud Computing Applications).

## Overview

This project implements a distributed data pipeline to analyze hundreds of millions of word occurrences spanning centuries of English text from the Google Books corpus.

## Parts

- **Part A:** Load raw tab-separated data into RDDs and typed DataFrames with explicit schema definition
- **Part B:** Count total rows using Spark SQL
- **Part C:** Filter and count occurrences of a specific word using Spark SQL
- **Part D:** Aggregate word frequencies with GroupBy, multi-column sorting, and LIMIT to find top words
- **Part E:** Self-join to identify word co-occurrence patterns within the same year
- **Part F:** Window functions with lead() to compute net word frequency increases across a 500-year span (1500–2000)

## Stack

- Apache Spark 3.5
- PySpark / SparkSQL
- Python 3
- Docker

## Environment

All code runs inside a Dockerized Spark environment. To run any part:

```bash
spark-submit MP8_PartX.py
```