# Databricks Assignment

## Overview

This assignment covers foundational Databricks and Apache Spark concepts using PySpark. You will work through real-world data scenarios covering DataFrame operations, Spark SQL, data transformations, aggregations, and more.

## Prerequisites

- Access to a Databricks workspace (Community Edition is sufficient)
- Basic knowledge of Python
- Familiarity with SQL concepts

## Assignment Structure

```
.
├── README.md                          # This file
├── data/
│   ├── employees.csv                  # Sample employee dataset
│   ├── departments.csv                # Sample department dataset
│   └── sales.json                     # Sample sales dataset
├── notebooks/
│   ├── databricks_assignment.py       # Main assignment notebook (Databricks Python format)
│   └── databricks_solutions.py        # Solutions notebook (instructor reference)
└── exercises/
    └── spark_sql_exercises.sql        # Standalone Spark SQL exercises
```

## How to Import Notebooks into Databricks

1. Log in to your Databricks workspace.
2. Click **Workspace** in the left sidebar.
3. Navigate to your desired folder.
4. Click the **▾** dropdown next to a folder and select **Import**.
5. Select **File** and upload the `.py` notebook file from the `notebooks/` directory.
6. The notebook will be imported and ready to run.

## Assignment Parts

| Part | Topic | Points |
|------|-------|--------|
| Part 1 | SparkSession & RDD Basics | 15 |
| Part 2 | DataFrame Creation & Schema | 15 |
| Part 3 | DataFrame Transformations | 20 |
| Part 4 | Aggregations & GroupBy | 15 |
| Part 5 | Joins | 15 |
| Part 6 | Spark SQL | 10 |
| Part 7 | Reading & Writing Data | 10 |
| **Total** | | **100** |

## Submission

Submit the exported notebook (`.ipynb` or `.py`) with all cells executed and outputs visible.

## Grading Criteria

- Correct output for each exercise
- Clean, readable code
- Appropriate use of PySpark APIs
- Comments explaining your approach where required
