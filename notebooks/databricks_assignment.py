# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks Assignment: PySpark Fundamentals
# MAGIC
# MAGIC **Student Name:** _(Fill in your name)_
# MAGIC
# MAGIC **Date:** _(Fill in the date)_
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Instructions
# MAGIC - Complete each exercise in the cell(s) provided below the question.
# MAGIC - Run each cell to verify your output before submitting.
# MAGIC - Do **not** modify the test/assertion cells.
# MAGIC - Add comments to explain your reasoning where indicated.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: SparkSession & RDD Basics (15 points)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 1.1 — Verify SparkSession (3 points)
# MAGIC
# MAGIC In Databricks, a `SparkSession` is already available as `spark`.
# MAGIC Print the Spark version and confirm that the SparkSession is active.

# COMMAND ----------

# Exercise 1.1 — Your code here
# Hint: Use spark.version and spark.sparkContext.appName


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 1.2 — Create an RDD and perform basic operations (6 points)
# MAGIC
# MAGIC 1. Create an RDD from the following list of integers: `[10, 25, 3, 47, 8, 99, 56, 33, 71, 14]`
# MAGIC 2. Use RDD transformations to:
# MAGIC    - Filter numbers greater than 20
# MAGIC    - Square each remaining number
# MAGIC 3. Collect and print the result.

# COMMAND ----------

# Exercise 1.2 — Your code here
numbers = [10, 25, 3, 47, 8, 99, 56, 33, 71, 14]

# Step 1: Create RDD


# Step 2: Filter numbers greater than 20


# Step 3: Square each number


# Step 4: Collect and print


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 1.3 — Word Count using RDD (6 points)
# MAGIC
# MAGIC Given the sentence below, use RDD operations to count the frequency of each word.
# MAGIC Sort the results by count in descending order and display the top 5 words.

# COMMAND ----------

# Exercise 1.3 — Your code here
sentence = """
Apache Spark is a unified analytics engine for large scale data processing
Spark provides high level APIs in Java Scala Python and R
Spark also supports a rich set of higher level tools including Spark SQL for SQL and structured data processing
"""

# Step 1: Create an RDD from the sentence (split into words)


# Step 2: Map each word to a (word, 1) pair


# Step 3: Reduce by key to count occurrences


# Step 4: Sort by count descending and take top 5


# Step 5: Print results


# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: DataFrame Creation & Schema (15 points)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 2.1 — Create a DataFrame from a list (5 points)
# MAGIC
# MAGIC Create a Spark DataFrame from the following data representing students and their scores.
# MAGIC Define an explicit schema using `StructType` and `StructField`.
# MAGIC Display the DataFrame and print its schema.

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

# Exercise 2.1 — Your code here
students_data = [
    (1, "Alice",   "Math",    88.5),
    (2, "Bob",     "Science", 76.0),
    (3, "Carol",   "Math",    92.3),
    (4, "David",   "History", 65.8),
    (5, "Eve",     "Science", 84.1),
    (6, "Frank",   "Math",    71.4),
    (7, "Grace",   "History", 90.0),
    (8, "Henry",   "Science", 55.5),
]

# Step 1: Define the schema


# Step 2: Create the DataFrame


# Step 3: Display the DataFrame (use display() in Databricks or df.show())


# Step 4: Print the schema


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 2.2 — Load the employees CSV (5 points)
# MAGIC
# MAGIC Load the `employees.csv` file into a DataFrame.
# MAGIC - Use `inferSchema=True` and `header=True`
# MAGIC - Display the first 10 rows
# MAGIC - Print the schema
# MAGIC - Report the total number of records
# MAGIC
# MAGIC **File path:** `/FileStore/tables/employees.csv`
# MAGIC *(Upload the file to DBFS using Data → Add Data before running this cell)*

# COMMAND ----------

# Exercise 2.2 — Your code here

# Step 1: Read the CSV


# Step 2: Display first 10 rows


# Step 3: Print schema


# Step 4: Print total record count


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 2.3 — Load the sales JSON (5 points)
# MAGIC
# MAGIC Load `sales.json` into a DataFrame.
# MAGIC - Display the first 5 rows
# MAGIC - Add a calculated column `total_revenue` = `quantity * unit_price`
# MAGIC - Show the updated DataFrame
# MAGIC
# MAGIC **File path:** `/FileStore/tables/sales.json`

# COMMAND ----------

# Exercise 2.3 — Your code here

# Step 1: Read the JSON file (use multiLine=True)


# Step 2: Display first 5 rows


# Step 3: Add total_revenue column


# Step 4: Show the updated DataFrame


# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: DataFrame Transformations (20 points)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 3.1 — Select and Filter (5 points)
# MAGIC
# MAGIC Using the employees DataFrame:
# MAGIC 1. Select only `first_name`, `last_name`, `job_title`, and `salary` columns.
# MAGIC 2. Filter to show only employees with salary greater than $85,000.
# MAGIC 3. Sort by `salary` in descending order.
# MAGIC 4. Display the result.

# COMMAND ----------

# Exercise 3.1 — Your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 3.2 — Column Transformations (5 points)
# MAGIC
# MAGIC Using the employees DataFrame:
# MAGIC 1. Add a new column `annual_bonus` = 10% of salary (rounded to 2 decimal places).
# MAGIC 2. Add a new column `full_name` by concatenating `first_name` and `last_name` with a space between them.
# MAGIC 3. Add a new column `seniority` based on the following rule using `when`/`otherwise`:
# MAGIC    - salary >= 110000 → "Senior"
# MAGIC    - salary >= 85000 → "Mid-Level"
# MAGIC    - otherwise → "Junior"
# MAGIC 4. Show `full_name`, `salary`, `annual_bonus`, and `seniority` columns.

# COMMAND ----------

from pyspark.sql.functions import col, round, concat, lit, when

# Exercise 3.2 — Your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 3.3 — Date Functions (5 points)
# MAGIC
# MAGIC Using the employees DataFrame:
# MAGIC 1. Convert the `hire_date` string column to a proper `DateType`.
# MAGIC 2. Add a column `years_of_service` = number of complete years from `hire_date` to today.
# MAGIC 3. Add a column `hire_year` = year extracted from `hire_date`.
# MAGIC 4. Filter to show only employees hired before 2019.
# MAGIC 5. Sort by `years_of_service` descending and display the result.

# COMMAND ----------

from pyspark.sql.functions import to_date, datediff, current_date, year, floor

# Exercise 3.3 — Your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 3.4 — Handling Nulls and Duplicates (5 points)
# MAGIC
# MAGIC 1. Create the following DataFrame (it contains nulls and a duplicate):

# COMMAND ----------

from pyspark.sql.functions import coalesce

null_data = [
    (1, "Alice",   30,   "Engineering"),
    (2, "Bob",     None, "Marketing"),
    (3, "Carol",   27,   None),
    (4, "David",   35,   "Engineering"),
    (4, "David",   35,   "Engineering"),   # duplicate
    (5, None,      28,   "Sales"),
]
null_schema = ["id", "name", "age", "department"]

# Exercise 3.4 — Your code here
# Step 1: Create the DataFrame


# Step 2: Drop duplicate rows


# Step 3: Fill null ages with the value 0 and null departments with "Unknown"


# Step 4: Show the cleaned DataFrame


# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: Aggregations & GroupBy (15 points)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 4.1 — Basic Aggregations (5 points)
# MAGIC
# MAGIC Using the employees DataFrame, compute:
# MAGIC - Total number of employees
# MAGIC - Average salary (rounded to 2 decimal places)
# MAGIC - Maximum salary
# MAGIC - Minimum salary
# MAGIC - Sum of all salaries
# MAGIC
# MAGIC Display all results in a single DataFrame row.

# COMMAND ----------

from pyspark.sql.functions import count, avg, max, min, sum

# Exercise 4.1 — Your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 4.2 — GroupBy with Aggregations (5 points)
# MAGIC
# MAGIC Using the employees DataFrame, group by `city` and calculate:
# MAGIC - Number of employees per city
# MAGIC - Average salary per city (rounded to 2 decimal places)
# MAGIC - Maximum salary per city
# MAGIC
# MAGIC Sort the result by average salary descending.

# COMMAND ----------

# Exercise 4.2 — Your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 4.3 — Window Functions (5 points)
# MAGIC
# MAGIC Using the employees DataFrame:
# MAGIC 1. Use a window function to assign a rank to each employee within their `city`
# MAGIC    based on their salary (highest salary = rank 1).
# MAGIC 2. Show `first_name`, `last_name`, `city`, `salary`, and `salary_rank`.
# MAGIC 3. Filter to show only rank 1 employees (the top earner in each city).

# COMMAND ----------

from pyspark.sql.functions import rank
from pyspark.sql.window import Window

# Exercise 4.3 — Your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 5: Joins (15 points)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 5.1 — Inner Join (5 points)
# MAGIC
# MAGIC Join the employees DataFrame with the departments DataFrame on `department_id`.
# MAGIC Show `first_name`, `last_name`, `department_name`, `salary`, and `budget`.
# MAGIC Sort by `department_name` and then by `salary` descending.

# COMMAND ----------

# Exercise 5.1 — Your code here
# Load departments CSV if not already loaded
# dept_df = spark.read.csv("/FileStore/tables/departments.csv", header=True, inferSchema=True)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 5.2 — Left Join (5 points)
# MAGIC
# MAGIC Using the employees and sales DataFrames:
# MAGIC 1. Perform a left join to combine employees with their sales records on `employee_id`.
# MAGIC 2. Show `first_name`, `last_name`, `product`, `quantity`, and `total_revenue`.
# MAGIC 3. Use `fillna` to replace null values in `product` with "No Sales" and null values in `total_revenue` with 0.
# MAGIC 4. Count how many employees had no sales.

# COMMAND ----------

# Exercise 5.2 — Your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 5.3 — Multi-Table Join & Summary (5 points)
# MAGIC
# MAGIC Join employees, departments, and sales to produce a revenue summary:
# MAGIC - Group by `department_name`
# MAGIC - Calculate total revenue per department
# MAGIC - Calculate average revenue per sale per department
# MAGIC - Sort by total revenue descending

# COMMAND ----------

# Exercise 5.3 — Your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 6: Spark SQL (10 points)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 6.1 — Register and Query Temp Views (5 points)
# MAGIC
# MAGIC 1. Register the employees and departments DataFrames as temporary views
# MAGIC    named `employees` and `departments`.
# MAGIC 2. Write a SQL query to find the average salary by department name.
# MAGIC    Include only departments with more than 3 employees.
# MAGIC    Sort by average salary descending.

# COMMAND ----------

# Exercise 6.1 — Your code here

# Step 1: Register temp views


# Step 2: Write and run the SQL query


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 6.2 — Complex SQL Query (5 points)
# MAGIC
# MAGIC Write a single SQL query (using the registered temp views) that:
# MAGIC 1. Joins `employees` and `departments` on `department_id`.
# MAGIC 2. Returns employees whose salary is above the average salary of their department.
# MAGIC 3. Shows `first_name`, `last_name`, `department_name`, `salary`, and the department's average salary (aliased as `dept_avg_salary`).
# MAGIC 4. Sorts by `department_name`, then by `salary` descending.

# COMMAND ----------

# Exercise 6.2 — Your code here
query = """

"""
# spark.sql(query).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 7: Reading & Writing Data (10 points)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 7.1 — Write and Read Parquet (5 points)
# MAGIC
# MAGIC 1. Take the joined employees + departments DataFrame from Exercise 5.1.
# MAGIC 2. Write it to DBFS as a **Parquet** file at `/tmp/emp_dept_parquet`.
# MAGIC    Use `overwrite` mode.
# MAGIC 3. Read the Parquet file back into a new DataFrame.
# MAGIC 4. Confirm the record count matches the original.

# COMMAND ----------

# Exercise 7.1 — Your code here


# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 7.2 — Write Partitioned Data (5 points)
# MAGIC
# MAGIC 1. Write the employees DataFrame to `/tmp/employees_by_city` as **CSV**,
# MAGIC    partitioned by `city`. Use `overwrite` mode.
# MAGIC 2. List the files/partitions created using `dbutils.fs.ls`.
# MAGIC 3. Read back only the data for city **"Chicago"** using partition pruning
# MAGIC    and display it.

# COMMAND ----------

# Exercise 7.2 — Your code here

# Step 1: Write partitioned CSV


# Step 2: List partitions


# Step 3: Read Chicago partition


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Summary
# MAGIC
# MAGIC Congratulations on completing the Databricks PySpark assignment!
# MAGIC
# MAGIC Before submitting, make sure:
# MAGIC - [ ] All cells have been run and show output
# MAGIC - [ ] Your name and date are filled in at the top
# MAGIC - [ ] All exercises are attempted
# MAGIC - [ ] Code is clean and commented where required
# MAGIC
# MAGIC Export this notebook as **`.ipynb`** or **`.py`** (DBC format also accepted)
# MAGIC and submit via the course portal.
