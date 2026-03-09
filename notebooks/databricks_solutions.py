# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks Assignment — SOLUTIONS
# MAGIC
# MAGIC > **Instructor Reference Only** — Do not distribute to students.
# MAGIC
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: SparkSession & RDD Basics

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 1.1 — Verify SparkSession

# COMMAND ----------

# Solution 1.1
print(f"Spark version: {spark.version}")
print(f"App name: {spark.sparkContext.appName}")
print(f"SparkSession active: {spark is not None}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 1.2 — Create an RDD and perform basic operations

# COMMAND ----------

# Solution 1.2
numbers = [10, 25, 3, 47, 8, 99, 56, 33, 71, 14]

# Step 1: Create RDD
rdd = spark.sparkContext.parallelize(numbers)

# Step 2: Filter numbers greater than 20
filtered_rdd = rdd.filter(lambda x: x > 20)

# Step 3: Square each number
squared_rdd = filtered_rdd.map(lambda x: x ** 2)

# Step 4: Collect and print
result = squared_rdd.collect()
print("Numbers > 20, squared:", result)
# Expected: [625, 2209, 9801, 3136, 1089, 5041]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 1.3 — Word Count using RDD

# COMMAND ----------

# Solution 1.3
sentence = """
Apache Spark is a unified analytics engine for large scale data processing
Spark provides high level APIs in Java Scala Python and R
Spark also supports a rich set of higher level tools including Spark SQL for SQL and structured data processing
"""

word_rdd = spark.sparkContext.parallelize(sentence.strip().split())
word_counts = (
    word_rdd
    .map(lambda word: (word.lower(), 1))
    .reduceByKey(lambda a, b: a + b)
    .sortBy(lambda x: x[1], ascending=False)
)
top_5 = word_counts.take(5)
print("Top 5 words:")
for word, count in top_5:
    print(f"  {word}: {count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: DataFrame Creation & Schema

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 2.1 — Create a DataFrame from a list

# COMMAND ----------

# Solution 2.1
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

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

schema = StructType([
    StructField("student_id", IntegerType(), nullable=False),
    StructField("name",       StringType(),  nullable=False),
    StructField("subject",    StringType(),  nullable=True),
    StructField("score",      DoubleType(),  nullable=True),
])

students_df = spark.createDataFrame(students_data, schema=schema)
students_df.show()
students_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 2.2 — Load the employees CSV

# COMMAND ----------

# Solution 2.2
emp_df = spark.read.csv(
    "/FileStore/tables/employees.csv",
    header=True,
    inferSchema=True
)
emp_df.show(10)
emp_df.printSchema()
print(f"Total employees: {emp_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 2.3 — Load the sales JSON

# COMMAND ----------

# Solution 2.3
from pyspark.sql.functions import col

sales_df = spark.read.json("/FileStore/tables/sales.json", multiLine=True)
sales_df.show(5)

sales_df = sales_df.withColumn(
    "total_revenue",
    col("quantity") * col("unit_price")
)
sales_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: DataFrame Transformations

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 3.1 — Select and Filter

# COMMAND ----------

# Solution 3.1
from pyspark.sql.functions import col

(
    emp_df
    .select("first_name", "last_name", "job_title", "salary")
    .filter(col("salary") > 85000)
    .orderBy(col("salary").desc())
    .show()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 3.2 — Column Transformations

# COMMAND ----------

# Solution 3.2
from pyspark.sql.functions import col, round, concat, lit, when

result_df = (
    emp_df
    .withColumn("annual_bonus", round(col("salary") * 0.10, 2))
    .withColumn("full_name", concat(col("first_name"), lit(" "), col("last_name")))
    .withColumn(
        "seniority",
        when(col("salary") >= 110000, "Senior")
        .when(col("salary") >= 85000,  "Mid-Level")
        .otherwise("Junior")
    )
)
result_df.select("full_name", "salary", "annual_bonus", "seniority").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 3.3 — Date Functions

# COMMAND ----------

# Solution 3.3
from pyspark.sql.functions import to_date, datediff, current_date, year, floor

date_df = (
    emp_df
    .withColumn("hire_date", to_date(col("hire_date"), "yyyy-MM-dd"))
    .withColumn("years_of_service", floor(datediff(current_date(), col("hire_date")) / 365))
    .withColumn("hire_year", year(col("hire_date")))
    .filter(col("hire_date") < "2019-01-01")
    .orderBy(col("years_of_service").desc())
)
date_df.select("first_name", "last_name", "hire_date", "hire_year", "years_of_service").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 3.4 — Handling Nulls and Duplicates

# COMMAND ----------

# Solution 3.4
from pyspark.sql.functions import coalesce, lit

null_data = [
    (1, "Alice",   30,   "Engineering"),
    (2, "Bob",     None, "Marketing"),
    (3, "Carol",   27,   None),
    (4, "David",   35,   "Engineering"),
    (4, "David",   35,   "Engineering"),
    (5, None,      28,   "Sales"),
]
null_schema = ["id", "name", "age", "department"]

null_df = spark.createDataFrame(null_data, schema=null_schema)

# Drop duplicates
clean_df = null_df.dropDuplicates()

# Fill nulls
clean_df = clean_df.fillna({"age": 0, "department": "Unknown"})
clean_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: Aggregations & GroupBy

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 4.1 — Basic Aggregations

# COMMAND ----------

# Solution 4.1
from pyspark.sql.functions import count, avg, max, min, sum, round

emp_df.agg(
    count("employee_id").alias("total_employees"),
    round(avg("salary"), 2).alias("avg_salary"),
    max("salary").alias("max_salary"),
    min("salary").alias("min_salary"),
    sum("salary").alias("total_salary"),
).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 4.2 — GroupBy with Aggregations

# COMMAND ----------

# Solution 4.2
from pyspark.sql.functions import count, avg, max, round

(
    emp_df
    .groupBy("city")
    .agg(
        count("employee_id").alias("num_employees"),
        round(avg("salary"), 2).alias("avg_salary"),
        max("salary").alias("max_salary"),
    )
    .orderBy(col("avg_salary").desc())
    .show()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 4.3 — Window Functions

# COMMAND ----------

# Solution 4.3
from pyspark.sql.functions import rank
from pyspark.sql.window import Window

window_spec = Window.partitionBy("city").orderBy(col("salary").desc())

ranked_df = emp_df.withColumn("salary_rank", rank().over(window_spec))
ranked_df.select("first_name", "last_name", "city", "salary", "salary_rank") \
         .filter(col("salary_rank") == 1) \
         .orderBy("city") \
         .show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 5: Joins

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 5.1 — Inner Join

# COMMAND ----------

# Solution 5.1
dept_df = spark.read.csv(
    "/FileStore/tables/departments.csv",
    header=True,
    inferSchema=True
)

emp_dept_df = (
    emp_df
    .join(dept_df, on="department_id", how="inner")
    .select("first_name", "last_name", "department_name", "salary", "budget")
    .orderBy("department_name", col("salary").desc())
)
emp_dept_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 5.2 — Left Join

# COMMAND ----------

# Solution 5.2
emp_sales_df = (
    emp_df
    .join(sales_df, on="employee_id", how="left")
    .select("first_name", "last_name", "product", "quantity", "total_revenue")
    .fillna({"product": "No Sales", "total_revenue": 0})
)
emp_sales_df.show()

no_sales_count = emp_sales_df.filter(col("product") == "No Sales").count()
print(f"Employees with no sales: {no_sales_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 5.3 — Multi-Table Join & Summary

# COMMAND ----------

# Solution 5.3
from pyspark.sql.functions import sum, avg, round

summary_df = (
    emp_df
    .join(dept_df, on="department_id", how="inner")
    .join(sales_df, on="employee_id", how="left")
    .groupBy("department_name")
    .agg(
        round(sum("total_revenue"), 2).alias("total_revenue"),
        round(avg("total_revenue"), 2).alias("avg_revenue_per_sale"),
    )
    .orderBy(col("total_revenue").desc())
)
summary_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 6: Spark SQL

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 6.1 — Register and Query Temp Views

# COMMAND ----------

# Solution 6.1

# Step 1: Register temp views
emp_df.createOrReplaceTempView("employees")
dept_df.createOrReplaceTempView("departments")

# Step 2: Query
spark.sql("""
    SELECT
        d.department_name,
        COUNT(e.employee_id) AS num_employees,
        ROUND(AVG(e.salary), 2) AS avg_salary
    FROM employees e
    JOIN departments d ON e.department_id = d.department_id
    GROUP BY d.department_name
    HAVING COUNT(e.employee_id) > 3
    ORDER BY avg_salary DESC
""").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 6.2 — Complex SQL Query

# COMMAND ----------

# Solution 6.2
query = """
    SELECT
        e.first_name,
        e.last_name,
        d.department_name,
        e.salary,
        ROUND(dept_avg.avg_salary, 2) AS dept_avg_salary
    FROM employees e
    JOIN departments d ON e.department_id = d.department_id
    JOIN (
        SELECT department_id, AVG(salary) AS avg_salary
        FROM employees
        GROUP BY department_id
    ) dept_avg ON e.department_id = dept_avg.department_id
    WHERE e.salary > dept_avg.avg_salary
    ORDER BY d.department_name, e.salary DESC
"""
spark.sql(query).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 7: Reading & Writing Data

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 7.1 — Write and Read Parquet

# COMMAND ----------

# Solution 7.1

# Write to Parquet
emp_dept_df.write.mode("overwrite").parquet("/tmp/emp_dept_parquet")

# Read back
parquet_df = spark.read.parquet("/tmp/emp_dept_parquet")
print(f"Original count : {emp_dept_df.count()}")
print(f"Parquet count  : {parquet_df.count()}")
parquet_df.show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exercise 7.2 — Write Partitioned Data

# COMMAND ----------

# Solution 7.2

# Step 1: Write partitioned by city
emp_df.write.mode("overwrite").partitionBy("city").csv("/tmp/employees_by_city", header=True)

# Step 2: List partitions
display(dbutils.fs.ls("/tmp/employees_by_city"))

# Step 3: Read only Chicago partition
chicago_df = spark.read.csv(
    "/tmp/employees_by_city/city=Chicago",
    header=True,
    inferSchema=True
)
chicago_df.show()
