-- ============================================================
-- Databricks Assignment — Spark SQL Exercises
-- ============================================================
-- Run these in a Databricks SQL cell (or %sql magic in a notebook)
-- after registering the required temp views:
--   emp_df.createOrReplaceTempView("employees")
--   dept_df.createOrReplaceTempView("departments")
--   sales_df.createOrReplaceTempView("sales")
-- ============================================================

-- -------------------------------------------------------
-- Exercise SQL-1: Basic SELECT (2 points)
-- List all employees hired in 2020 or later.
-- Show: first_name, last_name, job_title, hire_date
-- Sort by hire_date ascending.
-- -------------------------------------------------------

-- YOUR QUERY HERE:


-- -------------------------------------------------------
-- Exercise SQL-2: Aggregation with HAVING (3 points)
-- Find all cities that have more than 2 employees
-- and an average salary above 80,000.
-- Show: city, employee_count, avg_salary (rounded to 2 dp)
-- Sort by avg_salary descending.
-- -------------------------------------------------------

-- YOUR QUERY HERE:


-- -------------------------------------------------------
-- Exercise SQL-3: Subquery (3 points)
-- Find the employee(s) with the highest salary in each department.
-- Show: first_name, last_name, department_id, salary
-- (Hint: use a subquery or CTE with MAX salary per department)
-- -------------------------------------------------------

-- YOUR QUERY HERE:


-- -------------------------------------------------------
-- Exercise SQL-4: JOIN with Aggregation (4 points)
-- For each department, show:
--   department_name, total_budget, num_employees,
--   total_salary_cost, remaining_budget (budget - total_salary_cost)
-- Sort by remaining_budget ascending (most overspent first).
-- -------------------------------------------------------

-- YOUR QUERY HERE:


-- -------------------------------------------------------
-- Exercise SQL-5: Window Function (4 points)
-- Rank employees within each department by salary (highest = 1).
-- Show: first_name, last_name, department_id, salary, dept_salary_rank
-- Filter to show only the top 2 earners per department.
-- -------------------------------------------------------

-- YOUR QUERY HERE:


-- -------------------------------------------------------
-- Exercise SQL-6: CTE + Multi-step Logic (4 points)
-- Using a CTE:
--   Step 1: Calculate each employee's total sales revenue
--           (sum of total_revenue from sales table).
--   Step 2: Join back to employees and departments to produce:
--           first_name, last_name, department_name,
--           total_sales_revenue (0 if no sales), salary
--   Step 3: Show only employees whose total_sales_revenue
--           exceeds their monthly salary (salary / 12).
-- Sort by total_sales_revenue descending.
-- -------------------------------------------------------

-- YOUR QUERY HERE:
