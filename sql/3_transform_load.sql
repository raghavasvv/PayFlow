-- ============================================================
-- STEP 3: TRANSFORM & LOAD
-- US Payroll ETL — Snowflake Transformations
-- Run these in order after Snowpipe has loaded raw data
-- ============================================================


-- ============================================================
-- 3A. STAGING LAYER: Clean & standardize raw data
-- ============================================================

CREATE OR REPLACE TABLE PAYROLL_DB.STAGING.PAYROLL_CLEANED AS
SELECT
    employee_id,
    TRIM(UPPER(first_name))                             AS first_name,
    TRIM(UPPER(last_name))                              AS last_name,
    TRIM(UPPER(first_name)) || ' ' || TRIM(UPPER(last_name)) AS full_name,
    INITCAP(gender)                                     AS gender,
    INITCAP(ethnicity)                                  AS ethnicity,
    UPPER(state)                                        AS state,
    INITCAP(department)                                 AS department,
    INITCAP(job_title)                                  AS job_title,
    INITCAP(employment_type)                            AS employment_type,
    INITCAP(employment_status)                          AS employment_status,
    TO_DATE(hire_date)                                  AS hire_date,
    TO_DATE(pay_period_start)                           AS pay_period_start,
    TO_DATE(pay_period_end)                             AS pay_period_end,
    DATEDIFF('year', hire_date, CURRENT_DATE())         AS years_of_service,

    -- Pay figures (rounded to 2 decimal places)
    ROUND(annual_salary, 2)                             AS annual_salary,
    ROUND(hourly_rate, 2)                               AS hourly_rate,
    hours_worked,
    ROUND(gross_pay, 2)                                 AS gross_pay,
    ROUND(federal_tax, 2)                               AS federal_tax,
    ROUND(state_tax, 2)                                 AS state_tax,
    ROUND(social_security, 2)                           AS social_security,
    ROUND(medicare, 2)                                  AS medicare,
    ROUND(health_insurance_deduction, 2)                AS health_insurance_deduction,
    ROUND(retirement_401k, 2)                           AS retirement_401k,
    ROUND(total_deductions, 2)                          AS total_deductions,
    ROUND(net_pay, 2)                                   AS net_pay,
    ROUND(ytd_gross_pay, 2)                             AS ytd_gross_pay,

    -- Derived: effective tax rate
    ROUND(SAFE_DIVIDE(federal_tax + state_tax, gross_pay) * 100, 2) AS effective_tax_rate_pct,

    -- Derived: pay band classification
    CASE
        WHEN annual_salary < 50000  THEN 'Band 1: <$50K'
        WHEN annual_salary < 75000  THEN 'Band 2: $50K–$75K'
        WHEN annual_salary < 100000 THEN 'Band 3: $75K–$100K'
        WHEN annual_salary < 150000 THEN 'Band 4: $100K–$150K'
        ELSE                             'Band 5: $150K+'
    END AS salary_band,

    -- Data quality flag
    CASE
        WHEN net_pay < 0             THEN 'NEGATIVE_NET_PAY'
        WHEN gross_pay = 0           THEN 'ZERO_GROSS_PAY'
        WHEN hours_worked = 0        THEN 'ZERO_HOURS'
        ELSE                              'VALID'
    END AS data_quality_flag,

    CURRENT_TIMESTAMP() AS transformed_at

FROM PAYROLL_DB.RAW.PAYROLL_RAW
WHERE employee_id IS NOT NULL
  AND pay_period_start IS NOT NULL;


-- ============================================================
-- 3B. ANALYTICS LAYER: Fact & Dimension tables
-- ============================================================

-- Dimension: Employee
CREATE OR REPLACE TABLE PAYROLL_DB.ANALYTICS.DIM_EMPLOYEE AS
SELECT DISTINCT
    employee_id,
    full_name,
    first_name,
    last_name,
    gender,
    ethnicity,
    state,
    department,
    job_title,
    employment_type,
    employment_status,
    hire_date,
    years_of_service,
    salary_band,
    annual_salary,
    hourly_rate
FROM PAYROLL_DB.STAGING.PAYROLL_CLEANED
QUALIFY ROW_NUMBER() OVER (PARTITION BY employee_id ORDER BY transformed_at DESC) = 1;


-- Dimension: Date (pay period)
CREATE OR REPLACE TABLE PAYROLL_DB.ANALYTICS.DIM_DATE AS
SELECT DISTINCT
    pay_period_start                                        AS date_key,
    pay_period_start,
    pay_period_end,
    YEAR(pay_period_start)                                  AS pay_year,
    MONTH(pay_period_start)                                 AS pay_month,
    MONTHNAME(pay_period_start)                             AS pay_month_name,
    QUARTER(pay_period_start)                               AS pay_quarter,
    DAYOFWEEK(pay_period_start)                             AS day_of_week
FROM PAYROLL_DB.STAGING.PAYROLL_CLEANED;


-- Fact: Payroll
CREATE OR REPLACE TABLE PAYROLL_DB.ANALYTICS.FACT_PAYROLL AS
SELECT
    employee_id,
    pay_period_start                                        AS date_key,
    department,
    state,
    employment_type,
    employment_status,
    gross_pay,
    net_pay,
    federal_tax,
    state_tax,
    social_security,
    medicare,
    health_insurance_deduction,
    retirement_401k,
    total_deductions,
    ytd_gross_pay,
    hours_worked,
    effective_tax_rate_pct,
    data_quality_flag,
    transformed_at
FROM PAYROLL_DB.STAGING.PAYROLL_CLEANED;


-- ============================================================
-- 3C. REPORTING AGGREGATES (for Power BI)
-- ============================================================

-- Total payroll cost by department
CREATE OR REPLACE VIEW PAYROLL_DB.ANALYTICS.VW_PAYROLL_BY_DEPARTMENT AS
SELECT
    department,
    COUNT(DISTINCT employee_id)         AS headcount,
    ROUND(SUM(gross_pay), 2)            AS total_gross_pay,
    ROUND(SUM(net_pay), 2)              AS total_net_pay,
    ROUND(AVG(gross_pay), 2)            AS avg_gross_pay,
    ROUND(AVG(annual_salary), 2)        AS avg_annual_salary,
    ROUND(SUM(federal_tax), 2)          AS total_federal_tax,
    ROUND(SUM(retirement_401k), 2)      AS total_401k_contributions,
    ROUND(SUM(total_deductions), 2)     AS total_deductions
FROM PAYROLL_DB.ANALYTICS.FACT_PAYROLL
GROUP BY department
ORDER BY total_gross_pay DESC;


-- Payroll trend by pay period
CREATE OR REPLACE VIEW PAYROLL_DB.ANALYTICS.VW_PAYROLL_TREND AS
SELECT
    d.pay_year,
    d.pay_month,
    d.pay_month_name,
    d.pay_quarter,
    COUNT(DISTINCT f.employee_id)       AS employees_paid,
    ROUND(SUM(f.gross_pay), 2)          AS total_gross_pay,
    ROUND(SUM(f.net_pay), 2)            AS total_net_pay,
    ROUND(SUM(f.total_deductions), 2)   AS total_deductions
FROM PAYROLL_DB.ANALYTICS.FACT_PAYROLL f
JOIN PAYROLL_DB.ANALYTICS.DIM_DATE d ON f.date_key = d.date_key
GROUP BY 1, 2, 3, 4
ORDER BY 1, 2;


-- Salary distribution by band & gender (DEI reporting)
CREATE OR REPLACE VIEW PAYROLL_DB.ANALYTICS.VW_SALARY_EQUITY AS
SELECT
    department,
    gender,
    salary_band,
    COUNT(*)                            AS employee_count,
    ROUND(AVG(annual_salary), 2)        AS avg_salary,
    ROUND(MIN(annual_salary), 2)        AS min_salary,
    ROUND(MAX(annual_salary), 2)        AS max_salary,
    ROUND(MEDIAN(annual_salary), 2)     AS median_salary
FROM PAYROLL_DB.ANALYTICS.DIM_EMPLOYEE
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3;


-- Top earners
CREATE OR REPLACE VIEW PAYROLL_DB.ANALYTICS.VW_TOP_EARNERS AS
SELECT
    e.employee_id,
    e.full_name,
    e.department,
    e.job_title,
    e.state,
    e.annual_salary,
    e.salary_band,
    e.years_of_service,
    f.gross_pay,
    f.net_pay,
    f.retirement_401k
FROM PAYROLL_DB.ANALYTICS.DIM_EMPLOYEE e
JOIN PAYROLL_DB.ANALYTICS.FACT_PAYROLL f ON e.employee_id = f.employee_id
ORDER BY e.annual_salary DESC
LIMIT 50;


-- State-level payroll summary
CREATE OR REPLACE VIEW PAYROLL_DB.ANALYTICS.VW_PAYROLL_BY_STATE AS
SELECT
    state,
    COUNT(DISTINCT employee_id)         AS headcount,
    ROUND(SUM(gross_pay), 2)            AS total_gross_pay,
    ROUND(AVG(annual_salary), 2)        AS avg_annual_salary,
    ROUND(SUM(state_tax), 2)            AS total_state_tax
FROM PAYROLL_DB.ANALYTICS.FACT_PAYROLL
JOIN PAYROLL_DB.ANALYTICS.DIM_EMPLOYEE USING (employee_id)
GROUP BY state
ORDER BY total_gross_pay DESC;


-- ============================================================
-- 3D. DATA QUALITY REPORT
-- ============================================================
SELECT
    data_quality_flag,
    COUNT(*) AS record_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_of_total
FROM PAYROLL_DB.STAGING.PAYROLL_CLEANED
GROUP BY data_quality_flag;
