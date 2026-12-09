# San Francisco Crime Analysis (PySpark + Spark SQL)

Exploratory analysis of the San Francisco Police Department incident dataset ([DataSF](https://data.sfgov.org/api/views/tmnf-yvry/rows.csv?accessType=DOWNLOAD)), built on Databricks to practice PySpark and SQL.

## Contents
- `SF_crime_analysis.py`: Databricks notebook (source format). Import it in Databricks with **Workspace → Import**.

## Structure
1. **Import data**: download the CSV from DataSF into DBFS
2. **Data preparation**: parse dates and times, then derive Hour, Year and Month, and cast the coordinates
3. **Exploratory data analysis**
   - Crime counts by category and by police district
   - Crimes on Sundays (downtown filter, daily average)
   - Monthly trends, 2014–2018
   - Hourly crime counts on Dec 15, 2013–2018
   - Top-5 crime categories by hour in the 3 busiest districts (Southern, Mission, Northern)
   - Resolved vs. unresolved cases by category
   - Unresolved-case rate by district

## Key findings
- The most common crimes (excluding non-criminal and other offenses) are **larceny/theft, assault and vehicle theft**.
- **Southern, Mission and Northern** districts have the most incidents. **Richmond** has the fewest.
- Theft-related crimes make up a large share of unresolved cases.

## Tech
Databricks · PySpark · Spark SQL · pandas
