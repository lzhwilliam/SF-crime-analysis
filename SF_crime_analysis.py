# Databricks notebook source
# MAGIC %md
# MAGIC # Crime dataset analysis regarding San Francisco area's crime record
# MAGIC #### this project is regarding analysis on crime data collected by local government. this is a single person completed by myself and the sole purpose of this project is to research and finding useful insights through analysis while learning PySpark and improving SQL skills. 
# MAGIC
# MAGIC
# MAGIC #### this project consist of three parts:
# MAGIC ######    1. importing the datasets
# MAGIC ######    2. data preparation
# MAGIC ######    3. exploratory data analysis

# COMMAND ----------

# MAGIC %md
# MAGIC # **PART I : IMPORT DATA & ESSENTIAL PACKAGES**

# COMMAND ----------

from csv import reader
from pyspark.sql import Row
from pyspark.sql import SparkSession
from pyspark.sql.types import *
import pandas as pd
import seaborn as sb
import matplotlib.pyplot as plt
import warnings

import os
os.environ["PYSPARK_PYTHON"] = "python3"

# COMMAND ----------

# DBTITLE 1,import data into databricks through URL
import urllib.request
urllib.request.urlretrieve("https://data.sfgov.org/api/views/tmnf-yvry/rows.csv?accessType=DOWNLOAD", "/tmp/myxxxx.csv")
dbutils.fs.mv("file:/tmp/myxxxx.csv", "dbfs:/my_database/sf_crime_analysis/data/sf_crime.csv")
display(dbutils.fs.ls("dbfs:/my_database/sf_crime_analysis/data/"))

# COMMAND ----------

data_path = "dbfs:/my_database/sf_crime_analysis/data/sf_crime.csv"

# COMMAND ----------

# MAGIC %md
# MAGIC # **PART II: DATA PREPERATION**

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql import functions as F
from pyspark.sql.functions import year, month, to_date, to_timestamp, hour



spark = SparkSession \
    .builder\
    .appName("crime analysis") \
    .config("spark.some.config.option", "some-value") \
    .getOrCreate()

df_opt1 = spark.read.format("csv").option("header", "true").load(data_path)

df_opt1.createOrReplaceTempView("sf_crime")



df_opt1 = df_opt1.withColumn('Date', to_date(df_opt1.Date, "MM/d/yyyy"))
df_opt1 = df_opt1.withColumn('Time', to_timestamp(df_opt1.Time))
df_opt1 = df_opt1.withColumn('Hour', hour(df_opt1['Time']))
df_opt1 = df_opt1.withColumn('Year', year(df_opt1.Date))
df_opt1 = df_opt1.withColumn('month', month(df_opt1.Date))

df_opt1 = df_opt1.withColumn('X', df_opt1.X.cast('float'))
df_opt1 = df_opt1.withColumn('Y', df_opt1.Y.cast('float'))

display(df_opt1)

# COMMAND ----------

# MAGIC %md
# MAGIC #**PART III: EXPLORATORY DATA ANALYSIS**

# COMMAND ----------

# MAGIC %md
# MAGIC **EDA PART I: NUMBER OF CRIMES FOR DIFFERENT CATEGORY**

# COMMAND ----------

q1_result = spark.sql(" select category, count(*) as count from sf_crime where category != 'NON-CRIMINAL' and category != 'OTHER OFFENSES' group by 1 order by count DESC")
display(q1_result)

# COMMAND ----------

# MAGIC %md
# MAGIC the decending order by count of crime showed that the top 3 crime of all time in San Francisco is 
# MAGIC *  laceny/theft
# MAGIC *  ASSULT
# MAGIC *  VEHICLE THEFT
# MAGIC
# MAGIC
# MAGIC this has exclude the NON-CRIMINAL, OTHER OFFENSES category.

# COMMAND ----------

# MAGIC %md
# MAGIC **EDA PART II: NUMBER OF CRIMES FOR DIFFERENT DISTRICT**

# COMMAND ----------

# DBTITLE 0,EDA part II: number of crimes for different district
crimesByDistrict = spark.sql("SELECT PdDistrict, COUNT(*) as count FROM sf_crime GROUP BY  PdDistrict ORDER BY count DESC")
display(crimesByDistrict)

# COMMAND ----------

# MAGIC %md
# MAGIC *  southern
# MAGIC *  MISSION
# MAGIC *  NORTHERN
# MAGIC are the top 3 areas where crime happen the most
# MAGIC
# MAGIC
# MAGIC on the other hand, Richmond has the least amount of crime happening overall. 
# MAGIC
# MAGIC it is recommended that traveller to live in Richmond and avoid southern, mission and NORTHERN area

# COMMAND ----------

# MAGIC %md
# MAGIC **EDA PART III:NUMBER OF CRIMES ON EACH SUNDAY OVER THE YEARS**

# COMMAND ----------

# DBTITLE 0,EDA part III:number of crimes on each sunday over the years
from pyspark.sql.functions import udf
from pyspark.sql.types import BooleanType

sunday = df_opt1.filter(df_opt1.DayOfWeek == 'Sunday')

def sfdowntown(latitude, longitude):
    if latitude >= -122.4313 and latitude <= -122.4213 and longitude >= 37.7540 and longitude <= 37.7740:
      return True
    return False


sundayCrime_udf = udf(sfdowntown, BooleanType())
sunday_crime_df = sunday.withColumn('isDowntown', sundayCrime_udf('X', 'Y'))
sunday_crime_df = sunday_crime_df.filter(sunday_crime_df.isDowntown == True)
#display(sunday_crime_df)
total_count = sunday_crime_df.count()
print('San Francisco crime total counts on sunday over the year is ', total_count)

# COMMAND ----------

sunday.createOrReplaceTempView("sunday")
count = spark.sql("select Date, count(*) as count from sunday group by Date")

count.createOrReplaceTempView("count")
avg_count = spark.sql("select round(avg(count), 0) as avg_count from count")
print("average count crimes happened on sunday is around ")
display(avg_count)

# COMMAND ----------

# MAGIC %md
# MAGIC **EDA PART IV:ANALYSIS THE NUMBER OF CRIMES IN EACH MONTH BASED ON YEAR (2014 - 2018)**

# COMMAND ----------

# DBTITLE 0,EDA part IV:analysis the number of crimes through 2014 to 2018
year_month = df_opt1[(df_opt1['Year'] >= 2014) & (df_opt1['Year'] <= 2018)]
year_month = year_month['Year', 'month']
year_month.createOrReplaceTempView("year_month")
query = spark.sql("SELECT *, COUNT(*) AS count from year_month GROUP BY Year, month ORDER BY 1, 2")
display(query)

# COMMAND ----------

# MAGIC %md
# MAGIC first find is that there seem to be a pattern of increase and decrease in crime number throught out the months. this trend is particularly obvious in Jan, Feb, Mar, Apr, May, Sep, Oct, Nov. 
# MAGIC
# MAGIC second finding is that 2014 & 2016 to have a relatively lower crime incidents compare to 2015 & 2017. 
# MAGIC
# MAGIC suggesstions: businesses are better to plan ahead based on the analysis to ensure the safety of their business trips

# COMMAND ----------

# MAGIC %md
# MAGIC **EDA PART V: NUMBER OF CRIMES BASED ON HOURS IN CERTAIN DAYS(12/5 IN 2013 - 2018)**

# COMMAND ----------

# DBTITLE 0,EDA part V: number of crimes based on hours in certain days(12/5 in 2013 - 2018)
df_opt1.createOrReplaceTempView('sf_crime')
query = spark.sql("SELECT Year(Date) as Year, hour(Time) as Hour, COUNT(*) as count from sf_crime where month == 12 and dayofmonth(Date) == 15 and Year(Date) >= 2013 GROUP BY Year(Date), hour(Time) ORDER BY 1, 2")


# COMMAND ----------

display(query)

# COMMAND ----------

# MAGIC %md
# MAGIC **EDA PART VI: RELATIONSHIP BETWEEN CRIME CATEGORIES AND HOURS IN A DAY (BASED ON TOP 3 MOST DANGEROUS DISTRICT)**

# COMMAND ----------

# DBTITLE 0,EDA part VI: relationship between crime categories and hours in a day (based on top 3 most dangerous district) 
district_rank = df_opt1.groupBy('PdDistrict').count().orderBy('count', ascending = False)
display(district_rank)

# COMMAND ----------

df_opt1.createOrReplaceTempView('sf_crime')

mission_top5 = spark.sql(
'''
with temp as(
select Category
from(
      select Category, count(*) as count
      from sf_crime
      where PdDistrict = 'MISSION' and Category NOT IN ('NON-CRIMINAL', 'OTHER OFFENSES')
      group by Category
      order by count DESC)
LIMIT 5 )

select Category, hour, count(*) as count
FROM sf_crime
where Category in (select Category from temp) and PdDistrict = 'MISSION'
group by Category, hour
order by 1, 2
''')


southern_top5 = spark.sql(
'''
with temp as(
select Category
from(
      select Category, count(*) as count
      from sf_crime
      where PdDistrict = 'SOUTHERN' and Category NOT IN ('NON-CRIMINAL', 'OTHER OFFENSES')
      group by Category
      order by count DESC)
LIMIT 5 )

select Category, hour, count(*) as count
FROM sf_crime
where Category in (select Category from temp) and PdDistrict = 'SOUTHERN'
group by Category, hour
order by 1, 2
''')


northern_top5 = spark.sql(
'''
with temp as(
select Category
from(
      select Category, count(*) as count
      from sf_crime
      where PdDistrict = 'NORTHERN' and Category NOT IN ('NON-CRIMINAL', 'OTHER OFFENSES')
      group by Category
      order by count DESC)
LIMIT 5 )

select Category, hour, count(*) as count
FROM sf_crime
where Category in (select Category from temp) and PdDistrict = 'NORTHERN'
group by Category, hour
order by 1, 2
''')



display(mission_top5)
display(southern_top5)
display(northern_top5)

# COMMAND ----------

# MAGIC %md
# MAGIC originally I displayed all categories of crime for these three district. but the graph is too messy.
# MAGIC
# MAGIC so I selected only top 5 crime type regarding each district. 
# MAGIC
# MAGIC mission: 
# MAGIC *  assult 
# MAGIC *  drug
# MAGIC *  vehicle theft
# MAGIC *  warrent
# MAGIC *  larceny theft
# MAGIC
# MAGIC
# MAGIC southern:
# MAGIC *  assult 
# MAGIC *  drug
# MAGIC *  larceny theft
# MAGIC *  warrent
# MAGIC *  Vandalism
# MAGIC
# MAGIC
# MAGIC northern:
# MAGIC *  assult 
# MAGIC *  burglary
# MAGIC *  vehicle theft
# MAGIC *  Vandalism
# MAGIC *  larceny theft
# MAGIC
# MAGIC based on the result, the common types of crime amoung all three district are assult and larceny/theft. and larceny/theft is listed as the most happen crime amoung all.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **EDA PART VII: OBSERVE RESOLUTION ON DIFFERENT CATEGORIES OF CRIME**

# COMMAND ----------

# DBTITLE 0,EDA PART VII: OBSERVE RESOLUTION ON DIFFERENT CATEGORIES OF CRIME
df_pd = df_opt1.toPandas()
resolution = list(set(df_pd.Resolution))
resolution

# COMMAND ----------

def resolved(Resolution):
  if Resolution == 'NOT PROSECUTED' or Resolution == 'DISTRICT ATTORNEY REFUSES TO PROSECUTE' or Resolution == 'NONE' or Resolution == 'COMPLAINANT REFUSES TO PROSECUTE':
    return False
  return True

resolved_udf = udf(resolved, BooleanType())
df_q7 = df_opt1.withColumn("Resolved", resolved_udf('Resolution'))
df_q7.createOrReplaceTempView('new_df')

# COMMAND ----------

unResolvedCase = spark.sql("SELECT Category, count(*) as count FROM new_df where Resolved == 'False' and Category <> 'NON-CRIMINAL' GROUP BY Category ORDER BY count DESC")
ResolvedCase = spark.sql("SELECT Category, count(*) as count FROM new_df where Resolved == 'True' and Category <> 'NON-CRIMINAL' GROUP BY Category ORDER BY count DESC")

display(unResolvedCase)
display(ResolvedCase)

# COMMAND ----------

# MAGIC %md
# MAGIC After categorized types of resolution into resolved and unresolved, looking at the top 5 of each categories, I realized that larceny theft has a large proportion of unsolved cases among total number of cases, yet solved cases has only taken small amount of number among total solved cases. this is similar to veichle theft. 
# MAGIC
# MAGIC this find means that stealing is the most serious problem in SF, yet finding ways to resolve is a very important. 
# MAGIC
# MAGIC here I suggest that SF downtown area police department and regional government should come up or strict on the laws about stealing related crimes.

# COMMAND ----------

# MAGIC %md
# MAGIC **PART VIII: ANALYSIS FOR ANY OTHER FINDINGS OR INSIGHTS**

# COMMAND ----------

#which police district has the lowest resolution rate
district_reso = spark.sql("SELECT PdDistrict, Resolution, count(*) as count FROM sf_crime WHERE PdDistrict != 'NA' GROUP BY PdDistrict, Resolution ORDER BY 1, 2")
district_reso.createOrReplaceTempView('district_reso')
district_reso_rate = spark.sql("SELECT PdDistrict, Resolution, sum(count)/sum(sum(count)) over (Partition by PdDistrict) as rate FROM district_reso GROUP BY 1,2 ORDER BY 1, 3 DESC")
display(district_reso_rate.filter(district_reso_rate.Resolution == 'NONE').orderBy(district_reso_rate.rate, ascending = False))