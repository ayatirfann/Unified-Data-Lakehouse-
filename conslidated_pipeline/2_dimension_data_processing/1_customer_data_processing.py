# Databricks notebook source
from pyspark.sql import functions as F
from delta.tables import DeltaTable 

# COMMAND ----------

# MAGIC %run /Workspace/Users/ayatirfann@gmail.com/utilities

# COMMAND ----------

print(bronze_schema, silver_schema, gold_schema)

# COMMAND ----------

dbutils.widgets.text("catalog", "fmcg", "Catalog") 
dbutils.widgets.text("data_source", "customers", "Data Source") 



# COMMAND ----------

catalog =  dbutils.widgets.get("catalog")
data_source = dbutils.widgets.get("data_source")

base_path = f's3://sportsbar-dp-ayu/{data_source}/*.csv' 
print(base_path)

# COMMAND ----------


df = (
    spark.read.format("csv")
    .option("header", True)
    .option("InfoSchema", True)
    .load(base_path)
    .withColumn("read_timestamp", F.current_timestamp())
    .select("*", "_metadata.file_name", "_metadata.file_size")
    )
    
display(df.limit(10))


# COMMAND ----------

#print check data type
df.printSchema()

# COMMAND ----------

#directly write it to ur bronze without transformation because bronze includes raw data no transformation 
df.write\
    .format("delta")\
    .option("delta.enableChangeDataFeed", "true")\
    .mode("overwrite")\
    .saveAsTable(f"{catalog}.{bronze_schema}.{data_source}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Silver Processing 

# COMMAND ----------

df_bronze = spark.sql(f"SELECT * FROM {catalog}.{bronze_schema}.{data_source};")
df_bronze.show(10)

# COMMAND ----------

df_bronze.printSchema()

# COMMAND ----------

#find duplicate customers 
df_duplicates = df_bronze.groupBy("customer_id").count().where("count > 1")
display(df_duplicates)

# COMMAND ----------

#drop duplicates
print('Rows before duplicates dropped: ', df_bronze.count())
df_silver = df_bronze.dropDuplicates(['customer_id'])
print('Rows after duplicates dropped: ', df_silver.count())

# COMMAND ----------

#delete empty space in the customer column 
display(
    df_silver.filter(F.col("customer_name") != F.trim(F.col("customer_name")))
)

# COMMAND ----------

df_silver = df_silver.withColumn(
    "customer_name",
    F.trim(F.col("customer_name"))
)

# COMMAND ----------

display(
    df_silver.filter(F.col("customer_name") != F.trim(F.col("customer_name")))
)

# COMMAND ----------

#find distinct city names 
df_silver.select('city').distinct().show()

# COMMAND ----------

#fix the typos 
city_mapping = {
    'Bengaluruu': 'Bengaluru',
    'Bengalore': 'Begaluru', 

    'Hyderabadd': 'Hyderabad', 
    'Hyderbad': 'Hyderabad', 

    'NewDelhi': 'New Delhi', 
    'NewDheli': 'New Delhi', 
    'NewDelhee': 'New Delhi'
}

allowed = ["Bengaluru", "Hyderabad", "New Delhi"]

df_silver = (
    df_silver 
    .replace(city_mapping, subset=["city"])
    .withColumn(
        "city", 
        F.when(F.col("city").isNull(), None)
         .when(F.col("city").isin(allowed), F.col("city"))
         .otherwise(None)
    )
)

# COMMAND ----------

#Sanity check 
df_silver.select('city').distinct().show()

# COMMAND ----------

#the cities are now fixed 
#now i want to fix the title cases 
df_silver.select('customer_name').distinct().show()

# COMMAND ----------

#Title case fix 
#With initcap u ensure that the first letter is capital and the remaining are small. 
df_silver = df_silver.withColumn(
    "customer_name",
    F.when(F.col("customer_name").isNull(), None)
     .otherwise(F.initcap("customer_name"))
)

df_silver.select('customer_name').distinct().show()

# COMMAND ----------

#we saw that some cities are null lets checkout those entries 
df_silver.filter(F.col("city").isNull()).show(truncate=False)

# COMMAND ----------

#what we noticed is that the same customer has other cities also 
#so lets find all the records that have the customers from the above list to check their cities 
null_customer_names = ['Sprintx Nurtition', 'Zenathlete Foods', 'Primefuel Nutrition', 'Recovery Lane']
df_silver.filter(F.col("customer_name").isin(null_customer_names)).show(truncate=False)

# COMMAND ----------

#business confirmation note: city corrections confirmed by business team 

#lets create a dataframe which we will use later on to actually fix our issue 
customer_city_fix = {
    #Sprintx Nutrition 
    789403: "New Delhi", 

    #Zenathelete Foods 
    789420: "Bengaluru",

    #Primefuel Nutrition 
    789521: "Hyderabad", 

    #Recovery Lane 
    789603: "Hyderabad"
}

df_fix = spark.createDataFrame(
    [(k,v) for k,v in customer_city_fix.items()], 
    ["customer_id", "fixed_city"]
)

display(df_fix)

# COMMAND ----------

#now lets perform a join 
df_silver = (
    df_silver 
    .join(df_fix, "customer_id", "left")
    .withColumn(
        "city", 
        F.coalesce("city","fixed_city") #Replace null with fixed city
    )
    .drop("fixed_city")
)

display(df_silver)

# COMMAND ----------

#Sanity Checks 
null_customer_names = ['Sprintx Nutriotion', 'Zenathlete Foods', 'Primeful Nutrition', 'Recovery Lane']
df_silver.filter(F.col("customer_name").isin(null_customer_names)).show(truncate=False)

# COMMAND ----------

#remember when we imported the data the customer id was imported as a String? 
#so rn it is an integar in the silver layer and we want to convert it into String 
df_silver = df_silver.withColumn("customer_id", F.col("customer_id").cast("string"))
print(df_silver.printSchema())

# COMMAND ----------

#in our gold layer of the parent company we have different column names in the gold layer 
#here we have different column names 
#lets change the column names during this silver processing to align this child company data with the parent company data 
df_silver = (
    df_silver
    #Build customer column: Customer Name-City or CustomerName-Null
    .withColumn(
        "customer", 
        F.concat_ws("-", "customer_name", F.coalesce(F.col("city"), F.lit("Unknown")))
    )

    #static attributes aligned with parent data model 
    .withColumn("market", F.lit("India"))
    .withColumn("platform", F.lit("Sports Bar"))
    .withColumn("channel", F.lit("Acquisition"))
)
display(df_silver.limit(5))

# COMMAND ----------

df_silver.write\
    .format("delta") \
    .option("delta.enableChangeDataFeed", "true") \
    .option("mergeSchema", "true") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.{silver_schema}.{data_source}") 

# COMMAND ----------

# MAGIC %md
# MAGIC ###Gold Processing 

# COMMAND ----------

#cretae a dataframe out of your silver table 
df_silver = spark.sql(f"SELECT * FROM {catalog}.{silver_schema}.{data_source};")
df_gold = df_silver.select("customer_id", "customer_name", "city", "customer", "market", "platform", "channel")

# COMMAND ----------

df_gold.write\
    .format("delta") \
    .option("delta.enableChangeDataFeed", "true") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.{gold_schema}.sb_dim_{data_source}")

# COMMAND ----------

#merge
delta_table = DeltaTable.forName(spark, "fmcg.gold.dim_customers")
df_child_customers = spark.table("fmcg.gold.sb_dim_customers").select(
    F.col("customer_id").alias("customer_code"),
    "customer",
    "market",
    "platform",
    "channel"
)

# COMMAND ----------

delta_table.alias("target").merge(
    source=df_child_customers.alias("source"),
    condition="target.customer_code = source.customer_code"
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
