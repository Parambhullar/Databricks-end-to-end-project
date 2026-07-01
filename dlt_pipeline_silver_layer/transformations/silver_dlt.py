from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import dlt
from utilities.utils import transformation

trans = transformation()
########################################################################
#customer

@dlt.view(
    name = "trans_customer"
)

def trans_customer():
    df = spark.readStream.format("delta")\
           .load("/Volumes/dbt_tutorial_dev/bronze/bronze_data/customer/data")
    #df = df.withColumn("phone", regexp_replace("phone", "[^\\d]", ""))
    df = df.withColumn("phone", regexp_replace("phone","\\D", ""))\
           .withColumn("signup_date",to_date(col("signup_date")))\
           .withColumn("domain",split(col("email"),"@")[1])\
           .drop("_rescued_data")
    df = trans.process_timestamp(df)
    df = trans.dedup(df,["customer_sk"])
    return df

rules= {
    "rule1" : "customer_sk IS NOT NULL",
    "rule2" : "customer_code IS NOT NULL"
}
@dlt.table(
    name = "final_customer"
)
#@dlt.expect_all(rules)i.e warning by default
@dlt.expect_all_or_drop(rules)
def silver_customer():
    df = dlt.readStream("trans_customer")
    return df

dlt.create_streaming_table("silver_customer")

dlt.create_auto_cdc_flow(
    target = "silver_customer",
    source = "final_customer",
    keys = ["customer_sk"],
    sequence_by = col("customer_sk"),
    stored_as_scd_type = 1
)

#####################################################

#product
@dlt.view(
    name = "trans_product"
)

def trans_product():
    df = spark.readStream.format("delta")\
              .load("/Volumes/dbt_tutorial_dev/bronze/bronze_data/product/data")
    df = df.withColumn("list_price",col("list_price").cast("double"))\
       .withColumn('modifiedDate',current_timestamp())\
       .withColumn("product_name",regexp_replace(col("product_name"),r"\b\d+\s*[a-zA-Z]+\b"," "))\
       .drop("_rescued_data")
    return df

dlt.create_streaming_table("silver_product")

dlt.create_auto_cdc_flow(
    target = "silver_product",
    source = "trans_product",
    keys = ["product_sk"],
    sequence_by = col("product_sk"),
    stored_as_scd_type = 1
)
#################################################
#return

@dlt.view(
    name = "trans_return"
)

def trans_return():
    df = spark.readStream.format("delta")\
              .load("/Volumes/dbt_tutorial_dev/bronze/bronze_data/return/data")
    df = df.withColumn("refund_amount",col("refund_amount").cast("double"))\
           .withColumn('modifiedDate',current_timestamp())\
           .withColumn("return_id", col("sales_id").cast("int"))\
           .drop("date_sk","_rescued_data","store_sk","product_sk")
    return df

dlt.create_streaming_table("silver_return")

dlt.create_auto_cdc_flow(
    target = "silver_return",
    source = "trans_return",
    keys = ["sales_id"],
    sequence_by = col("return_id"),
    stored_as_scd_type = 1
)
#################################################
#sales

@dlt.view(
    name = "trans_sales"
)

def trans_sales():
    df = spark.readStream.format("delta")\
              .load("/Volumes/dbt_tutorial_dev/bronze/bronze_data/sales/data")
    df = df.withColumn("modifiedDate", current_timestamp())
    df = df.drop("_rescued_data")
    df = df.fillna({"promotion_sk": "0"})
    return df

dlt.create_streaming_table("silver_sales")

dlt.create_auto_cdc_flow(
    target = "silver_sales",
    source = "trans_sales",
    keys = ["sales_id"],
    sequence_by = col("sales_id"),
    stored_as_scd_type = 1
)
#############################################################
#store

@dlt.view(
    name = "trans_store"
)

def trans_store():
    df = spark.readStream.format("delta")\
              .load("/Volumes/dbt_tutorial_dev/bronze/bronze_data/store/data")
    df = df.withColumn("open_date", to_date(col("open_date")))\
           .withColumn('modifiedDate',current_timestamp())\
           .withColumn("store_address",concat_ws(" ",col("city"),col("country"),col("state_province")))\
           .drop("_rescued_data","state_province","city","country")
    return df

dlt.create_streaming_table("silver_store")

dlt.create_auto_cdc_flow(
    target = "silver_store",
    source = "trans_store",
    keys = ["store_sk"],
    sequence_by = col("store_sk"),
    stored_as_scd_type = 1
    )
#################################################
#date

@dlt.view(
    name = "trans_date"
)

def trans_date():
    df = spark.readStream.format("delta")\
              .load("/Volumes/dbt_tutorial_dev/bronze/bronze_data/date/data")
    df = df.withColumn('modifiedDate',current_timestamp())\
           .drop("_rescued_data")
    return df

dlt.create_streaming_table("silver_date")

dlt.create_auto_cdc_flow(
    target = "silver_date",
    source = "trans_date",
    keys = ["date_sk"],
    sequence_by = col("date_sk"),
    stored_as_scd_type = 1
)
############################################################################################
#silver business view
@dlt.table(
    name = "silver_business"
)
def silver_business():
    df = dlt.readStream("silver_sales")\
            .join(dlt.readStream("silver_store"),["store_sk"])\
            .join(dlt.readStream("silver_date"),["date_sk"])\
            .join(dlt.readStream("silver_customer"),["customer_sk"])\
            .join(dlt.readStream("silver_product"),["product_sk"])\
            .join(dlt.readStream("silver_return"),["sales_id"])\
            .drop("modifiedDate")

    return df
