import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

customer_df = spark.sql("SELECT * from capstone_project_db.customers_dataset_csv")
 
drop_dup_cust_df = customer_df.dropDuplicates(["customer_id"])
 
drop_null_email_zip_df = drop_dup_cust_df.filter(drop_dup_cust_df.email.isNotNull() & drop_dup_cust_df.zip_code.isNotNull())

drop_null_email_zip_df.printSchema()
drop_null_email_zip_df.show()
 
drop_null_email_zip_df.write.mode("overwrite").parquet("s3://capstone-project03/target/cleansed_customer_data/")

job.commit()