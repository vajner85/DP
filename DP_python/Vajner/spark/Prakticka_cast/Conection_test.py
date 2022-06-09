from SSH_connection import *
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *

sc = SparkSession.builder \
    .master("local[*]") \
    .appName("Import") \
    .getOrCreate()

set_credentials(
    ssh_host_='173.249.9.41',
    ssh_username_='edasmon',
    ssh_password_='Laborato5',
    database_username_='edasmon',
    database_password_='edas2016',
    database_name_='EDASMON')

open_ssh_tunnel()
mysql_connect()
df = run_query("SELECT * FROM ublox_test4")
df.head()
mysql_disconnect()
close_ssh_tunnel()

print(df)
# df.to_excel(r'E:\skola\DP\DP\Outputs_write\Output_mysql.xlsx', sheet_name='Sheet1', na_rep="")

df['start_time'] = df['start_time'].astype('str')
print(df.dtypes)

schema = StructType([
    StructField("start_time", StringType()),
    StructField("data_index", IntegerType()),
    StructField("config", StringType()),
    StructField("lat_mean", DoubleType()),
    StructField("lat_std", DoubleType()),
    StructField("lon_mean", DoubleType()),
    StructField("lon_std", DoubleType()),
    StructField("alt_mean", DoubleType()),
    StructField("alt_std", DoubleType()),
    StructField("hdop_mean", DoubleType()),
    StructField("fixing_time", IntegerType()),
    StructField("GP_used_mean", IntegerType()),
    StructField("GA_used_mean", IntegerType()),
    StructField("GL_used_mean", IntegerType()),
    StructField("GP_visible_mean", IntegerType()),
    StructField("GA_visible_mean", IntegerType()),
    StructField("GL_visible_mean", IntegerType()),
    StructField("used_count", IntegerType()),
    StructField("visible_count", IntegerType())
])

sc.conf.set("spark.sql.execution.arrow.enabled", "true")
spark_DF = sc.createDataFrame(df, schema=schema)

#spark_DF.select("start_time").show()

#spark_DF.printSchema()

spark_DF = spark_DF.withColumn("start_time", col("start_time").cast(TimestampType()))

#spark_DF.printSchema()
#spark_DF.select("start_time").show()
spark_DF.show()
