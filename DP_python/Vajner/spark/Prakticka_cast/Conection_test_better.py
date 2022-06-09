import datetime
from SSH_connection import *
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import re as re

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

#print(df)

# df.to_excel(r'E:\skola\DP\DP\Outputs_write\Output_mysql.xlsx', sheet_name='Sheet1', na_rep="")


column_name = df.columns
#print(column_name)
for i in range(0, len(column_name)):
    coll_name_pd = str(column_name[i])
    s = df[coll_name_pd].iloc[0]
    #print(s)
    #print(type(s))
    if type(s) == datetime.datetime or type(s) == object:
        df[coll_name_pd] = df[coll_name_pd].astype('str')

# print(df.dtypes)

sc.conf.set("spark.sql.execution.arrow.enabled", "true")
spark_DF = sc.createDataFrame(df)

# spark_DF = spark_DF.withColumn("start_time", col("start_time").cast(TimestampType()))

# spark_DF.printSchema()
# spark_DF.select("start_time").show()
# spark_DF.show()

# find time related fata column and convert its format to timestamp if matches
time_columns = [x for x in spark_DF.columns if 'time' in x]

for i in range(0, len(time_columns)):
    col_name = str(time_columns[i])
    s = spark_DF.first()[col_name]
    # print(f'this is col: {col_name} number {i}')
    # print(f'this is string {s}')

    if type(s) == str:
        if re.fullmatch(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}', s):
            spark_DF = spark_DF.withColumn(col_name, col(col_name).cast(TimestampType()))
        else:
            continue
    else:
        continue

"""
if re.fullmatch(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}', s):


s = spark_DF.first()["start_time"]
print(re.fullmatch(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}', s))
"""
