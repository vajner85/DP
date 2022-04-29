from pyspark.sql import SparkSession
from pyspark.sql.types import *
import pyspark.sql.functions as F

schema = StructType([
    StructField("point", StringType()),
    StructField("Xcoord", DoubleType()),
    StructField("Ycoord", DoubleType()),
    StructField("Zcoord", DoubleType())
])

sc = SparkSession.builder \
    .master("local") \
    .appName("DataFrame_ukazka") \
    .getOrCreate()

path = 'E:\skola\DP\data_testovani/data_test_dataframe.csv'

coords = sc.read.csv(path, sep=';', header=False, schema=schema)

coords.printSchema()
coords.select("point").show()


X0 = coords.first()["Xcoord"]
Y0 = coords.first()["Ycoord"]

coords = coords.withColumn("distance", (
    F.sqrt(F.pow(coords.Xcoord - X0, 2) + F.pow(coords.Ycoord - Y0, 2)) * 0.012
))
coords.collect()
coords.printSchema()
coords.show()
