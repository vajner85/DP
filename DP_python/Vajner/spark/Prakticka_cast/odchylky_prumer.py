from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *
import pandas as pd
import matplotlib.pyplot as plt

sc = SparkSession.builder \
    .master("local[*]") \
    .appName("Vypocet_odchylek") \
    .getOrCreate()

path = 'E:\skola\DP\logovani_ublox\data_bez_cisel\proc_checked.csv'

coords = sc.read.csv(path, sep=',', header=True)

coords = coords \
    .withColumn("start_time", col("start_time").cast(TimestampType())) \
    .withColumn("lat_mean", col("lat_mean").cast(DoubleType())) \
    .withColumn("lat_std", col("lat_std").cast(DoubleType())) \
    .withColumn("lon_mean", col("lon_mean").cast(DoubleType())) \
    .withColumn("lon_std", col("lon_std").cast(DoubleType())) \
    .withColumn("alt_mean", col("alt_mean").cast(DoubleType())) \
    .withColumn("alt_std", col("alt_std").cast(DoubleType()))

coords_red = coords.select("start_time", "lat_mean", "lon_mean", "alt_mean")

newColumns = ["start_time", "lat", "lon", "alt"]
coords_ren = coords_red.toDF(*newColumns)

meanLat = coords_ren.groupby().mean("lat").take(1)[0][0]
meanLon = coords_ren.groupby().mean("lon").take(1)[0][0]

coords_ren = coords_ren \
    .withColumn("latMean", lit(meanLat)) \
    .withColumn("lonMean", lit(meanLon))

# Spherical distance calcualtion based on latitude and longitude with Apache Spark (inspiration: pavlov99, harpaj)
coords_dist = coords_ren.withColumn("a", (
        pow(sin(radians(col("lat") - col("latMean")) / 2), 2) +
        cos(radians(col("latMean"))) * cos(radians(col("lat"))) *
        pow(sin(radians(col("lon") - col("lonMean")) / 2), 2)
)).withColumn("distance_deviation[m]", atan2(sqrt(col("a")), sqrt(-col("a") + 1)) * 12742000)

coords_dist.show()
coords_dist.collect()
coords_dist.select("start_time", "distance_deviation[m]").orderBy(col("distance_deviation[m]").desc()).show()

coords_graph = coords_dist.where(col("distance_deviation[m]") < 0.06)

# Doing the heavy lifting in Spark. We could leverage the `histogram` function from the RDD api

dist_histogram = coords_graph.select(round('distance_deviation[m]', 4)).rdd.flatMap(lambda x: x).histogram(30)
print(dist_histogram)
# Loading the Computed Histogram into a Pandas Dataframe for plotting
pd.DataFrame(
    list(zip(*dist_histogram)),
    columns=['dist', 'frequency']
).set_index(
    'dist'
).plot(kind='bar')
plt.show()

coords_dist.write.csv("E:\skola\DP\DP\Outputs_write\odchylky.csv", header=True, mode="errorifexists")
