from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *

sc = SparkSession.builder \
    .master("local[*]") \
    .appName("Vypocet_odchylek") \
    .getOrCreate()

#path
path = 'E:\skola\DP\logovani_ublox\data_bez_cisel\proc_checked.csv'

#read
coords = sc.read.csv(path, sep=',', header=True)

#retype
coords = coords \
    .withColumn("start_time", col("start_time").cast(TimestampType())) \
    .withColumn("lat_mean", col("lat_mean").cast(DoubleType())) \
    .withColumn("lat_std", col("lat_std").cast(DoubleType())) \
    .withColumn("lon_mean", col("lon_mean").cast(DoubleType())) \
    .withColumn("lon_std", col("lon_std").cast(DoubleType())) \
    .withColumn("alt_mean", col("alt_mean").cast(DoubleType())) \
    .withColumn("alt_std", col("alt_std").cast(DoubleType()))

#selectin columns
coords_red = coords.select("start_time", "lat_mean", "lon_mean", "alt_mean")

#rename columns
newColumns = ["start_time", "lat", "lon", "alt"]
coords_renew = coords_red.toDF(*newColumns)

#simulating data stream from device
for i in range(1, coords_renew.count()):
    data_flow_sample = coords_renew.take(i)
    #print(data_flow_sample)
    coords_ren = sc.createDataFrame(data_flow_sample)

    #selecting literal value of lat,long mean
    meanLat = coords_ren.groupby().mean("lat").take(1)[0][0]
    meanLon = coords_ren.groupby().mean("lon").take(1)[0][0]

    #creating column of literals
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
    print(f"Iteration number {i}")
    #coords_dist.select("start_time", "distance_deviation[m]").orderBy(col("distance_deviation[m]").desc()).show()
