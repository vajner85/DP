from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *
from pyproj import *

sc = SparkSession.builder \
    .master("local[*]") \
    .appName("Transformace_souradnic") \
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

# definice systemu
crs_4326 = CRS("WGS84")
crs_sjtsk = CRS("EPSG:5514")

# vstupni system, vystupni system
# latitude = sirka --y, longtitude = delka--x

transformer = Transformer.from_crs(crs_4326, crs_sjtsk)
print(transformer.transform(49.452263035996815, 12.806988096043456))

# transformer = Transformer.from_crs(crs_sjtsk, crs_4326)
# print(transformer.transform(-868208.53,-1095793.57))


# print(coords_jtsk)
