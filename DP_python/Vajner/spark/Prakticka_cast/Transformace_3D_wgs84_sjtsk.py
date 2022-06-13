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
coords.printSchema()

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


transformer_3d = Transformer.from_crs(
    crs_4326.to_3d(),
    crs_sjtsk.to_3d(),
)

#print(transformer.transform(49.452263035996815, 12.806988096043456, 200))

# transformer = Transformer.from_crs(crs_sjtsk, crs_4326)
# print(transformer.transform(-868208.53,-1095793.57))
coords_jtsk_rdd = coords_ren.rdd.map(lambda x:
                                     (x.start_time, transformer_3d.transform(x.lat, x.lon, x.alt))
                                     )
coords_jtsk = coords_jtsk_rdd.toDF(["start_time", "coords"])

coords_jtsk.show()

coords_sjtsk_rdd = coords_jtsk.rdd.map(lambda x:
                                       (x.start_time, x.coords[0], x.coords[1], x.coords[2])
                                       )
coords_sjtsk = coords_sjtsk_rdd.toDF(["start_time", "Y", "X", "alt"])
coords_sjtsk.show()

#coords_sjtsk.write.csv("E:\skola\DP\DP\Outputs_write\Output_transformace")

coords_sjtsk.show()