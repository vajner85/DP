from App.graf_odchylek_arrow_def import *
from App.Transformace_2D_def import *
from App.Transformace_3D_def import *
from App.Vrstevnice_def import *
from pyspark.sql import SparkSession

# SparkSession
sc = SparkSession.builder \
    .master("local[*]") \
    .appName("Graf_smeru_odchylek") \
    .getOrCreate()

path = "E:\skola\DP\DP\Outputs_write\odchylky.csv\part-00000-903cdf65-8595-47bb-96fd-c9e360759c40-c000.csv"

coords = sc.read.csv(path, sep=',', header=True, inferSchema=True)

coords = sc.createDataFrame(coords.select("*").orderBy(col("distance_deviation[m]")).take(50))

#graph_deviation(coords=coords)

#transformace_2d(coords=coords, input_system="EPSG:4326", output_system="EPSG: 5514", lat_column_name="lat", lon_column_name="lon", identifier_column_name="start_time")

#transformace_3d(coords=coords, input_system="EPSG:4326", output_system="EPSG: 5514", lat_column_name="lat", lon_column_name="lon", identifier_column_name="start_time", alt_column_name="alt")

path2 = 'E:\skola\DP\DP\koty.txt'

coords2 = sc.read.csv(path2, sep=' ', header=True)

contour(coords=coords2, x_coord_name="X", y_coord_name="Y", z_coord_name="Z", levels=25)
