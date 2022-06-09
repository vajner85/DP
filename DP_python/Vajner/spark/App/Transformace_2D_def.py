import pyspark
from pyspark.sql.functions import *
from pyproj import *


def transformace_2d(coords: pyspark.sql.DataFrame, input_system: str, output_system: str, lat_column_name: str,
                    lon_column_name: str, identifier_column_name: str):
    """
    Performs 2D transformation on PySpark DataFrame with help of PyPROJ library.
    Coordinate systems input as string with format "EPSG: 'system number' -->
    --> "EPSG:4326" for WGS
    --> "EPSG:5514" for S-JTSK
    """

    coords_ren = coords.select(col(identifier_column_name), col(lat_column_name), col(lon_column_name))

    newColumns = [identifier_column_name, "lat", "lon"]
    coords_ren = coords_ren.toDF(*newColumns)

    # definice systemu
    crs_input = CRS(input_system)
    crs_output = CRS(output_system)

    # vstupni system, vystupni system
    # latitude = sirka --y, longtitude = delka--x

    transformer = Transformer.from_crs(crs_input, crs_output)

    # print(transformer.transform(49.452263035996815, 12.806988096043456))

    coords_jtsk_rdd = coords_ren.rdd.map(lambda x:
                                         (x[identifier_column_name], transformer.transform(x.lat, x.lon))
                                         )
    coords_jtsk = coords_jtsk_rdd.toDF([identifier_column_name, "coords"])

    coords_jtsk.show()

    coords_sjtsk_rdd = coords_jtsk.rdd.map(lambda x:
                                           (x[identifier_column_name], x.coords[0], x.coords[1])
                                           )
    coords_sjtsk = coords_sjtsk_rdd.toDF([identifier_column_name, "Y/lat", "X/lon"])
    coords_sjtsk.show()

    # coords_sjtsk.write.csv("E:\skola\DP\DP\Outputs_write\Output_transformace")
