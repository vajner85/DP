import pyspark
from pyspark.sql.functions import *
import pandas as pd
import matplotlib.pyplot as plt


def deviation_from_mean(coords: pyspark.sql.DataFrame, identifier_column_name: str, lat_column_name: str,
                        lon_column_name: str, alt_column_name: str):
    """
    Calculates distance deviation from mean of latitudes and longitudes
    'lat_column_name' - column of latitudes
    'lon_column_name' - column of longitudes
    'alt_column_name' - column of altitudes
    """

    coords_red = coords.select(identifier_column_name, lat_column_name, lon_column_name, alt_column_name)

    newColumns = [identifier_column_name, "lat", "lon", "alt"]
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

    coords_dist.select("start_time", "distance_deviation[m]").orderBy(col("distance_deviation[m]").desc()).show()

    coords_graph = coords_dist.where(col("distance_deviation[m]") < 0.01)

    # Doing the heavy lifting in Spark. We could leverage the `histogram` function from the RDD api
    dist_histogram = coords_graph.select(round('distance_deviation[m]', 4)).rdd.flatMap(lambda x: x).histogram(20)
    #print(dist_histogram)
    # Loading the Computed Histogram into a Pandas Dataframe for plotting
    pd.DataFrame(
        list(zip(*dist_histogram)),
        columns=['dist', 'frequency']
    ).set_index(
        'dist'
    ).plot(kind='bar')
    plt.show()

    return coords_dist.collect()
