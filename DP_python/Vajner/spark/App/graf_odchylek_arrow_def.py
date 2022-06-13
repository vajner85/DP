import pyspark.sql
import matplotlib.pyplot as plt
import numpy as np
from geographiclib.geodesic import Geodesic
import math as m


def graph_deviation(coords: pyspark.sql.DataFrame, start_lat_column_name: str, start_lon_column_name: str, lat_column_name: str,
                        lon_column_name: str, distance_deviation_column_name: str):
    """ coords is PySpark DataFrame
    Creates graph of deviations from avg. point destination based on DF with columns named and containing:
    "distance_deviation[m]" - deviations from point in metres
    "start_lat_column_name" - mean of latitudes / starting point lat/x
    "start_lon_column_name" - mean of longitudes / starting point lon/y
    "lat_column_name" - latitude of point / endpoint
    "lon_column_name" - longitude of point / endpoint
    """

    # selection of mean lat and long as value
    Mean_lat = coords.select(start_lat_column_name).take(1)[0][0]
    Mean_lon = coords.select(start_lon_column_name).take(1)[0][0]

    # funkcion - bearing calculation
    def get_bearing(lat1, lat2, long1, long2):

        brng = Geodesic.WGS84.Inverse(lat1, long1, lat2, long2)['azi1']

        return brng

    # selecting latitude, longtitude and distance as lists
    lat_list = coords.select(lat_column_name).rdd.flatMap(lambda x: x).collect()
    lon_list = coords.select(lon_column_name).rdd.flatMap(lambda x: x).collect()
    dist_list = coords.select(distance_deviation_column_name).rdd.flatMap(lambda x: x).collect()

    # bearing calculation from lat and long
    bearing_list = []
    for i in range(len(lat_list)):
        lat = lat_list[i]
        lon = lon_list[i]
        bearing_list.append(get_bearing(Mean_lat, lat, Mean_lon, lon))

    # calculating X any Y vectors of movement
    U = []
    V = []
    for i in range(len(dist_list)):
        u = dist_list[i] * m.cos(bearing_list[i])
        v = dist_list[i] * m.sin(bearing_list[i])

        U.append(u)
        V.append(v)

    # list of lat and long mean
    latMean_list = coords.select(start_lat_column_name).rdd.flatMap(lambda x: x).collect()
    lonMean_list = coords.select(start_lon_column_name).rdd.flatMap(lambda x: x).collect()

    # number of obervations
    number = len(latMean_list)

    coordinates = []
    xcoord = []
    ycoord = []

    for i in range(0, m.ceil(np.sqrt(number)) * 10, 10):
        for j in range(0, m.ceil(np.sqrt(number)) * 10, 10):
            cord = [i, j]
            xcoord.append(i)
            ycoord.append(j)
            coordinates.append(cord)

    difference_in_length = len(xcoord) - len(bearing_list)
    del xcoord[-difference_in_length:]
    del ycoord[-difference_in_length:]

    # """
    plt.style.use('_mpl-gallery-nogrid')
    # make data
    X = xcoord
    Y = ycoord
    U = U
    V = V

    # plot
    fig, ax = plt.subplots()

    ax.quiver(X, Y, U, V, color="C0", angles='xy',
              scale_units='xy', width=.010)

    ax.set(xlim=(0, len(xcoord) + 10), ylim=(0, len(ycoord) + 10))

    plt.show()


"""
print(f"number is {number}")
print(f"bearing length is {len(bearing_list)}")
print(f" x coords is {len(xcoord)}, y coord is  {len(ycoord)}")
print(f" coords are {coordinates}")
print(f" length difference is {difference_in_length}")
print(f" u is {len(U)}")
"""
