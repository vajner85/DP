import matplotlib.pyplot as plt
import numpy as np
import pyspark
from pyspark.sql.types import *
from pyspark.sql.functions import *


def contour(coords: pyspark.sql.DataFrame, x_coord_name: str, y_coord_name: str, z_coord_name: str, levels: int):
    """
    Creates  contour lines based on given DataFrame containing x,y,z coordinates
    Library MatPlotLib is used to create contours
    """

    coords = coords \
        .withColumn("X", col(x_coord_name).cast(DoubleType())) \
        .withColumn("Y", col(y_coord_name).cast(DoubleType())) \
        .withColumn("Z", col(z_coord_name).cast(DoubleType()))

    x_list = coords.select('X').rdd.flatMap(lambda x: x).collect()
    y_list = coords.select('Y').rdd.flatMap(lambda x: x).collect()
    z_list = coords.select('Z').rdd.flatMap(lambda x: x).collect()

    plt.style.use('_mpl-gallery-nogrid')

    # make data:
    X = x_list
    Y = y_list
    Z = z_list

    levels = np.linspace(np.min(Z), np.max(Z), levels)

    # plot:
    fig, ax = plt.subplots()

    ax.plot(X, Y, 'o', markersize=2, color='lightgrey')
    ax.tricontourf(X, Y, Z, levels=levels)

    ax.set(xlim=(0, np.max(X) + 100), ylim=(0, np.max(Y) + 100))

    plt.show()
