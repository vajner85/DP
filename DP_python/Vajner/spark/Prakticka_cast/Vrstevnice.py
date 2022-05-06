import matplotlib.pyplot as plt
import numpy as np
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *
import sys

sc = SparkSession.builder \
    .master("local[*]") \
    .appName("Transformace_souradnic") \
    .getOrCreate()

path = 'E:\skola\DP\DP\koty.txt'

coords = sc.read.csv(path, sep=' ', header=True)
coords.printSchema()

coords = coords\
    .withColumn("X", col("X").cast(DoubleType()))\
    .withColumn("Y", col("Y").cast(DoubleType()))\
    .withColumn("Z", col("Z").cast(DoubleType()))

plt.style.use('_mpl-gallery-nogrid')

# make data:
x = coords.X
y = coords.Y
z = coords.Y

sys.setrecursionlimit(150000000)

levels = np.linspace(min(z), max(z), 20)

# plot:
fig, ax = plt.subplots()

ax.plot(x, y, 'o', markersize=2, color='lightgrey')
ax.tricontour(x, y, z, levels=levels)

ax.set(xlim=(min(x),max(x)), ylim=(min(y), max(y)))

plt.show()