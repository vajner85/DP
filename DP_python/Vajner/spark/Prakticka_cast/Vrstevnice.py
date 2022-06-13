import matplotlib.pyplot as plt
import numpy as np
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *

sc = SparkSession.builder \
    .master("local[*]") \
    .appName("Transformace_souradnic") \
    .getOrCreate()

path = 'E:\skola\DP\DP\koty.txt'

coords = sc.read.csv(path, sep=' ', header=True)
coords.printSchema()

coords = coords \
    .withColumn("X", col("X").cast(DoubleType())) \
    .withColumn("Y", col("Y").cast(DoubleType())) \
    .withColumn("Z", col("Z").cast(DoubleType()))

#transforming DF columns to lists
x_list = coords.select('X').rdd.flatMap(lambda x: x).collect()
y_list = coords.select('Y').rdd.flatMap(lambda x: x).collect()
z_list = coords.select('Z').rdd.flatMap(lambda x: x).collect()


plt.style.use('_mpl-gallery-nogrid')

# make data:
X = x_list
Y = y_list
Z = z_list

levels = np.linspace(np.min(Z), np.max(Z), 50)

# plot:
fig, ax = plt.subplots()

ax.plot(X, Y, 'o', markersize=2, color='lightgrey')
ax.tricontourf(X, Y, Z, levels=levels)

ax.set(xlim=(0, np.max(X)+100), ylim=(0, np.max(Y)+100))

plt.show()





