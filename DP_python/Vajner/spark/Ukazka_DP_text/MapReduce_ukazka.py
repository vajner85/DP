from pyspark import SparkContext

sc = SparkContext("local[*]", "PointCount")

path = 'E:\skola\DP\data_testovani\data_test_mapreduce.csv'

source = sc.textFile(path)

dataocc = source.flatMap(lambda line: line.split(";"))

datacount = dataocc.countByValue()

print(datacount)
