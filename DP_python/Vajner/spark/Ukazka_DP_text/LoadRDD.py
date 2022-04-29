from pyspark import SparkContext, SparkConf
from pyspark.sql import SparkSession

if __name__ == "__main__":
    conf = SparkConf().setAppName("LoaderRDD").setMaster("local[*]")
    sc = SparkContext(conf=conf)

    ssc = SparkSession;

    lines = sc.textFile("E:\skola\DP\data_testovani/data_test.txt")

    words = lines.flatMap(lambda line: line.split(" "))

    attributes = words.collect()
    print(attributes)
