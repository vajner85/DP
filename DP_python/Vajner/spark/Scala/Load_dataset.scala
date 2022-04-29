package DP.Vajner.spark.DataSet

import org.apache.log4j.{Level, Logger}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.{DoubleType, StringType, StructType}

object Load_dataset {

  case class Customer(point: String, yc: Double, xc: Double, zc: Double)

  def main(args: Array[String]): Unit = {

    // Set the log level to only print errors
    Logger.getLogger("org").setLevel(Level.ERROR)

    val spark = SparkSession
      .builder()
      .appName("Data_load")
      .master("local[*]")
      .getOrCreate()

    val pointSchema = new StructType()
      .add("point", StringType, nullable = true)
      .add("yc", DoubleType, nullable = true)
      .add("xc", DoubleType, nullable = true)
      .add("zc", DoubleType, nullable = true)

    import spark.implicits._
    val pointSet = spark.read
      .schema(pointSchema)
      .option("sep", ";")
      .csv("E:\\skola\\DP\\testovani\\data_test2.csv")
      .as[Customer]

    val data = pointSet.select("point", "xc", "yc", "zc")
    //val dataF = data.groupBy("customer").agg(round(sum("cashVal"), scale = 2).alias("totalSpent"))
    //val dataS = dataF.sort("totalSpent")

    val res = data.collect()

    for (result <- res) {
      val point = result(0)
      val y = result(1)
      val x = result(2)
      val z = result(3)

      println(s"Bod:$point ma souradnice Y: $y X: $x Z: $z")
    }
  }
}
