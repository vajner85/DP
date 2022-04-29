package DP.Vajner.spark.DataFrame


import org.apache.spark.sql._
import org.apache.log4j._

object Load_DataFrame {

  case class Coords ( point:String, yc:Double, xc:Double, zc: Double)

  def mapper(line:String): Coords = {
    val fields = line.split(';')

    val coords:Coords = Coords(fields(0), fields(1).toDouble, fields(2).toDouble, fields(3).toDouble)

    coords
  }

  /** Our main function where the action happens */
  def main(args: Array[String]) {

    // Set the log level to only print errors
    Logger.getLogger("org").setLevel(Level.ERROR)

    // Use new SparkSession interface in Spark 2.0
    val spark = SparkSession
      .builder
      .appName("LoadSparkSQL")
      .master("local[*]")
      .config("spark.sql.warehouse.dir", "file:///C:/temp") // Necessary to work around a Windows bug in Spark 2.0.0; omit if you're not on Windows.
      .getOrCreate()

    // Convert our csv file to a DataSet, using our Person case
    // class to infer the schema.
    import spark.implicits._
    val path = "E:\\skola\\DP\\testovani\\data_test2.csv";
    val lines = spark.sparkContext.textFile(path)
    val coords = lines.map(mapper).toDS().cache()

    // There are lots of other ways to make a DataFrame.
    // For example, spark.read.json("json file path")
    // or sqlContext.table("Hive table name")

    println("Here is our inferred schema:")
    coords.printSchema()

    println("Let's select the name of point:")
    coords.select("point").show()

    println("This is our data")
    coords.select("point", "yc", "xc", "zc").show()

    //val x = coords.select("xc").show()
    //val y = coords.select("yc").show()


    println("Move data 10m away in x coord:")
    coords.select(coords("point"), coords("xc") + 10).show()

    spark.stop()
  }
}
