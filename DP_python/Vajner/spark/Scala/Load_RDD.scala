package DP.Vajner.spark.RDD

import org.apache.spark._
import org.apache.log4j._

object Load_RDD{

  def parseLine(line:String): (String, Double, Double, Double) = {
    val fields = line.split(";")
    val point = fields(0)
    val yc = fields(1).toDouble
    val xc = fields(2).toDouble
    val zc = fields(3).toDouble
    (point, yc, xc, zc)
  }

  def main(args: Array[String]): Unit = {

    // Set the log level to only print errors
    Logger.getLogger("org").setLevel(Level.ERROR)

    // Create a SparkContext using the local machine
    val sc = new SparkContext("local", "Data_load")

    // Load each line of my book into an RDD
    val path = "E:\\skola\\DP\\testovani\\data_test2.csv";
    val input = sc.textFile(path)

    //Split using regular expression
    val parsedLines = input.map(parseLine)

    //Select only first and third collumn
    //val parsedLinesRed = parsedLines.map(x=>(x._1, x._2))

    val res = parsedLines.collect()

    res.foreach(println)

  }
}
