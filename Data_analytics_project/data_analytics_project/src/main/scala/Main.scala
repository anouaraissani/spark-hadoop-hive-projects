import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{avg, col, count, date_format, expr, format_number, hour, lit, max, min, month, stddev, sum, to_timestamp, udf, unix_timestamp, when, year}

import java.time.LocalDate
import java.time.format.DateTimeFormatter


object Main {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Data Ingestion and Transformation")
      .config("spark.sql.warehouse.dir", "/warehouse")
      .config("spark.sql.hive.convertMetastoreOrc", "true")
      .enableHiveSupport()
      .getOrCreate()
    
    // Get today's date in yyyy-MM-dd format
    val currentDate = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd"))
    
    // Read recent CSV files into a DataFrame
    val mergedFiles = spark.read
      .option("mergeSchema", "true")
      .option("header",value = true)
      .csv(s"/data_analytics_project/data/$currentDate*") 
    
    // Show the DataFrame
    mergedFiles.show()
    mergedFiles.printSchema()
    println(mergedFiles.count())


    println("the size of the mergedDF is ", mergedFiles.count())

     //Print the column names
//    val columnNames = mergedFiles.columns
//    println("Column names:")
//    columnNames.foreach(println)

     //Generate the statistical summary
    val summaryDF = mergedFiles.describe()
//    summaryDF.show()

    // Data preparation

    // Define a UDF to map day numbers to day names
    val dayNumberToName = udf((dayNumber: Int) => {
      dayNumber match {
        case 1 => "Sunday"
        case 2 => "Monday"
        case 3 => "Tuesday"
        case 4 => "Wednesday"
        case 5 => "Thursday"
        case 6 => "Friday"
        case 7 => "Saturday"
        case _ => "Invalid Day"
      }
    })

    // Define a UDF to map months to seasons
    val getSeason = udf((month: Int) => month match {
      case 1 | 2 | 12 => "Winter"
      case 3 | 4 | 5 => "Spring"
      case 6 | 7 | 8 => "Summer"
      case 9 | 10 | 11 => "Fall"
      case _ => "Unknown"
    })

    // Change data type and perform transformations
    val mergedFilesType = mergedFiles
      //change the dates type (from string to date)
      .withColumn("started_at", to_timestamp(col("started_at"), "MM/dd/yyyy HH:mm"))
      .withColumn("ended_at", to_timestamp(col("ended_at"), "M/d/yyyy HH:mm"))
      //convert ride_length into seconds
      .withColumn("ride_length", unix_timestamp(col("ride_length"), "HH:mm:ss"))
      .withColumn("start_hour", hour(col("started_at")))
      .withColumn("date", date_format(col("started_at"), "yyyy-MM-dd"))
      .withColumn("month", month(col("started_at")))
      .withColumn("year", year(col("started_at")))
      .withColumn("days_of_week", dayNumberToName(col("day_of_week")))
      // Add a new column to identify weekday or weekend
      .withColumn("day_type", when(col("day_of_week").isin(1, 7), "Weekend").otherwise("Weekday"))
      // Add a "seasons" column based on the "months" column using the UDF
      .withColumn("season", getSeason(col("month")))

       mergedFilesType.show
        mergedFilesType.printSchema()
        println(mergedFilesType.count())



    // check rideable_type unique values
//    val unique_rideable_type = mergedFilesType.select("rideable_type").distinct()
//    unique_rideable_type.show

    // check member_casual unique values
//    val unique_member_casual = mergedFilesType.select("member_casual").distinct()
//    unique_member_casual.show

//    val check_ride_length = mergedFilesType.filter(col("ride_length") < 0)
//    check_ride_length.show // no ride_length < 0





    // Data analysis
    // analysis on ride_length in seconds

//    // number of members and casual users
//        val member_casual_countDF = mergedFilesType
//          .groupBy("member_casual")
//          .agg(count("member_casual").alias("count"))
//          .orderBy("member_casual")
////        member_casual_countDF.show
//
//    // number of members and casual users by season
//    val member_casual_season_countDF = mergedFilesType
//      .groupBy("member_casual","season")
//      .agg(count("member_casual").alias("count"))
//      .orderBy("member_casual", "season")
////    member_casual_season_countDF.show
//
//    // ride length statistics (count, mean, min, max)
//    val ride_length_statisticsDF = mergedFilesType.select(
//      count("ride_length").alias("count"),
//       format_number(avg("ride_length"), 2).alias("mean"),
//      min("ride_length").alias("min"),
//      max("ride_length").alias("max")
//    )
////    ride_length_statisticsDF.show
//
//    // Compare members and casual users ride length
//    val member_ride_length_statisticsDF = mergedFilesType
//      .groupBy("member_casual")
//      .agg(
//        count("ride_length").alias("count"),
//        format_number(avg("ride_length"), 2).alias("mean"),
//        min("ride_length").alias("min"),
//        max("ride_length").alias("max"),
//        expr("percentile_approx(ride_length, 0.5)").alias("median") // Calculate median using percentile_approx
//      )
////    member_ride_length_statisticsDF.show
//
//    // Compare members and casual users ride length per week days
//    val member_ride_length_statistics_by_weekdayDF = mergedFilesType
//      .groupBy("member_casual", "days_of_week")
//      .agg(
//        count("ride_length").alias("count"),
//        format_number(avg("ride_length"), 2).alias("mean"),
//        min("ride_length").alias("min"),
//        max("ride_length").alias("max"),
//        expr("percentile_approx(ride_length, 0.5)").alias("median") // Calculate median using percentile_approx
//      )
//      .orderBy("member_casual", "days_of_week")
////      member_ride_length_statistics_by_weekdayDF.show
//
//
//    // Compare members and casual users ride length per week days and weekend days
//    val member_ride_length_statistics_by_weekDF = mergedFilesType
//      .groupBy("member_casual", "day_type")
//      .agg(
//        count("ride_length").alias("count"),
//        format_number(avg("ride_length"), 2).alias("mean"),
//        min("ride_length").alias("min"),
//        max("ride_length").alias("max"),
//        expr("percentile_approx(ride_length, 0.5)").alias("median") // Calculate median using percentile_approx
//      )
//      .orderBy("member_casual", "day_type")
////    member_ride_length_statistics_by_weekDF.show
//
//    // Compare members and casual users ride length per month
//    val member_ride_length_statistics_by_monthDF = mergedFilesType
//      .groupBy("member_casual", "month")
//      .agg(
//        count("ride_length").alias("count"),
//        format_number(avg("ride_length"), 2).alias("mean"),
//        min("ride_length").alias("min"),
//        max("ride_length").alias("max"),
//        expr("percentile_approx(ride_length, 0.5)").alias("median") // Calculate median using percentile_approx
//      )
//      .orderBy("member_casual", "month")
////    member_ride_length_statistics_by_monthDF.show
//
//    // Compare members and casual users ride length per day type and start hour
//    val member_ride_length_statistics_by_hourDF = mergedFilesType
//      .groupBy("member_casual","day_type", "start_hour")
//      .agg(
//        count("ride_length").alias("count"),
//        format_number(avg("ride_length"), 2).alias("mean"),
//        min("ride_length").alias("min"),
//        max("ride_length").alias("max"),
//        expr("percentile_approx(ride_length, 0.5)").alias("median") // Calculate median using percentile_approx
//      )
//      .orderBy("member_casual","day_type", "start_hour")
////    member_ride_length_statistics_by_hourDF.show(member_ride_length_statistics_by_hourDF.count().toInt, false)
//
//
//    // Compare members and casual users ride length per month and start hour
//    val member_ride_length_statistics_by_month_hourDF = mergedFilesType
//      .groupBy("member_casual","month", "start_hour")
//      .agg(
//        count("ride_length").alias("count"),
//        format_number(avg("ride_length"), 2).alias("mean"),
//        min("ride_length").alias("min"),
//        max("ride_length").alias("max"),
//        expr("percentile_approx(ride_length, 0.5)").alias("median") // Calculate median using percentile_approx
//      )
//      .orderBy("member_casual","month", "start_hour")
////    member_ride_length_statistics_by_month_hourDF.show
//
//    // Compare members and casual users ride length per ride type
//    val member_ride_length_statistics_by_rideDF = mergedFilesType
//      .groupBy("member_casual","rideable_type", "start_hour")
//      .agg(
//        count("ride_length").alias("count"),
//        format_number(avg("ride_length"), 2).alias("mean"),
//        min("ride_length").alias("min"),
//        max("ride_length").alias("max"),
//        expr("percentile_approx(ride_length, 0.5)").alias("median") // Calculate median using percentile_approx
//      )
//      .orderBy("member_casual","rideable_type", "start_hour")
////    member_ride_length_statistics_by_rideDF.show
//
//
//
//    // create hive tables
//    spark.catalog.setCurrentDatabase("data_analytics_project")
//
//    member_casual_countDF.write
//      .format("orc")
//      .mode("append")
//      .saveAsTable("member_casual_count")
//
//    member_casual_season_countDF.write
//      .format("orc")
//      .mode("append")
//      .saveAsTable("member_casual_season_count")
//
//    ride_length_statisticsDF.write
//      .format("orc")
//      .mode("append")
//      .saveAsTable("ride_length_statistics")
//
//    member_ride_length_statisticsDF.write
//      .format("orc")
//      .mode("append")
//      .saveAsTable("member_ride_length_statistics")
//
//    member_ride_length_statistics_by_weekdayDF.write
//      .format("orc")
//      .mode("append")
//      .saveAsTable("member_ride_length_by_weekday")
//
//    member_ride_length_statistics_by_weekDF.write
//      .format("orc")
//      .mode("append")
//      .saveAsTable("member_ride_length_by_week")
//
//    member_ride_length_statistics_by_monthDF.write
//      .format("orc")
//      .mode("append")
//      .saveAsTable("member_ride_length_by_month")
//
//    member_ride_length_statistics_by_rideDF.write
//      .format("orc")
//      .mode("append")
//      .saveAsTable("member_ride_length_statistics_by_ride")
//
//    member_ride_length_statistics_by_hourDF.write
//      .format("orc")
//      .mode("append")
//      .saveAsTable("member_ride_length_by_hour")
//
//    member_ride_length_statistics_by_month_hourDF.write
//      .format("orc")
//      .mode("append")
//      .saveAsTable("member_ride_length_by_month_hour")
//
//    // Stop the Spark session
//    spark.stop()
  }
}