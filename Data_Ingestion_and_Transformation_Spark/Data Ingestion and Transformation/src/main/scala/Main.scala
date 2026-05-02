import org.apache.spark.sql.Row.empty.schema
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{col, current_timestamp, date_format, regexp_replace, to_date}
import org.apache.spark.sql.types.{ DoubleType, StringType, StructField, StructType}

object Main {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Data Ingestion and Transformation")
      .config("spark.sql.warehouse.dir", "/warehouse")
      .config("spark.sql.hive.convertMetastoreOrc", "true")
      .enableHiveSupport()
      .getOrCreate()

    // Define the schema for the empty DataFrame
    val schema = StructType(
      List(
        StructField("Row ID", StringType, nullable = true),
        StructField("Order ID", StringType, nullable = true),
        StructField("Order Date", StringType, nullable = true),
        StructField("Ship Date", StringType, nullable = true),
        StructField("Ship Mode", StringType, nullable = true),
        StructField("Customer ID", StringType, nullable = true),
        StructField("Customer Name", StringType, nullable = true),
        StructField("Segment", StringType, nullable = true),
        StructField("Country", StringType, nullable = true),
        StructField("City", StringType, nullable = true),
        StructField("State", StringType, nullable = true),

        StructField("Postal Code", StringType, nullable = true),
        StructField("Region", StringType, nullable = true),
        StructField("Product ID", StringType, nullable = true),
        StructField("Category", StringType, nullable = true),
        StructField("Sub-Category", StringType, nullable = true),
        StructField("Product Name", StringType, nullable = true),
        StructField("Sales", StringType, nullable = true),
        StructField("Quantity", StringType, nullable = true),
        StructField("Discount", StringType, nullable = true),
        StructField("Profit", StringType, nullable = true)
        // Add more fields as needed
      )
    )

    // Define empty orders dataframe
    var ordrs_df: DataFrame = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema)

    try {
      // Read Orders.csv
      ordrs_df = spark.read
        .option("sep", ";")
        .option("header", value = true)
        .option("inferSchema", "true")
        .csv("/ingest_trans_task/Orders.csv")

    } catch {
      case e: org.apache.spark.sql.AnalysisException =>
        println("Error reading CSV file: " + e.getMessage)
      case e: Exception =>
        println("An unexpected error occurred: " + e.getMessage)
    }
    // Read People.csv
//    val people_df = spark.read
//      .option("sep", ";")
//      .option("header", value = true)
//      .option("inferSchema", "true")
//      .csv("/ingest_trans_task/People.csv")

    //define the returns dataFrame schema
    val returns_schema = StructType(Array(
      StructField("returned", StringType, nullable = true),
      StructField("order_id", StringType, nullable = true),
      )
    )

    // Define empty returns dataframe
    var returns_df: DataFrame = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], returns_schema)

    try{
      // Read Returns.csv
      returns_df = spark.read
        .option("sep", ";")
        .option("header", value = true)
        .option("inferSchema", "true")
        .schema(returns_schema)
        .csv("/ingest_trans_task/Returns.csv")
//      returns_df.show
//      returns_df.printSchema()
    } catch {
      case e: org.apache.spark.sql.AnalysisException =>
        println("Error reading CSV file: " + e.getMessage)
      case e: Exception =>
        println("An unexpected error occurred: " + e.getMessage)
    }

    // Change data type and perform transformations
    val ordersdt_df = ordrs_df
      .withColumn("Order Date", to_date(col("Order Date"), "d/M/yyyy"))
      .withColumn("Ship Date", to_date(col("Ship Date"), "d/M/yyyy"))
      .withColumn("sales", regexp_replace(col("sales"), ",", ".").cast(DoubleType))
      .withColumn("discount", regexp_replace(col("discount"), ",", ".").cast(DoubleType))
      .withColumn("profit", regexp_replace(col("profit"), ",", ".").cast(DoubleType))


    // Change column names to default names (remove the header)
    val currentColumns = ordersdt_df.columns
    val defaultColumnNames = currentColumns.indices.map(idx => s"col${idx + 1}")
    val orders_df = ordersdt_df.toDF(defaultColumnNames: _*)

    //      ordersdt_df.show
    // Show data and schema
    //      orders_df.show()
    //      orders_df.printSchema()
    //
    //      returns_df.show()
    //      returns_df.printSchema()
    //
    //      people_df.show()
    //      people_df.printSchema()

    // Create lookup tables
    val customer_lookup = orders_df.select(
      orders_df("col6").alias("customer_id"),
      orders_df("col7").alias("customer_name"),
      orders_df("col9").alias("country"),
      orders_df("col10").alias("city"),
      orders_df("col11").alias("state")
    ).distinct() // Remove duplicate rows if any

    val category_lookup = orders_df.select(
      orders_df("col15").alias("category"),
      orders_df("col16").alias("sub_category"),
    ).distinct()

    val product_lookup = orders_df.select(
      orders_df("col14").alias("product_id"),
      orders_df("col17").alias("product_name"),
    ).distinct()

    // last table
    val order_lookup = orders_df.select(
      orders_df("col2").alias("order_id"),
      orders_df("col3").alias("order_date"),
      orders_df("col4").alias("ship_date"),
      orders_df("col5").alias("ship_mode"),
      orders_df("col6").alias("customer_id"),
      orders_df("col14").alias("product_id"),
      orders_df("col15").alias("category_id"),
      orders_df("col18").alias("sales"),
      orders_df("col19").alias("quantity"),
      orders_df("col20").alias("discount"),
      orders_df("col21").alias("profit"),
    )

    //      order_lookup.show

    // Join the two DataFrames on the product_id column
    val joinedDF = order_lookup.join(returns_df, order_lookup("order_id") === returns_df("order_id"), "inner")


    // Select specific columns from the joined DataFrame
    val selectedDF = joinedDF.select(order_lookup("order_id"), order_lookup("order_date"), order_lookup("ship_date"), order_lookup("ship_mode"), order_lookup("customer_id"), order_lookup("product_id"), order_lookup("category_id"), order_lookup("sales"), order_lookup("quantity"), order_lookup("discount"), order_lookup("profit"), returns_df("returned"))
    selectedDF.show

    val orders_lookup_with_date = selectedDF.withColumn(
      "insertion_date",
      date_format(current_timestamp(), "yyyy-MM-dd-HH:mm:ss")
    )
//    orders_lookup_with_date

    // Write customer_lookup table to Hive
    spark.catalog.setCurrentDatabase("test")
          customer_lookup.write
            .mode("overwrite") // Overwrite if the table already exists
            .format("orc")
            .saveAsTable("customer_lookup")

          category_lookup.write
            .mode("overwrite") // Overwrite if the table already exists
            .format("orc")
            .saveAsTable("category_lookup")

          product_lookup.write
            .mode("overwrite") // Overwrite if the table already exists
            .format("orc")
            .saveAsTable("product_lookup")

    orders_lookup_with_date.write
      .mode("overwrite") // Overwrite if the table already exists
      .format("orc")
      .saveAsTable("orders_lookup")


    spark.stop()

  }
}