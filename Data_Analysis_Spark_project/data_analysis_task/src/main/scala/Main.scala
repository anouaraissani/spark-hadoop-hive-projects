import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{coalesce, col, desc, rank, sum}
import org.apache.spark.sql.types.{DateType, DoubleType, IntegerType, StringType, StructField, StructType}

object Main {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("GET FROM Hive Table")
      .config("spark.sql.warehouse.dir", "/warehouse")
      .config("spark.sql.hive.convertMetastoreOrc", "true")
      .enableHiveSupport()
      .getOrCreate()


    //define the df schema
    val salesschema = StructType(Array(
        StructField("transaction_id", IntegerType, nullable = true),
        StructField("product_id", IntegerType, nullable = true),
        StructField("customer_id", IntegerType, nullable = true),
        StructField("transaction_date", DateType, nullable = true),
        StructField("amount", DoubleType, nullable = true),
        StructField("region", StringType, nullable = true)
      )
    )

    val categoryschema = StructType(Array(
        StructField("product_id", IntegerType, nullable = true),
        StructField("category_name", StringType, nullable = true)
      )
    )

    // Read the Hive table into a DataFrame with the defined schema
    spark.catalog.setCurrentDatabase("test")
    // Execute SQL query
    val df = spark.sql("select * from sales_table")

    // Create DataFrame with schema
//    val df = spark.createDataFrame(dfWithoutSchema.rdd, salesschema)



    //Show the schema of the DataFrame
//    df.printSchema()


    val productCategories = spark.sql("select * from product_categories")
//    val productCategories = spark.createDataFrame(pc.rdd, categoryschema)

    //Show the schema of the DataFrame
//    df.printSchema()
    // Show the DataFrame

//    df.show()



    // Calculate total sales amount for each region
    val salesByRegion = df
    .filter("transaction_date >= date'2024-01-01'")
      .filter("transaction_date <= date'2024-03-31'")
    .groupBy("region")
      .agg(sum("amount").alias("total_sales_amount"))
      .orderBy(desc("total_sales_amount"))

    // Show the total sales amount for each region
    salesByRegion.show()



    //Top-selling product category within each region
    val salesRegionProduct = df
      .filter("transaction_date >= date'2024-01-01'")
      .filter("transaction_date <= date'2024-03-31'")
      .groupBy("region", "product_id")
      .agg(sum("amount").alias("top_sales_amount"))
      .orderBy("region","product_id")

//    salesRegionProduct.show()

    val windowSpec = Window.partitionBy("region").orderBy(col("top_sales_amount").desc)

    val topSalesRegionProduct = salesRegionProduct
      .withColumn("rank", rank().over(windowSpec))
      .filter("rank = 1")  // Filter only the rows with rank 1, which have the maximum total_sales_amount for each region
      .select("region", "product_id", "top_sales_amount")
      .orderBy("region")

    //show Top-selling product category within each region
//    topSalesRegionProduct.show()



    // Join the two DataFrames on the product_id column
    val joinedDF = topSalesRegionProduct.join(salesByRegion, topSalesRegionProduct("region") === salesByRegion("region"), "inner")
      .join(productCategories, topSalesRegionProduct("product_id") === productCategories("product_id"), "inner")

    // Select specific columns from the joined DataFrame
    val selectedDF = joinedDF.select(topSalesRegionProduct("region"), salesByRegion("total_sales_amount"), productCategories("category_name").alias("top_selling_product_category"))

    selectedDF.show()

    selectedDF.printSchema()

    selectedDF.write
      .format("orc")
      //.insertInto("sales_by_region_category")
      .mode("append")
      .saveAsTable("sales_by_region_category")

    // Stop the Spark session
    spark.stop()

  }
}