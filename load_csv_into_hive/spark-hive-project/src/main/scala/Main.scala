import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.{DateType, DoubleType, IntegerType, StringType, StructField, StructType}

object Main {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Save to Hive Table")
      .config("spark.sql.hive.convertMetastoreOrc", "true")
      .enableHiveSupport()
      .getOrCreate()

    //define the df schema
    val schema = StructType(
      Array(
        StructField("transaction_id", IntegerType, nullable = true),
        StructField("product_id", IntegerType, nullable = true),
        StructField("customer_id", IntegerType, nullable = true),
        StructField("transaction_date", DateType, nullable = true),
        StructField("amount", DoubleType, nullable = true),
        StructField("region", StringType, nullable = true)
        // Add more StructFields as needed for other columns
      )
    )


//    val schema = StructType(
//      Array(
//        StructField("product_id", IntegerType, nullable = true),
//        StructField("category_name", StringType, nullable = true),
//
//      )
//    )



    val df = spark.read
      .option("header", value = true)
      .schema(schema)
      .csv("/data/sales_data_csv_new.csv")

    //Show the DataFrame
    df.show()

    //Show the schema of the DataFrame
    df.printSchema()

    // Save DataFrame df to a new table in Hive
    spark.catalog.setCurrentDatabase("test")
//    val writedf = spark.sql("Create table sales_table (\"transaction_id\", IntegerType, nullable = true),\n        StructField(\"product_id\", IntegerType, nullable = true),\n        StructField(\"customer_id\", IntegerType, nullable = true),\n        StructField(\"transaction_date\", DateType, nullable = true),\n        StructField(\"amount\", DoubleType, nullable = true),\n        StructField(\"region\", String)")
    df.write
      .format("orc")
      .mode("overwrite")
      .saveAsTable("sales_table")

    spark.stop()
  }
}