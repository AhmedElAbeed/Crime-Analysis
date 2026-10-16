import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import java.time.LocalDate
import java.time.format.DateTimeFormatter

val spark = SparkSession.builder
  .appName("Preprocess Datasets")
  .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
  .getOrCreate()

// =======================
// 1. GLOBAL COMMODITIES
// =======================

val gdcp_df = spark.read.format("csv")
  .option("inferSchema", "true")
  .option("header", "true")
  .load("/opt/spark/dataset/raw/global-daily-commodity-prices-dataset.csv")

val processed_gdcp_df =
  gdcp_df
    .withColumnRenamed("Date", "date")
    .withColumnRenamed("Wheat", "wheat_avg_price_per_pound")
    .withColumnRenamed("Coffee", "coffee_avg_price_per_pound")
    .withColumnRenamed("Corn", "corn_avg_price_per_pound")
    .withColumn("date", to_date(col("date"), "MM/dd/yyyy"))
    .na.drop()

// =======================
// 2. U.S. CATACLYSMS
// =======================

// UDF: expand dates from start to end (define DateTimeFormatter inside UDF)
val expandDates = udf((start: String, end: String) => {
  try {
    val dateFormatter = DateTimeFormatter.ofPattern("yyyyMMdd")
    val s = LocalDate.parse(start, dateFormatter)
    val e = LocalDate.parse(end, dateFormatter)
    Iterator.iterate(s)(_.plusDays(1)).takeWhile(!_.isAfter(e)).map(_.toString).toSeq
  } catch {
    case _: Throwable => Seq.empty[String]
  }
})

val usc_df = spark.read.format("csv")
  .option("inferSchema", "true")
  .option("header", "true")
  .load("/opt/spark/dataset/raw/us-significant-cataclysms-dataset.csv")

val processed_usc_df =
  usc_df
    .drop("Total CPI-Adjusted Cost (Millions of Dollars)", "Deaths")
    .withColumnRenamed("Name", "cataclysm_description")
    .withColumnRenamed("Disaster", "cataclysm_type")
    .withColumnRenamed("Begin Date", "date_begin")
    .withColumnRenamed("End Date", "date_end")
    .withColumn("dates", expandDates(col("date_begin"), col("date_end")))
    .withColumn("date", explode(col("dates")))
    .drop("dates", "date_begin", "date_end")
    .withColumn("date", to_date(col("date")))
    .groupBy("date")
    .agg(
      concat_ws(";", sort_array(collect_set(col("cataclysm_type")))).as("cataclysm_types"),
      concat_ws(";", sort_array(collect_set(col("cataclysm_description")))).as("cataclysm_descriptions"),
      count("*").as("cataclysm_total_count")
    )

// =======================
// 3. U.S. CRIMES
// =======================

val udc_df = spark.read.format("csv")
  .option("inferSchema", "true")
  .option("header", "true")
  .load("/opt/spark/dataset/raw/us-daily-crimes-dataset.csv")

val processed_udc_df =
  udc_df
    .drop("agency_name", "division_name", "population_group", "offender_race", "location_name", "victim_types")
    .withColumnRenamed("incident_date", "date")
    .withColumnRenamed("state_name", "crime_state_name")
    .withColumnRenamed("offense_name", "crime_type")
    .withColumnRenamed("offender_count", "crime_offender_count")
    .withColumnRenamed("victim_count", "crime_victim_count")
    .withColumnRenamed("bias_desc", "crime_victim_group")
    .withColumn("crime_victim_count", col("crime_victim_count").cast(IntegerType))
    .withColumn("date", to_date(col("date"), "dd-MMM-yy"))
    .groupBy("date")
    .agg(
      concat_ws(";", sort_array(collect_set(col("crime_state_name")))).as("crime_state_names"),
      count("*").as("crime_total_count"),
      sum("crime_offender_count").as("crime_total_offender_count"),
      concat_ws(";", sort_array(collect_set(col("crime_type")))).as("crime_types"),
      sum("crime_victim_count").as("crime_total_victim_count"),
      concat_ws(";", sort_array(collect_set(col("crime_victim_group")))).as("crime_victim_groups")
    )

// =======================
// 4. JOIN ALL DATA
// =======================

val final_df =
  processed_gdcp_df
    .join(processed_usc_df, Seq("date"), "left")
    .join(processed_udc_df, Seq("date"), "left")
    .filter(col("date").between("1975-01-01", "2019-12-31"))

// =======================
// 5. SAVE CSV
// =======================

final_df.coalesce(1)
  .write
  .format("csv")
  .option("header", "true")
  .mode("overwrite")       // <-- add this line
  .save("/opt/spark/dataset/processed")

spark.stop()
