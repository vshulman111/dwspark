/*
--	Copyright (c) 2007 - 2021 by Victor Shulman.
--	Written by Victor Shulman.  Not derived from licensed software.
--
--	Permission is granted to anyone to use this software for any
--	purpose on any computer system, and to redistribute it in any way,
--	subject to the following restrictions:
--
--	1. The author is not responsible for the consequences of use of
--		this software, no matter how awful, even if they arise
--		from defects in it.
--
--	2. The origin of this software must not be misrepresented, either
--		by explicit claim or by omission.
--
--	3. This notice must not be removed or altered.
*/
package com.dbtimes.dw.common

import com.dbtimes.dw.common.DbmsConstants._
import LogFile.{dwlogger => appLog}

import scala.util.control.Breaks._
import java.text.SimpleDateFormat
import java.text.DateFormat
import java.util.Calendar
import java.util.{Date, Properties}
import com.typesafe.config.{Config, ConfigValue}
import org.apache.commons.io.FilenameUtils
import org.apache.spark.sql.{Column, DataFrame, Dataset, Row, SparkSession}
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.functions.{col, max, udf}
import org.apache.spark.sql.types.{StringType, StructField, StructType, TimestampType}
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.storage.StorageLevel

import scala.collection.mutable
import scala.util.matching.Regex
import scala.util.chaining._
import com.dbtimes.dw.common.MiscHelper.getDateFormatted

private[dw] object DataFrameHelper {

  def readDfFromSqlServer(
      userAsOption: Option[String],
      passwordAsOption: Option[String],
      connectionUriAsOption: Option[String],
      sourceTableAsOption: Option[String],
      partitionColumnAsOption: Option[String] = None,
      numberOfPartitions: Int = 0,
      dbmsSpecificAttributes: Map[String, String] = Map[String, String](),
      resultSchema: StructType
  ): DataFrame = {

    readFromJdbcDdms(userAsOption,
      passwordAsOption,
      connectionUriAsOption,
      sourceTableAsOption,
      partitionColumnAsOption,
      numberOfPartitions,
      dbmsSpecificAttributes,
      resultSchema,
      SqlServer)

  }

  def readDfFromOracle(
      userAsOption: Option[String],
      passwordAsOption: Option[String],
      connectionUriAsOption: Option[String],
      sourceTableAsOption: Option[String],
      partitionColumnAsOption: Option[String] = None,
      numberOfPartitions: Int = 0,
      dbmsSpecificAttributes: Map[String, String] = Map[String, String](),
      resultSchema: StructType
  ): DataFrame = {

    readFromJdbcDdms(userAsOption,
      passwordAsOption,
      connectionUriAsOption,
      sourceTableAsOption,
      partitionColumnAsOption,
      numberOfPartitions,
      dbmsSpecificAttributes,
      resultSchema,
      Oracle)
  }

  def readDfFromMongoDb(
      userAsOption: Option[String],
      passwordAsOption: Option[String],
      connectionUriAsOption: Option[String],
      sourceTableAsOption: Option[String],
      partitionColumnAsOption: Option[String] = None,
      numberOfPartitions: Int = 0,
      dbmsSpecificAttributes: Map[String, String] = Map[String, String](),
      resultSchema: StructType
  ): DataFrame = {
    val spark = SparkSession.builder().getOrCreate() // this gets previously created session

    val dbmsAttributes = mutable.Map.from(dbmsSpecificAttributes)

    // if username and password are defined and connection string does not have them, inssert them into connection string
    if (userAsOption.isDefined && passwordAsOption.isDefined && !connectionUriAsOption.get.contains('@')) {
      val splitOnTwoForwardSlaches = connectionUriAsOption.get.split("//")
      dbmsAttributes("connection.uri") = splitOnTwoForwardSlaches(0) + "//" + userAsOption.get + ":" + passwordAsOption.get + "@" + splitOnTwoForwardSlaches(1)
    }
    if (sourceTableAsOption.isDefined) // For Mongo DB sourceTable will have aggregation pipeline name if defined.
      dbmsAttributes("aggregation.pipeline") = sourceTableAsOption.get

    if (!resultSchema.isEmpty) {
      dbmsAttributes("schemaHints") = resultSchema.simpleString
    }

    spark.read
      .format("mongodb")
      .options(dbmsAttributes)
      .load()
  }

  private def readFromJdbcDdms(
      userAsOption: Option[String],
      passwordAsOption: Option[String],
      connectionUriAsOption: Option[String],
      sourceTableAsOption: Option[String],
      partitionColumnAsOption: Option[String] = None,
      numberOfPartitions: Int = 0,
      dbmsSpecificAttributes: Map[String, String] = Map[String, String](),
      resultSchema: StructType,
      dbms: DbmsVal): DataFrame = {

    val spark = SparkSession.builder().getOrCreate() // this gets previously created session

    val driverClass = dbms.driverClass
    Class.forName(driverClass) // This call just make sure the class is available later one. It is not otherwise needed

    val dbmsAttributes = mutable.Map.from(dbmsSpecificAttributes)
    dbmsAttributes("url") = connectionUriAsOption.get
    dbmsAttributes("driver") = driverClass

    if (userAsOption.isDefined && passwordAsOption.isDefined) {
      dbmsAttributes("user") = userAsOption.get
      dbmsAttributes("password") = passwordAsOption.get
    }

    if (sourceTableAsOption.isDefined)
      dbmsAttributes("dbtable") = sourceTableAsOption.get

    // Action custom validator insures that missing lower or upper bounds can only be for integral data types
    if (partitionColumnAsOption.isDefined) {
      dbmsAttributes("partitionColumn") = partitionColumnAsOption.get
      dbmsAttributes("numPartitions") = numberOfPartitions.toString
    }

    if (partitionColumnAsOption.isDefined) {

      require(!resultSchema.isEmpty)
      val schemaForPartitionColumn = resultSchema(Set(partitionColumnAsOption.get))
      val partitionColumnTypeName = schemaForPartitionColumn.fields(0).dataType.typeName

      // Step 1. Determine upper and lower bounds if needed
      if (!dbmsAttributes.contains("lowerBound") || !dbmsAttributes.contains("upperBound")) {
        val dbmsAttributesForMinMax = dbmsAttributes.clone()

        // remove keys that are not applicable to finding min / max value
        dbmsAttributesForMinMax --= Set("lowerBound", "upperBound", "partitionColumn", "numPartitions")

        // Since partition column can only be defined in the schema we are guaranteed to have schema with at least one column
        dbmsAttributesForMinMax("customSchema") = schemaForPartitionColumn.toDDL

        val iterations = List("lowerBound", "upperBound")
        breakable {
          for (iteration <- iterations) {
            val baseStatement = if (iteration == "lowerBound")
              dbms.statementForMinValue
            else
              dbms.statementForMaxValue

            dbmsAttributesForMinMax("dbtable") = baseStatement
              .replace("<@PartitionColumn>", partitionColumnAsOption.get)
              .replace("<@SourceTable>", sourceTableAsOption.get)

            val minMax = spark.read.format("jdbc")
              .options(dbmsAttributesForMinMax)
              .load().head().get(0)

            if (minMax == null) {
              appLog.warn(s"""Cannot automatically set lower and upper bounds for partition column ${partitionColumnAsOption.get} as all values are NULL. Removing partitioning.""")
              dbmsAttributes --= List("partitionColumn", "numPartitions")
              break()
            }

            dbmsAttributes(iteration) = minMax.toString
          }
        }
      }


      // Step 2. Set "sessionInitStatement" for Oracle when partition column has types "timestamp" or "date" if not set
      if (dbms == Oracle && Set("timestamp", "date").contains(partitionColumnTypeName)) {
        val (formatName: String, formatValue: String) =
          if (partitionColumnTypeName == "timestamp")
            ("NLS_TIMESTAMP_FORMAT", "YYYY-MM-DD HH24:MI:SS.FF")
          else if (partitionColumnTypeName == "date")
            ("NLS_DATE_FORMAT", "YYYY-MM-DD HH24:MI:SS")
        val alterStatement = s"""ALTER SESSION SET ${formatName} = '${formatValue}'"""

        if (dbmsAttributes.contains("sessionInitStatement")) {
          val nlsPattern: Regex = s"""(?i)${formatName}\\s*=\\s*'{1,2}${formatValue.replace(".", "\\.")}'{1,2}""".r
          val errorMessage: String = s"""Loader ERROR: For partitioned read using ${partitionColumnAsOption.get} column add "$alterStatement" to existing "sessionInitStatement" field in "oracle" configuration """

          // If "sessionInitStatement" does not have expected FORMAT throw an exception
          val sessionInitStatement = dbmsAttributes("sessionInitStatement")
          if (!nlsPattern.findFirstIn(sessionInitStatement).isDefined)
            throw new RuntimeException(errorMessage)
        }
        else { // there no "sessionInitStatement" defined in configuration
          dbmsAttributes("sessionInitStatement") = alterStatement
        }
      }
    }

    if (!resultSchema.isEmpty) {
      dbmsAttributes("customSchema") = resultSchema.toDDL
    }

    spark.read.format("jdbc")
      .options(dbmsAttributes)
      .load()
  }

  /** *
   *
   * @param calendarStart
   * @param calendarEnd
   * @return data frame with calendar dates in the range from start to end inclusive
   *
   *         Sample usage:
   *         override def getCustomDatesToProcess(dfDatesToProcessBasedOnConfig: DataFrame): Option[DataFrame] = {
   *         val start =  new SimpleDateFormat("yyyy-MM-dd").parse( "2019-01-01")
   *         val calendarStart: Calendar = Calendar.getInstance()
   *         calendarStart.setTime(start)
   *         val calendarEnd: Calendar = Calendar.getInstance()  // current date
   *
   *         val dfDatesToProcess = DataFrameHelper.getCalendarDatesDataFrame( calendarStart, calendarEnd)
   *         Some(dfDatesToProcess)
   *         }
   */
  def getCalendarDatesDataFrame(calendarStart: Calendar, calendarEnd: Calendar): DataFrame = {
    val spark = SparkSession.builder().getOrCreate() // this gets previously created session
    val endDate = getDateFormatted(calendarEnd.getTime(), "yyyy-MM-dd")
    val startDate = getDateFormatted(calendarStart.getTime(), "yyyy-MM-dd")

    var dates: mutable.Seq[Row] = mutable.Seq.empty[Row]
    dates = dates :+ Row(startDate)
    if (endDate > startDate)
      do {
        calendarStart.add(Calendar.DATE, 1)
        val newDate = calendarStart.getTime()
        dates = dates :+ Row(getDateFormatted(newDate, "yyyy-MM-dd"))
        calendarStart.setTime(newDate)
      } while (endDate != getDateFormatted(calendarStart.getTime(), "yyyy-MM-dd"))

    val schema = StructType(Array(StructField("Date", StringType, true)))
    val rdd = spark.sparkContext.parallelize(dates.toVector) // convert  mutable.Seq[Row] to immutable[Seq] according to spark 4.1
    val dfDates = spark.createDataFrame(rdd, schema)
    val datesViewName = "CalendarDates" + java.util.UUID.randomUUID.toString.replace("-", "_")
    dfDates.createOrReplaceTempView(datesViewName)

    /* val sqlCalendarDates = s"""SELECT EXPLODE( SEQUENCE( TO_DATE( '2019-01-01'), TO_DATE( '2019-05-01'), INTERVAL 1 DAY ) """
    * */
    val sqlCalendarDates = s"""SELECT CAST( Date AS DATE ) AS CalendarDate FROM $datesViewName """
    val dfCalendarDates = spark.sql(sqlCalendarDates)
    dfCalendarDates
  }

  val concatColumns = udf((r: Row) => {
    val s = r.mkString("~")
    s
  })

  def compareFieldNamesOrder(schema1: StructType, schema2: StructType): Boolean = {
    val fields1 = schema1.fields.map(f => (f.name))
    val fields2 = schema2.fields.map(f => (f.name))

    fields1.sameElements(fields2)
  }

  def compareFieldNamesTypesOrder(schema1: StructType, schema2: StructType): Boolean = {
    val fields1 = schema1.fields.map(f => (f.name, f.dataType))
    val fields2 = schema2.fields.map(f => (f.name, f.dataType))

    fields1.sameElements(fields2)
  }


  /**
   * Compares new schema with base schema. What is new schema and base schema will depend on the context
   *
   * @param newSchema  - new schema
   * @param baseSchema - original or base schema
   * @return tuple with three values:
   *         - List of new columns
   *         - List of missing columns
   *         - Map of column names with type changes: column name mapped to new column type
   */
  def compareNewSchemaWithBase(newSchema: StructType, baseSchema: StructType): (List[String], List[String], Map[String, DataType]) = {
    val fieldsBase = baseSchema.fields.map(f => (f.name, f.dataType))
    val fieldsNew = newSchema.fields.map(f => (f.name, f.dataType))

    val fieldNamesBase = fieldsBase.map(_._1).toList
    val fieldNamesNew = fieldsNew.map(_._1).toList

    val addedColumns = fieldNamesNew.diff(fieldNamesBase)
    val deletedColumns = fieldNamesBase.diff(fieldNamesNew)

    val mapFieldsNew = fieldsNew.toMap
    val mapfieldsBase = fieldsBase.toMap

    val fieldsNamesWithChangedType = mapfieldsBase.keys.filter { key =>
      mapFieldsNew.get(key).exists(_ != mapfieldsBase(key))
    }

    val fieldsWithChangedType = fieldsNew.filter { case (key, _) => fieldsNamesWithChangedType.toSet.contains(key) }

    (addedColumns, deletedColumns, fieldsWithChangedType.toMap)
  }

  private def toTimestampMulti(col: Column, timestampFormats: Seq[String]): Column = {
    val attempts = timestampFormats.map(fmt => try_to_timestamp(col, lit(fmt)))
    // Last resort: Spark's own ISO-8601 cast, which returns NULL instead of failing
    // coalesce(attempts :+ col.try_cast(TimestampType): _*)  - I do not want to use try_cast
    // because it would result in NULL. I want the cast to fail so I can find a solution for bad data
    val candidates = attempts :+ col.cast(TimestampType)
    val colNew = coalesce(candidates: _*)
    colNew
  }

  private def toDateMulti(col: Column, dateFormats: Seq[String]): Column = {
    val attempts = dateFormats.map(fmt => try_to_timestamp(col, lit(fmt)).cast(DateType) )
    val candidates = attempts :+ col.cast(DateType)
    val colNew = coalesce(candidates: _*)
    colNew
  }

  def loadCsvFile( sourceFilePathOrData: Either[String, Dataset[String]], csvOptions: Map[String,String], destinationSchema: StructType ): DataFrame = {
    val spark = SparkSession.builder().getOrCreate() // this gets previously created session
    val isInferSchema = csvOptions.contains("inferSchema") && csvOptions.get("inferSchema").get.toBoolean == true

    val hasFormats: Boolean = destinationSchema.fields.exists(_.metadata.contains("formats"))
    // Replace all types with string type
    // If schema is inferred, then stringSchema will not be used to read csv file, and the defined schema will be used in the secondpass
    // to adjust data types
    // stringSchema will be the same as destinationSchema (defined in config ) if there are no formats
    val stringSchema = StructType(destinationSchema.fields.map(f =>
            if (f.metadata.contains("formats")) f.copy(dataType = StringType) else f))

    val reader = spark.read
      .options(csvOptions)
      .pipe(q => if (!isInferSchema) q.schema(stringSchema) else q) // The optional call

    val df: DataFrame = sourceFilePathOrData match {
      case Left(path)     => {
        appLog.info("** Reading .CSV file " + path)
        reader.csv(path)
      }
      case Right(dataset) => {
        appLog.info("** Reading .CSV file from in memory string")
        reader.csv(dataset)
      }
    }

    // If schema defined in addition to inferSchema, use defined schema to override data types
    df.adjustColumnTypesForColumnsWithFormats( isInferSchema, hasFormats, destinationSchema )
  }



  /**
   * df source DataFrame
   */
  implicit class DataFrameImplicits(df: DataFrame) {

    /**
     * Set nullable property of column.
     *
     * @param colName  is the column name to change
     * @param nullable is the flag to set, such that the column is either nullable or not
     */
    def setNullableStateOfColumn(colName: String)(nullable: Boolean): DataFrame = {

      // get schema
      val schema = df.schema
      // modify [[StructField] with name `colName`
      val newSchema = StructType(schema.map {
        case StructField(c, t, _, m) if c.equals(colName) => StructField(c, t, nullable = nullable, m)
        case y: StructField => y
      })
      // apply new schema
      // df.sqlContext.createDataFrame(df.rdd, newSchema) // old way
      val spark = SparkSession.builder().getOrCreate() // this gets previously created session
      spark.createDataFrame(df.rdd, newSchema)
    }

    def setNullableStateForAllColumns(nullable: Boolean): DataFrame = {
      // get schema
      val schema = df.schema

      val allNullable: Boolean = schema.fields.forall(_.nullable)
      val allNotNullable: Boolean = schema.fields.forall(!_.nullable)

      if (allNullable && nullable || allNotNullable && !nullable) {
        df
      }
      else {
        // modify [[StructField] with name `cn`
        val newSchema = StructType(schema.map {
          case StructField(c, t, _, m) => StructField(c, t, nullable = nullable, m)
        })
        // apply new schema
        // df.sqlContext.createDataFrame(df.rdd, newSchema) // old way
        val spark = SparkSession.builder().getOrCreate() // this gets previously created session
        spark.createDataFrame(df.rdd, newSchema)
      }
    }

    def setNewSchema(newSchema: StructType): DataFrame = {
      // apply new schema
      // df.sqlContext.createDataFrame(df.rdd, newSchema) // old way
      val spark = SparkSession.builder().getOrCreate() // this gets previously created session
      spark.createDataFrame(df.rdd, newSchema)
    }

    def selectInCorrectOrderCastToCorrectTypeAndMakeNullable(newSchema: StructType): DataFrame = {
      val dfSchema: StructType = df.schema
      val allNullable: Boolean = dfSchema.fields.forall(_.nullable)
      if (!compareFieldNamesTypesOrder(dfSchema, newSchema) || !allNullable) {
        val orderedAndCastedCols = newSchema.fields.map(f => {
          val dfFieldAsOption = dfSchema.find(_.name == f.name)
          require(dfFieldAsOption.isDefined)
          val dfField = dfFieldAsOption.get
          if (dfField.nullable && dfField.dataType.typeName == f.dataType.typeName)
            col(f.name)
          else if (dfField.nullable && dfField.dataType.typeName != f.dataType.typeName) {
            f.dataType match {
              case TimestampType if dfSchema(f.name).dataType == StringType && f.metadata.contains("formats") =>
                toTimestampMulti(col(f.name), f.metadata.getStringArray("formats").toSeq).as(f.name)
              case DateType if dfSchema(f.name).dataType == StringType && f.metadata.contains("formats") =>
                toDateMulti(col(f.name), f.metadata.getStringArray("formats").toSeq).as(f.name)
              case _ =>
                col(f.name).cast(f.dataType).as(f.name)
            }
          }
          else
            when(col(f.name).isNotNull, col(f.name).cast(f.dataType)).otherwise(lit(null).cast(f.dataType)).as(f.name)
        }
        )
        df.select(orderedAndCastedCols.toIndexedSeq: _*).persist(StorageLevel.MEMORY_AND_DISK)
      }
      else
        df.persist(StorageLevel.MEMORY_AND_DISK)
    }

    /**
     *
     * @param isSchemaInferredInLoadedDf
     * @param schemaHasFormats
     * @param newSchema - new schema can be complete (when the inferSchema is false)
     *                  or partial (when the inferSchema is true and some of the column types need to be corrected based on format)
     * @return
     */
    def adjustColumnTypesForColumnsWithFormats(isSchemaInferredInLoadedDf: Boolean, schemaHasFormats: Boolean, newSchema: StructType): DataFrame = {
      // If schema is defined in config file in addition to inferSchema,
      // use that schema to override data types. It is expected that the schema has "formats"
      // property to hadle unexpected formats or bad data
      if ( ( isSchemaInferredInLoadedDf || schemaHasFormats ) && newSchema.nonEmpty) {
        val dfSchema: StructType = df.schema
        //
        // Build a lookup from name in supplied schema to field
        val newSchemaByFieldName: Map[String, StructField] =
          newSchema.fields.map(f => f.name -> f).toMap
        // Map over the fields of existing dfSchema
        // and swap in the field from scenarioSchema when a name matches.
        val mergedSchema = StructType(
          dfSchema.fields.map(f => newSchemaByFieldName.getOrElse(f.name, f))
        )
        df.selectInCorrectOrderCastToCorrectTypeAndMakeNullable(mergedSchema)
      }
      else {
        df
      }
    }

  }

}
