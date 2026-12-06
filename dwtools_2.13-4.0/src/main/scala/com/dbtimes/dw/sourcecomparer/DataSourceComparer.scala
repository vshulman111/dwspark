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
package com.dbtimes.dw.sourcecomparer

import com.dbtimes.dw.common.LogFile
import com.typesafe.config.ConfigValue
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import com.typesafe.config.{Config, ConfigFactory, ConfigObject, ConfigValueType}
import java.text.SimpleDateFormat
import java.util.Calendar

import scala.jdk.CollectionConverters._
import scala.collection.mutable

import LogFile.{dwlogger => comparerLog}
import com.dbtimes.dw.common.DataFrameHelper.concatColumns
import org.apache.spark.sql.functions.struct
import org.apache.spark.sql.types.StringType
import org.apache.spark.storage.StorageLevel
import org.slf4j.Logger

import com.dbtimes.dw.common._

object DataSourceComparer {

  def validateConfig(appConfig: Config): Unit = {

    val schemaBaseFileName = "sourcecomparer-config-schema"
    var errors: mutable.Seq[String] = mutable.Seq.empty[String]

    // Validate schema in three steps:
    // Step 1. Validate schema version of configuration file
    // Step 2. Load schema of correct version and validate configuration against that version
    // Step 3. Validate schema in the code for components not supported by generic  schema validation
    //    - unique names of actions

    // Do Steps 1 and 2
    val errorsAndwarnings = MiscHelper.validateConfig(appConfig, schemaBaseFileName)

    errors ++= errorsAndwarnings._1
    val warnings = errorsAndwarnings._2

    // Step 3. Validate schema in the code for components not supported by generic  schema validation
    //          Step 3 depends on schema being validated in steps 1 and 2 because it assumes that path "sourceCompare.compareScenarios" exists and each scenario has a name
    if (errors.isEmpty) {
      val compareScenarioConfigs: List[ConfigValue] = appConfig.getList("sourceCompare.compareScenarios").asScala.toList

      // Check: make sure all scenario names are unique
      val scenarioNames: List[String] = compareScenarioConfigs map { case scenarioConfig: ConfigValue => {
        val scenario = new ScenarioConfig(scenarioConfig);
        scenario.getName;
      }
      }
      val duplicateNames = scenarioNames.groupBy(identity)
        .collect { case (x, ys) if ys.size > 1 => x }
      if (!duplicateNames.isEmpty) {
        errors = errors :+ s"""The following scenario names are duplicates: ${duplicateNames.mkString("'", "', '", "'")}. All scenario names must be unique."""
      }

      // Check: loop through all compare scenarios and perform the validation
      val allCustomErrors = compareScenarioConfigs.map(scenario => new ScenarioConfig(scenario).validate);
      errors ++= allCustomErrors.flatten
    }


    val errorMessage = if (errors.nonEmpty) {
      errors.mkString("Comparer Configuration ERROR(s)\n *", "\n *", "")
    }
    else
      ""
    val warningMessage = if (warnings.nonEmpty) {
      warnings.mkString(s"""${if (errorMessage.nonEmpty) "\n" else ""}Comparer Configuration WARNINGS(s)\n *""", "\n *", "")
    }
    else
      ""

    if (errors.nonEmpty) {
      throw new RuntimeException(errorMessage + warningMessage)
    }
    else if (warnings.nonEmpty) {
      comparerLog.warn(warningMessage)
    }
  }

  def compare(appConfig: Config): Unit = {

    DataSourceComparer.validateConfig(appConfig: Config)

    val spark = SparkSession.builder().getOrCreate() // this gets previously created session
    val appName = try {
      spark.sparkContext.appName
    }
    catch {
      case e: Exception => ""
    }

    comparerLog.info("---- Starting application " + appName)

    // loop through all compare scenarios and perform the comparisons
    val compareScenarioConfigs: List[ConfigValue] = appConfig.getList("sourceCompare.compareScenarios").asScala.toList
    compareScenarioConfigs.foreach(processCompareScenario)

    comparerLog.info("---- Completed application " + appName)
  }

  private def processCompareScenario(compareScenarioConfig: ConfigValue): Unit = {
    val scenario = new ScenarioConfig(compareScenarioConfig)
    comparerLog.info("---- Processing scenario: " + scenario.getName)
    if (!scenario.getIsActive) {
      comparerLog.info("Skipping processing - the compare scenario is inactive")
    }
    else { // active compare scenario - process it
      val dfLeft = ScenarioSourceLoaderFactory.getScenarioSourceLoader(scenario, true).loadSource()
      val dfRight = ScenarioSourceLoaderFactory.getScenarioSourceLoader(scenario, false).loadSource()
      val dfDifferences = compareSources(scenario, dfLeft, dfRight)
      val resultFileName = saveDifferences(scenario, dfDifferences)
      val headerRowLenth = getHeaderRowLenth(scenario)
      if (!FileHelper.isDirectoryOrFileExists(resultFileName) || FileHelper.isFileExistsAndSmallerThanSize(resultFileName, headerRowLenth + 1))
        comparerLog.info(s"-- DIFFERENCES NOT FOUND for scenario '${scenario.getName}'")
      else
        comparerLog.info(s"-- DIFFERENCES FOUND for scenario '${scenario.getName}'. The compare result saved to file '$resultFileName'")
    }
  }

  private def compareSources(scenario: ScenarioConfig, dfLeft: DataFrame, dfRight: DataFrame): DataFrame = {
    // Add concatenated unique key to each source
    val dfLeftWithUniqueKey = addUniqueColumnToSource(scenario, dfLeft)
    val dfRightWithUniqueKey = addUniqueColumnToSource(scenario, dfRight)

    val leftWithUniqueKeyViewName = "LeftWithUniqueKey_" + java.util.UUID.randomUUID.toString.replace("-", "_")
    val rightWithUniqueKeyViewName = "RightWithUniqueKey_" + java.util.UUID.randomUUID.toString.replace("-", "_")
    dfLeftWithUniqueKey.createOrReplaceTempView(leftWithUniqueKeyViewName)
    dfRightWithUniqueKey.createOrReplaceTempView(rightWithUniqueKeyViewName)

    // Determine keys that are in one source only
    val diffsInLeftOnly = getDiffsForInFirstSourcesOnly(scenario, leftWithUniqueKeyViewName, rightWithUniqueKeyViewName, scenario.getLabel(true), scenario.getLabel(false))
    val diffsInRightOnly = getDiffsForInFirstSourcesOnly(scenario, rightWithUniqueKeyViewName, leftWithUniqueKeyViewName, scenario.getLabel(false), scenario.getLabel(true))

    // Go through all Not Key columns and compare
    val nonUniqueKeys = scenario.getColumnsToCompare(dfLeft.columns.toList)
    val nonUniqueKeysRightSource = scenario.getColumnsToCompare(dfRight.columns.toList)

    if (!nonUniqueKeys.isEmpty) {
      nonUniqueKeys.foreach(nonUniqueKey => {
        val columnTypeLeft = dfLeftWithUniqueKey.schema(nonUniqueKey).dataType.typeName;
        val columnTypeRight = dfRightWithUniqueKey.schema(nonUniqueKey).dataType.typeName;

        if (columnTypeLeft == columnTypeRight) {
          comparerLog.info(s"The data type of $nonUniqueKey is ${dfLeftWithUniqueKey.schema(nonUniqueKey).dataType.typeName}")
        }
        else {
          // Type of the left source is different from the type on the right
          comparerLog.info(s"The data type of $nonUniqueKey in the left source is ${columnTypeLeft}, and the type in the right source is ${columnTypeRight}")
          comparerLog.info(s"WARNING! The data types of $nonUniqueKey are different in the left and right sources. The comparison will fail if the right value cannot be cast to the type of the left source.")
        }
      }
      )
      val diffsNotEqualList = for (nonUniqueKeyColumn <- nonUniqueKeys;
                                   columnType = dfLeftWithUniqueKey.schema(nonUniqueKeyColumn).dataType.typeName
                                   )
      yield if (List("float", "double").contains(columnType))
        getDiffsForNotEqualFloat(scenario, nonUniqueKeyColumn, leftWithUniqueKeyViewName, rightWithUniqueKeyViewName)
      else if (List("date", "timestamp").contains(columnType))
        getDiffsForNotEqualDateTimestamp(scenario, nonUniqueKeyColumn, leftWithUniqueKeyViewName, rightWithUniqueKeyViewName, columnType)
      else
        getDiffsForNotEqualNonFloatDateTimestamp(scenario, nonUniqueKeyColumn, leftWithUniqueKeyViewName, rightWithUniqueKeyViewName)

      val diffsNotEqual = diffsNotEqualList.reduceLeft((df1, df2) => df1.union(df2))

      diffsNotEqual
        .union(diffsInLeftOnly)
        .union(diffsInRightOnly)
    }
    else {
      diffsInLeftOnly
        .union(diffsInRightOnly)
    }
    // "float", "double" are the values for floating type. "timestamp", "integer", "string" are the other types
  }

  /**
   * Add new column which is a concatenation of all unique keys
   *
   * @param scenario
   * @param df
   * @return new df with additional column
   */
  private def addUniqueColumnToSource(scenario: ScenarioConfig, df: DataFrame): DataFrame = {
    val uniqueKeys = scenario.getUniqueKeyColumns
    df.withColumn("UniqueKeyConcat",
        {
          val value = concatColumns(struct(uniqueKeys.head, uniqueKeys.tail: _*)).cast(StringType);
          when(value.isNotNull, value).otherwise(lit(null))
        }
      )
      .persist(StorageLevel.MEMORY_AND_DISK) // This is tested - df reused for all columns
  }

  private def getHeaderRowLenth(scenario: ScenarioConfig): Int = {
    val uniqueKeys = scenario.getUniqueKeyColumns
    val headerRow = s"""${uniqueKeys.mkString("", ",", ",")}Column Name,${scenario.getLabel(true)} Value,${scenario.getLabel(false)} Value,Message\n\r"""
    headerRow.length
  }

  private def getDiffsForInFirstSourcesOnly(scenario: ScenarioConfig, viewNameFirst: String, viewNameSecond: String, labelFirst: String, labelSecond: String): DataFrame = {
    val spark = SparkSession.builder().getOrCreate() // this gets previously created session
    val uniqueKeys = scenario.getUniqueKeyColumns
    val sqlDiffsInFirstSourcesOnly =
      s"""
         |SELECT	
         |	${uniqueKeys.mkString("\n  first.`", "`,\n  first.`", "`")},
         |	CAST(NULL AS STRING)	AS `Column Name`		,
         |	CAST(NULL AS STRING)	AS `${labelFirst} Value`		,
         |	CAST(NULL AS STRING)	AS `${labelSecond} Value`	,
         |	CAST( 'In ${labelFirst} only'	AS STRING )	AS Message
         |FROM $viewNameFirst AS first
         |WHERE NOT EXISTS (SELECT 1
         |    							FROM $viewNameSecond AS second
         |							    WHERE second.UniqueKeyConcat = first.UniqueKeyConcat )
         |${if (scenario.getMaxSameDifferences.isDefined) "LIMIT " + scenario.getMaxSameDifferences.get else ""}
         |    """.stripMargin
    comparerLog.debug(s"  Creating data frame with differences for 'In ${labelFirst} only' in using sql:\n" + sqlDiffsInFirstSourcesOnly)
    val dfDiffsInFirstSourcesOnly = spark.sql(sqlDiffsInFirstSourcesOnly)
    if (scenario.getIsDebugDwLib) {
      dfDiffsInFirstSourcesOnly.show(3)
    }
    dfDiffsInFirstSourcesOnly
  }

  private def getDiffsForNotEqualFloat(scenario: ScenarioConfig, columnName: String, viewNameLeft: String, viewNameRight: String): DataFrame = {
    val spark = SparkSession.builder().getOrCreate() // this gets previously created session
    val uniqueKeys = scenario.getUniqueKeyColumns
    val sqlDiffsNotEqualFloat =
      s"""
         |SELECT
         |	${uniqueKeys.mkString("\n  leftSrc.`", "`,\n  leftSrc.`", "`")},
         |	'$columnName'	AS `Column Name`		,
         |	IFNULL( FORMAT_NUMBER( leftSrc.`$columnName`, 6 ), 'NULL' )	AS `${scenario.getLabel(true)} Value`		,
         |	IFNULL( FORMAT_NUMBER( rightSrc.`$columnName`, 6 ), 'NULL' )	AS `${scenario.getLabel(false)} Value`	,
         |	CAST( 'Not equal'	AS STRING )	AS Message
         |FROM $viewNameLeft AS leftSrc
         |  INNER JOIN $viewNameRight AS rightSrc  ON leftSrc.UniqueKeyConcat = rightSrc.UniqueKeyConcat
         |WHERE ABS( IFNULL( leftSrc.`$columnName`, 0 ) - IFNULL( rightSrc.`$columnName`, 0 ) ) > ${scenario.getFloatThreshold.toString}
         |${if (scenario.getMaxSameDifferences.isDefined) "LIMIT " + scenario.getMaxSameDifferences.get else ""}
         |    """.stripMargin
    comparerLog.debug(s"  Creating data frame with differences for floating point column `$columnName` using sql:\n" + sqlDiffsNotEqualFloat)
    val dfDiffsNotEqualFloat = spark.sql(sqlDiffsNotEqualFloat)
    if (scenario.getIsDebugDwLib) {
      dfDiffsNotEqualFloat.show(3)
    }
    dfDiffsNotEqualFloat
  }

  private def getDiffsForNotEqualDateTimestamp(scenario: ScenarioConfig, columnName: String, viewNameLeft: String, viewNameRight: String, columnType: String): DataFrame = {
    val spark = SparkSession.builder().getOrCreate() // this gets previously created session
    val uniqueKeys = scenario.getUniqueKeyColumns
    val sqlDiffsNotEqualDateTimestamp =
      s"""
         |SELECT
         |	${uniqueKeys.mkString("\n  leftSrc.`", "`,\n  leftSrc.`", "`")},
         |	'$columnName'	AS `Column Name`		,
         |	IFNULL( CAST( leftSrc.`$columnName` AS STRING), 'NULL' )	AS `${scenario.getLabel(true)} Value`		,
         |	IFNULL( CAST( rightSrc.`$columnName` AS STRING), 'NULL' )	AS `${scenario.getLabel(false)} Value`	,
         |	CAST( 'Not equal'	AS STRING )	AS Message
         |FROM $viewNameLeft AS leftSrc
         |  INNER JOIN $viewNameRight AS rightSrc  ON leftSrc.UniqueKeyConcat = rightSrc.UniqueKeyConcat
         |WHERE     ( leftSrc.`$columnName` IS NULL AND rightSrc.`$columnName` IS NOT NULL )
         |      OR  ( leftSrc.`$columnName` IS NOT NULL AND rightSrc.`$columnName` IS NULL )
         |      OR  ( leftSrc.`$columnName` IS NOT NULL AND rightSrc.`$columnName` IS NOT NULL
         |            AND ${
        if (columnType == "timestamp" && scenario.getTimestampTruncateUnit.isDefined)
          "DATE_TRUNC( '" + scenario.getTimestampTruncateUnit.get + "', leftSrc.`" + columnName + "`)"
        else if (columnType == "date" && scenario.getDateTruncateUnit.isDefined)
          "TRUNC( leftSrc.`" + columnName + "`, '" + scenario.getDateTruncateUnit.get + "' )"
        else
          "leftSrc.`" + columnName + "` "
      }
         | != ${
        if (columnType == "timestamp" && scenario.getTimestampTruncateUnit.isDefined)
          "DATE_TRUNC( '" + scenario.getTimestampTruncateUnit.get + "', leftSrc.`" + columnName + "`)"
        else if (columnType == "date" && scenario.getDateTruncateUnit.isDefined)
          "TRUNC( rightSrc.`" + columnName + "`, '" + scenario.getDateTruncateUnit.get + "' )"
        else
          "rightSrc.`" + columnName + "` "
      }
         |    )
         |${if (scenario.getMaxSameDifferences.isDefined) "LIMIT " + scenario.getMaxSameDifferences.get else ""}
         |            """.stripMargin
    comparerLog.debug(s"  Creating data frame with differences for DateTimestamping point column `$columnName` using sql:\n" + sqlDiffsNotEqualDateTimestamp)
    val dfDiffsNotEqualDateTimestamp = spark.sql(sqlDiffsNotEqualDateTimestamp)
    if (scenario.getIsDebugDwLib) {
      dfDiffsNotEqualDateTimestamp.show(3)
    }
    dfDiffsNotEqualDateTimestamp
  }

  private def getDiffsForNotEqualNonFloatDateTimestamp(scenario: ScenarioConfig, columnName: String, viewNameLeft: String, viewNameRight: String): DataFrame = {
    val spark = SparkSession.builder().getOrCreate() // this gets previously created session
    val uniqueKeys = scenario.getUniqueKeyColumns
    val sqlDiffsNotEqualNonFloat =
      s"""
         |SELECT
         |	${uniqueKeys.mkString("\n  leftSrc.`", "`,\n  leftSrc.`", "`")},
         |	'$columnName'	AS `Column Name`		,
         |	IFNULL( CAST( leftSrc.`$columnName` AS STRING), 'NULL' )	AS `${scenario.getLabel(true)} Value`		,
         |	IFNULL( CAST( rightSrc.`$columnName` AS STRING), 'NULL' )	AS `${scenario.getLabel(false)} Value`	,
         |	CAST( 'Not equal'	AS STRING )	AS Message
         |FROM $viewNameLeft AS leftSrc
         |  INNER JOIN $viewNameRight AS rightSrc  ON leftSrc.UniqueKeyConcat = rightSrc.UniqueKeyConcat
         |WHERE     ( leftSrc.`$columnName` IS NULL AND rightSrc.`$columnName` IS NOT NULL )
         |      OR  ( leftSrc.`$columnName` IS NOT NULL AND rightSrc.`$columnName` IS NULL )
         |      OR  ( leftSrc.`$columnName` IS NOT NULL AND rightSrc.`$columnName` IS NOT NULL
         |            AND leftSrc.`$columnName` != rightSrc.`$columnName` )
         |${if (scenario.getMaxSameDifferences.isDefined) "LIMIT " + scenario.getMaxSameDifferences.get else ""}
         |            """.stripMargin
    comparerLog.debug(s"  Creating data frame with differences for non-floating point column `$columnName` using sql:\n" + sqlDiffsNotEqualNonFloat)
    val dfDiffsNotEqualNonFloat = spark.sql(sqlDiffsNotEqualNonFloat)
    if (scenario.getIsDebugDwLib) {
      dfDiffsNotEqualNonFloat.show(3)
    }
    dfDiffsNotEqualNonFloat
  }

  private def saveDifferences(scenario: ScenarioConfig, dfDifferences: DataFrame): String = {
    // Create .csv file with differences
    val resultFile = FileHelper.makePath(scenario.getCompareResultDir,
      FileHelper.sanitizeFileName("compare_result_for_"
        + scenario.getName
        + " _"
        + new SimpleDateFormat("yyyyMMdd_hhmmss").format(Calendar.getInstance().getTime())
        + ".csv")
    )

    FileHelper.saveDataFrameAsCsv(resultFile, dfDifferences)
  }

}
