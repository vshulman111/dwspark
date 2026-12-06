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

import com.dbtimes.dw.common._
import scala.util.chaining._
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import LogFile.{dwlogger => comparerLog}
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import com.dbtimes.dw.common.DataFrameHelper.DataFrameImplicits

private[sourcecomparer] class LoaderOfCsvFileSource(private val scenario: ScenarioConfig, private val isLeftSource: Boolean) extends ScenarioSourceLoader {

  private[sourcecomparer] def loadSource(): DataFrame = {
    val sourceFilePath = scenario.getSourceFilePath(isLeftSource)

    val csvOptions = scenario.getCsvOptions(isLeftSource)
    val scenarioSchema: StructType = scenario.getSchema(isLeftSource)

    val sourceFilePathOrData: Either[String, Dataset[String]] = Left( sourceFilePath )
    val df = DataFrameHelper.loadCsvFile( sourceFilePathOrData, csvOptions, scenarioSchema )

    if (scenario.getIsDebugDwLib) {
      df.show(10)
      df.printSchema()
    }

    createSubsetToCompare(scenario, isLeftSource, df )
  }
}
