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

import java.text.SimpleDateFormat
import java.text.DateFormat
import java.util.Date

import com.typesafe.config.{Config, ConfigList, ConfigObject, ConfigValue, ConfigValueType}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.types.{StructField, StructType, Metadata, MetadataBuilder}

import scala.jdk.CollectionConverters._ // is needed for .asScala method when getting a list
import scala.collection.immutable.{ListMap}
import scala.reflect.runtime.universe._
import org.apache.spark.sql.types._


private[dw] class ConfigDwJobsCommon {

  // Keys that are used to build the StructField itself and are not copied to metadata
  private val NotMetadataKeys = Set("colName", "colType", "isNullable")

  /**
   *
   * @param obj
   * @param excluded - list of keys to exclude from metadata
   * @return
   *
   * Type mapping: strings, booleans and nested objects map directly. Integers become Long and other
   * numbers become Double, because that is all Metadata stores. Arrays must be homogeneous,
   * which is why the mixed case falls back to strings.
   *
   * Reading values later:
   * val f = schema("game_date")
   * if (f.metadata.contains("isPartitionKey")) f.metadata.getBoolean("isPartitionKey")
   *
   * getLong, getString and getDouble work the same way.
   *
   * Schema equality: StructField equality includes metadata, so two schemas that differ only in metadata are no longer equal.
   * Metadata survives some operations, not all: it is kept by spark.read.schema(...) and plain selects,
   * but can be dropped by transformations that build new columns, so read it from the schema built, not from a derived DataFrame.
   */

  private def toMetadata(obj: ConfigObject, excluded: Set[String] = Set.empty): Metadata = {
    val builder = new MetadataBuilder()
    obj.asScala.foreach { case (key, value) =>
      if (!excluded.contains(key)) putValue(builder, key, value)
    }
    builder.build()
  }

  private def putValue(builder: MetadataBuilder, key: String, value: ConfigValue): Unit = {
    value.valueType() match {
      case ConfigValueType.STRING  => builder.putString(key, value.unwrapped().asInstanceOf[String])
      case ConfigValueType.BOOLEAN => builder.putBoolean(key, value.unwrapped().asInstanceOf[Boolean])
      case ConfigValueType.NUMBER  => putNumber(builder, key, value.unwrapped().asInstanceOf[Number])
      case ConfigValueType.OBJECT  => builder.putMetadata(key, toMetadata(value.asInstanceOf[ConfigObject]))
      case ConfigValueType.NULL    => builder.putNull(key)
      case ConfigValueType.LIST    => putList(builder, key, value.asInstanceOf[ConfigList].asScala.toSeq)
    }
  }

  private def putNumber(builder: MetadataBuilder, key: String, n: Number): Unit = n match {
    // if n is an Integer or a Long, then putLong." It doesn't need to bind a variable,
    // because the body uses n itself (n.longValue())
    // n has the Java type Number. Typesafe Config's unwrapped() returns boxed Java objects such
    // as java.lang.Integer, java.lang.Long and java.lang.Double. Scala's Int and Long types
    // wouldn't match the boxed Java classes in a type pattern the way you'd expect, so the Java
    // wrapper types are named explicitly.
    case _: java.lang.Integer | _: java.lang.Long => builder.putLong(key, n.longValue())
    case _                                        => builder.putDouble(key, n.doubleValue())
  }

  private def putList(builder: MetadataBuilder, key: String, items: Seq[ConfigValue]): Unit = {
    def all(t: ConfigValueType) = items.forall(_.valueType() == t)
    def isIntegral(v: ConfigValue) = v.unwrapped() match {
      case _: java.lang.Integer | _: java.lang.Long => true
      case _ => false
    }

    if (items.isEmpty || all(ConfigValueType.STRING)) {
      builder.putStringArray(key, items.map(_.unwrapped().asInstanceOf[String]).toArray)
    } else if (all(ConfigValueType.BOOLEAN)) {
      builder.putBooleanArray(key, items.map(_.unwrapped().asInstanceOf[Boolean]).toArray)
    } else if (all(ConfigValueType.NUMBER) && items.forall(isIntegral)) {
      builder.putLongArray(key, items.map(_.unwrapped().asInstanceOf[Number].longValue()).toArray)
    } else if (all(ConfigValueType.NUMBER)) {
      builder.putDoubleArray(key, items.map(_.unwrapped().asInstanceOf[Number].doubleValue()).toArray)
    } else if (all(ConfigValueType.OBJECT)) {
      builder.putMetadataArray(key, items.map(v => toMetadata(v.asInstanceOf[ConfigObject])).toArray)
    } else {
      // Mixed types: Spark metadata arrays must be homogeneous, so store the values as strings
      builder.putStringArray(key, items.map(_.unwrapped().toString).toArray)
    }
  }

  /**
   *
   * @param schemaJsonRoot
   * @param schemaJsonPath
   * @return - returned schema is for spark consumption with all custom fields, e.g., "isUniqueKey", filtered out
   *         if schema is absent in configuration file - the empty schema is returned
   */
  protected def getSchema(schemaJsonRoot: Config, schemaJsonPath: String): StructType = {
    if ( schemaJsonRoot.hasPath(schemaJsonPath) ) {
      val sourceSchema = schemaJsonRoot.getConfigList(schemaJsonPath).asScala.toList

      // "colType" is only required if isPartitionKey is true, and that in turn is needed to get correct result of min and max values
      // If column does not have "colType", exclude that column from schema as StructField requires "colType".
      // All columns will have "colName" as it enforced by schema validation
      val columnsWihType = sourceSchema filter {
        case column: Config => {
          if (column.hasPath("colType")) true else false
        }
      }

      // columnsWihType may be empty if none of the columns have "colType". "colType" is only required when isPartitionKey is true
      if ( columnsWihType.isEmpty ) {
        StructType(Seq())
      }
      else {
        val columns = columnsWihType map {
          case column: Config => {
            val columnName = column.getString("colName")
            val columnType = column.getString("colType")
            // By default, the column is nullable
            val columnIsNullable = if (!column.hasPath("isNullable")) true else column.getBoolean("isNullable")

            // I use column.root() rather than entrySet, because entrySet flattens nested objects
            // into dotted paths and quotes some keys.
            val metadata = toMetadata(column.root(), NotMetadataKeys)
            StructField(columnName, CatalystSqlParser.parseDataType(columnType), columnIsNullable, metadata)
          }
        }
        StructType(columns)
      }
    }
    else {
      StructType(Seq())
    }
  }

  protected def getSchemaColNames(schemaJsonRoot: Config, schemaJsonPath: String): List[String] = {
    if ( schemaJsonRoot.hasPath(schemaJsonPath) ) {
      val sourceSchema = schemaJsonRoot.getConfigList(schemaJsonPath).asScala.toList
      sourceSchema map { case column: Config => column.getString("colName") }
    }
    else {
      List.empty[String]
    }
  }

  protected def getSchemaColNamesAndPropertyValues(
      schemaJsonRoot: Config,
      schemaJsonPath: String,
      propertyName: String): ListMap[String, String] = {

    if ( schemaJsonRoot.hasPath(schemaJsonPath) ) {
      val sourceSchema = schemaJsonRoot.getConfigList(schemaJsonPath).asScala.toList
      val columns = sourceSchema filter {
        case column: Config => {
          // this call will not return true if the value for the property is null.
          // That is what we want for unknown property (because absent property
          // will be treated as if the value is null) and other properties
          if (column.hasPath(propertyName))
            true
          else
            false
        }
      }
      val colNameAndProperty = columns map {
        case column: Config => (column.getString("colName"), column.getString(propertyName))
      } // return column with given property set
      ListMap(colNameAndProperty: _*)
    }
    else {
      ListMap.empty[String, String]
    }
  }



  /**
   *
   * @param fieldName           is the name of the field used to filter columns
   * @param valueToInclude     is the value that will result in inclusion of the column in the result
   * @param valueDefault        is the default value to be used if the field does not appear in the column definition.
   *                           If None - there is no default
   */
  protected def getSchemaColNamesWithIntValue(
      schemaJsonRoot: Config,
      schemaJsonPath: String,
      fieldName: String,
      valueToInclude: Int,
      valueDefault: Option[Int]): List[String] = {

    if ( schemaJsonRoot.hasPath(schemaJsonPath) ) {
      val sourceSchema = schemaJsonRoot.getConfigList(schemaJsonPath).asScala.toList
      val columns = sourceSchema filter {
        case column: Config => {
          if (column.hasPath(fieldName)) {
            if (column.getInt(fieldName) == valueToInclude)
              true
            else
              false
          }
          else if (valueDefault.isDefined && valueToInclude == valueDefault.get)
            true
          else
            false
        }
      }
      columns map { case column: Config => column.getString("colName") } // return column with given property set
    }
    else {
      List.empty[String]
    }
  }




  /**
   *
   * @param flagName           is the name of the Boolean flag used to filter columns
   * @param flagValueToInclude is the flag value that will result in inclusion of the column in the result
   * @param flagValueDefault   is the default value to be used if the flag does not appear in the column definition.
   *                           If None - there is no default
   */
  protected def getSchemaColNamesWithFlag(
      schemaJsonRoot: Config,
      schemaJsonPath: String,
      flagName: String,
      flagValueToInclude: Boolean,
      flagValueDefault: Option[Boolean]): List[String] = {

    if ( schemaJsonRoot.hasPath(schemaJsonPath) ) {
      val sourceSchema = schemaJsonRoot.getConfigList(schemaJsonPath).asScala.toList
      val columns = sourceSchema filter {
        case column: Config => {
          if (column.hasPath(flagName)) {
            if (column.getBoolean(flagName) == flagValueToInclude)
              true
            else
              false
          }
          else if (flagValueDefault.isDefined && flagValueToInclude == flagValueDefault.get)
            true
          else
            false
        }
      }
      columns map { case column: Config => column.getString("colName") } // return column with given property set
    }
    else {
      List.empty[String]
    }
  }

  protected def getSchemaDistinctPropertyValuesWithFlag(
      schemaJsonRoot: Config,
      schemaJsonPath: String,
      propertyName: String,
      flagName: String,
      flagValueToInclude: Boolean,
      flagValueDefault: Option[Boolean]): List[String] = {

    if ( schemaJsonRoot.hasPath(schemaJsonPath) ) {

      // These are the columns with flag set to the value to include
      val columnsWitFlag = getSchemaColNamesWithFlag(schemaJsonRoot, schemaJsonPath, flagName, flagValueToInclude, flagValueDefault)

      val sourceSchema = schemaJsonRoot.getConfigList(schemaJsonPath).asScala.toList

      // iterate over the columns that have the flag set and select the distinct property values we are looking for
      val columnsWihProperty = sourceSchema filter {
        case column: Config => {
          if (columnsWitFlag.contains(column.getString("colName")) && column.hasPath(propertyName)) true else false
        }
      }

      val properties = columnsWihProperty map { case column: Config => column.getString(propertyName) } // return column with given property set

      properties.distinct
    }
    else {
      List.empty[String]
    }
  }

  protected def getSchemaDistinctPropertyValuesWithOtherPropertyAndFlag(
      schemaJsonRoot: Config,
      schemaJsonPath: String,
      propertyName: String,
      otherPropertyName: String,
      otherPropertyValue: String,
      flagName: String,
      flagValueToInclude: Boolean,
      flagValueDefault: Option[Boolean]): List[String] = {

    if ( schemaJsonRoot.hasPath(schemaJsonPath) ) {
      // These are the columns with flag set to the value to include
      val columnsWitFlag = getSchemaColNamesWithFlag(schemaJsonRoot, schemaJsonPath, flagName, flagValueToInclude, flagValueDefault)

      val sourceSchema = schemaJsonRoot.getConfigList(schemaJsonPath).asScala.toList

      // iterate over the columns that have the flag set and select the distinct property values we are looking for
      val columnsWihProperty = sourceSchema filter {
        case column: Config => {
          if (columnsWitFlag.contains(column.getString("colName")) && column.hasPath(propertyName)
            && column.hasPath(otherPropertyName) && column.getString(otherPropertyName) == otherPropertyValue) true else false
        }
      }

      val properties = columnsWihProperty map { case column: Config => column.getString(propertyName) } // return column with given property set

      properties.distinct
    }
    else {
      List.empty[String]
    }
  }

  protected def getSchemaDistinctPropertyValues(
      schemaJsonRoot: Config,
      schemaJsonPath: String,
      propertyName: String): List[String] = {

    if ( schemaJsonRoot.hasPath(schemaJsonPath) ) {
      val sourceSchema = schemaJsonRoot.getConfigList(schemaJsonPath).asScala.toList

      val columns = sourceSchema filter {
        case column: Config => if (column.hasPath(propertyName)) true else false
      }

      val keysWithDuplicates = columns map { case column: Config => column.getString(propertyName) }
      keysWithDuplicates.distinct
    }
    else {
      List.empty[String]
    }
  }

  /**
   * This method is not related to Schema, but related to CSV File options.
   * CSV File options are the ones defined by Spark, so they are any valid spark options.
   * In DW JSON files the CSV file options have specific format for different consumptions of CSV file, e.g., in the loader or comparer.
   *
   * @param configObjectAsOption - configuration component as object with fields inside of it. This is applicable to CSV file of Mongo DB options
   * @return - Map[String,String] . The values in the map coverted to strings so they can be used by Spark options method that takes a map of strings with strings values
   */
  def getConfigObjectFieldsAndValues(
      configObjectAsOption: Option[Config] ): Map[String,String] = {

    if (configObjectAsOption.isDefined) {
      val attributes = configObjectAsOption.get
        .entrySet()
        .asScala
        .map(e => e.getKey.stripPrefix("\"").stripSuffix("\"") -> {
          if( e.getValue.unwrapped().getClass.toString == "class java.util.ArrayList" )
            e.getValue.unwrapped().asInstanceOf[java.util.ArrayList[String]].asScala.mkString( "\n" ) // this will break array strings of the query with new line which  will allow for two dash comments inside any of the strings
          else
            e.getValue.unwrapped().toString
        } )
        .toMap

      val filteredOfComments = attributes.view.filterKeys(key => !key.startsWith( "__" ) ).toMap
      filteredOfComments
    }
    else {
      Map[String,String] ()
    }

  }

  def isColumnIntegerType(dt: DataType): Boolean = dt match {
    case ByteType | ShortType | IntegerType | LongType => true
    case _ => false
  }

}
