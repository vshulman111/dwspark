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
package com.dbtimes.nflsourcerecon

import org.apache.spark.sql.SparkSession
import org.apache.spark.SparkConf
import com.typesafe.config.{ConfigFactory, Config}
import com.dbtimes.dw.sourcecomparer.DataSourceComparer
import com.dbtimes.dw.common._
import com.typesafe.scalalogging.LazyLogging

object SrcReconNFL extends LazyLogging {

  def main(args: Array[String]): Unit = {

    logger.info( "Starting NFL Recon" )
    val configFileName = if (args.length == 1) args(0) else throw new RuntimeException("""ERROR: Need to pass a parameter - configuration file name """)

    val isFileInsideJar: Boolean = getClass.getClassLoader.getResource(configFileName) != null

    val ( appConfig, spark ) = if ( isFileInsideJar ) {
      val appConfigFromJarResorces = ConfigFactory.load(configFileName)
      val sparkSessionBuilder = SrcReconNFL.configureSparkSession(appConfigFromJarResorces)
      val sparkFromResourceFile = sparkSessionBuilder.getOrCreate()
      ( appConfigFromJarResorces, sparkFromResourceFile )
    }
    else {
      // Try to load the file passed as external file
        val sparkLaunchedExternally = SparkSession.builder().getOrCreate()
        val appConfigFromExternalFile = Utils.loadConfigFromExternalFile(sparkLaunchedExternally, configFileName)
        ( appConfigFromExternalFile, sparkLaunchedExternally )
      }

    DataSourceComparer.validateConfig(appConfig: Config)
    DataSourceComparer.compare(appConfig )
    if( Utils.isSparkRunningLocally() )
      spark.stop()

    logger.info( "Completed NFL Recon" )
  }

  def configureSparkSession(appConfig: Config): SparkSession.Builder = {
    val sparkConfig = Utils.getConfigObjectFields( if ( appConfig.hasPath("sparkParams" ) ) Some( appConfig.getConfig("sparkParams") ) else None )
    val conf = new SparkConf( )
      .setAll(sparkConfig)

    SparkSession.builder().config(conf)
  }

}
