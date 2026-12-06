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
package com.dbtimes.nfldw.datamartgames

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession

import com.dbtimes.nfldw.DwNFL

/**
 *
 * @param factName
 */
class BridgeTeamsPlays(factName: String) extends FactsNFL(factName) {

  override def loadFact(effDateYYYY_MM_DD: String, stgSrcView: String): Option[DataFrame] = {

    val dfFact = if (stgSrcView == "PlayByPlay") {
      val sqlStgSource =
        s"""
           |WITH PlaysWithTeamAndRoles
           |AS
           |		(
           |			SELECT	*,
           |					posteam		AS TeamAbbrev,
           |					'${DwNFL.teamRoleOffense}'	AS TeamRole
           |			FROM $stgSrcView
           |			WHERE	season = udfSeasonYear( CAST( '$effDateYYYY_MM_DD' AS DATE) )
           |					AND posteam IS NOT NULL
           |			UNION ALL
           |			SELECT	*,
           |					defteam		AS TeamAbbrev,
           |					'${DwNFL.teamRoleDefense}'	AS TeamRole
           |			FROM $stgSrcView
           |			WHERE	season = udfSeasonYear( CAST( '$effDateYYYY_MM_DD' AS DATE) )
           |					AND defteam IS NOT NULL
           |			UNION ALL
           |			SELECT	*,
           |					penalty_team		         AS TeamAbbrev,
           |					'${DwNFL.teamRolePenalty}'	AS TeamRole
           |			FROM $stgSrcView
           |			WHERE	season = udfSeasonYear( CAST( '$effDateYYYY_MM_DD' AS DATE) )
           |					AND penalty_team IS NOT NULL
           |			UNION ALL
           |			SELECT	*,
           |					timeout_team	AS TeamAbbrev,
           |					'${DwNFL.teamRoleTimeout}'	AS TeamRole
           |			FROM $stgSrcView
           |			WHERE	season = udfSeasonYear( CAST( '$effDateYYYY_MM_DD' AS DATE) )
           |          AND timeout_team IS NOT NULL
           |		)
           |SELECT
					|		season    																																	    AS SeasonYear,  -- This is partitioning column. Cannot create Bridge without it as the whole table will be replaced when new data is added
					|		"$stgSrcView"																																AS DataSourceId,
					|	  CAST( old_game_id AS STRING )																							      AS GameId,
					|		CAST( game_date AS DATE )																										    AS PlayDate,
           |		TeamAbbrev					                                                            AS TeamAbbrevName	,
           |		TeamRole					                                                              AS TeamRole		,
           |  IFNULL( play_type			, '' )                                                    AS PlayType    ,
           |  IFNULL( penalty_type		, '' )                                                  AS PenaltyType  ,
           |  IFNULL( CAST( down				        AS STRING ), '' )			                        AS Down,
           |  IFNULL( CAST( yrdln  			      AS STRING ), '' )		                            AS YardLine,
           |  IFNULL( CAST( run_location 		  AS STRING ), '' )	                              AS RushDirection,
           |  IFNULL( CAST( yardline_100 		  AS STRING ), '' )	                              AS YardLineFixed,
           |  IFNULL( CAST( side_of_field    	AS STRING ), '' )                               AS YardLineDirection,
           |  IFNULL( CAST( qtr AS STRING), '' )                                                    AS Quarter,
           |  IFNULL( CAST( CAST( FLOOR( quarter_seconds_remaining / 60 ) AS INT ) AS STRING), '' ) AS Minute,
           |  IFNULL( CAST( CAST( ROUND( quarter_seconds_remaining % 60 ) AS INT ) AS STRING), '' ) AS Second
					|FROM PlaysWithTeamAndRoles
					|
					| """.stripMargin

      println(s"-- Loading fact $factName from source $stgSrcView using sql:\n" + sqlStgSource)

      val spark = SparkSession.builder().getOrCreate()
      val dfStgSource = spark.sql(sqlStgSource)

      dfStgSource.dropDuplicates()
    }
    else {
      throw new RuntimeException(s"""Etl ERROR: Unknown stg source while loading fact $factName""")
    }

    if (DwNFL.getIsDebug) {
      dfFact.printSchema()
      dfFact.show(40)
    }

    Some(dfFact)
  }

}
