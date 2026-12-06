/*
--  Copyright (c) 2007 - 2021 by Victor Shulman.
--  Written by Victor Shulman.  Not derived from licensed software.
--
--  Permission is granted to anyone to use this software for any
--  purpose on any computer system, and to redistribute it in any way,
--  subject to the following restrictions:
--
--  1. The author is not responsible for the consequences of use of
--    this software, no matter how awful, even if they arise
--    from defects in it.
--
--  2. The origin of this software must not be misrepresented, either
--    by explicit claim or by omission.
--
--  3. This notice must not be removed or altered.
*/
package com.dbtimes.nfldw.datamartgames

import com.dbtimes.nfldw.DwNFL
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession

/**
 *
 * @param factName
 */
class FactPlays(factName: String) extends FactsNFL(factName) {

  override def loadFact(stgSrcView: String): Option[DataFrame] = {

    if ( !isStgSourceChangedSinceLastLoad(stgSrcView) ) {
      println(s"-- Skipping loading fact $factName from source $stgSrcView as is has not changed since last load")
      None
    }
    else {
      val dfFact = if (stgSrcView == "PlayByPlay") {
        val sqlStgSource =
          s"""
             |WITH PlayByPlayWithScore
             |AS
             |( SELECT *,
             |        CASE defteam
             |            WHEN 'LA' THEN 'LAR'
             |            ELSE defteam
             |            END                       AS DefenseTeamCorrected,
             |        CASE posteam
             |            WHEN 'LA' THEN 'LAR'
             |            ELSE posteam
             |            END                       AS OffenseTeamCorrected,
             |        CASE penalty_team
             |            WHEN 'LA' THEN 'LAR'
             |            ELSE penalty_team
             |            END                       AS PenaltyTeamCorrected,
             |        CAST( IFNULL( TRY_CAST( posteam_score_post AS INT), 0 ) -
             |              IFNULL( TRY_CAST( posteam_score AS INT), 0 ) +
             |              IFNULL( TRY_CAST( defteam_score_post AS INT), 0 ) -
             |              IFNULL( TRY_CAST( defteam_score AS INT), 0 )
             |            AS DOUBLE )                                                               AS Score,
             |        CASE WHEN IFNULL( TRY_CAST( posteam_score AS INT), 0 ) <
             |              IFNULL( TRY_CAST( posteam_score_post AS INT), 0 )
             |             THEN posteam
             |             WHEN IFNULL( TRY_CAST( defteam_score AS INT), 0 ) <
             |              IFNULL( TRY_CAST( defteam_score_post AS INT), 0 )
             |             THEN defteam
             |             ELSE NULL
             |             END                                                                      AS ScoringTeamAbbrevName ,
             |        CAST( safety AS BOOLEAN )                                                     AS IsSafety
             |  FROM $stgSrcView
             |)
             |SELECT
             |  src.season                                                                          AS SeasonYear,
             |  "$stgSrcView"                                                                       AS DataSourceId,
             |  CAST( src.old_game_id AS STRING )                                                   AS GameId,
             |  CAST( src.game_date AS DATE )                                                       AS PlayDate,
             |
             | -- new field ScoringTeamAbbrevName: when score is not 0
             | -- it will be offence team for all cases except when when there is a
             |  -- Fumble or interception and a touchdown - 6 points to defence team
             |  -- or SAFETY  - 2 points to defence team
             |  ScoringTeamAbbrevName        ,
             |  posteam                                                                             AS OffenseTeamAbbrevName          ,
             |  defteam                                                                             AS DefenseTeamAbbrevName          ,
             |  IFNULL( src.PenaltyTeamCorrected, '' )                                              AS PenaltyTeamAbbrevName          ,
             |  timeout_team                                                                        AS TimeoutTeamAbbrevName          ,
             |  IFNULL( play_type			, '' )                                                        AS PlayType    ,
             |  IFNULL( penalty_type		, '' )                                                      AS PenaltyType  ,
             |  IFNULL( CAST( down				        AS STRING ), '' )			                            AS Down,
             |  IFNULL( CAST( yrdln  			      AS STRING ), '' )		                                AS YardLine,
             |  IFNULL( CAST( run_location 		  AS STRING ), '' )	                                  AS RushDirection,
             |  IFNULL( CAST( yardline_100 		  AS STRING ), '' )	                                  AS YardLineFixed,
             |  IFNULL( CAST( side_of_field    	AS STRING ), '' )                                   AS YardLineDirection,
             |  IFNULL( CAST( qtr AS STRING), '' )                                                    AS Quarter,
             |  IFNULL( CAST( CAST( FLOOR( quarter_seconds_remaining / 60 ) AS INT ) AS STRING), '' ) AS Minute,
             |  IFNULL( CAST( CAST( ROUND( quarter_seconds_remaining % 60 ) AS INT ) AS STRING), '' ) AS Second,
             |	IFNULL( CASE rush								            WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( rush								         AS STRING )	END , '' ) AS IsRush							  ,
             |	IFNULL( CASE pass								            WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( pass								         AS STRING )	END , '' ) AS IsPass							  ,
             |	IFNULL( CASE incomplete_pass			            WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( incomplete_pass			     AS STRING )	END , '' ) AS IsIncomplete					,
             |	IFNULL( CASE touchdown					              WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( touchdown					       AS STRING )	END , '' ) AS IsTouchdown					,
             |	IFNULL( CASE sack								            WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( sack								         AS STRING )	END , '' ) AS IsSack							  ,
             |	IFNULL( CASE replay_or_challenge             WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( replay_or_challenge        AS STRING )	END , '' ) AS IsChallenge					,
             |	IFNULL( CASE replay_or_challenge_result      WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( replay_or_challenge_result AS STRING )	END , '' ) AS IsChallengeReversed	,
             |	IFNULL( CASE interception				            WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( interception				         AS STRING )	END , '' ) AS IsInterception				,
             |	IFNULL( CASE fumble  							          WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( fumble  							       AS STRING )	END , '' ) AS IsFumble						  ,
             |	IFNULL( CASE penalty 						            WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( penalty 						         AS STRING )	END , '' ) AS IsPenalty						,
             |	IFNULL( CASE two_point_attempt   	          WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( two_point_attempt   	       AS STRING )	END , '' ) AS IsTwoPointConversion	,
             |	IFNULL( CASE two_point_conv_result         	WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( two_point_conv_result       AS STRING )	END , '' ) AS IsTwoPointConversionSuccessful,
             |--  IF ( src.IsSafety, 'Y', 'N' )                                                                             AS IsSafety             ,
             |   src.Score                                                                           AS Score          ,
             |   CAST( src.yards_gained    AS DOUBLE )                                               AS Yards          ,
             |   CAST( src.ydstogo    AS DOUBLE )                                                    AS ToGo           ,
             |   CAST( src.penalty_yards      AS DOUBLE )                                            AS PenaltyYards
             |FROM PlayByPlayWithScore AS src
             |   INNER JOIN $datesToProcessView AS dates   ON  src.season = udfSeasonYear( dates.$effDateColumnNameInDatesToProcess )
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
}
