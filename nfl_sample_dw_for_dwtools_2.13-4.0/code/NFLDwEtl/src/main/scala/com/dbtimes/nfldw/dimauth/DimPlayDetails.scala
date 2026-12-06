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
package com.dbtimes.nfldw.dimauth

import com.dbtimes.dw.etl.Dim
import com.dbtimes.nfldw.DwNFL
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession

class DimPlayDetails(dimName: String) extends Dim(dimName) {

  override def loadDim(stgSrcView: String): Option[DataFrame] = {
    val sqlStgSource = if (stgSrcView == "PlayByPlay") {
      """|SELECT DISTINCT
         |	 IFNULL( CASE rush								            WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( rush								         AS STRING )	END , '' ) AS IsRush							  ,
         |	 IFNULL( CASE pass								            WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( pass								         AS STRING )	END , '' ) AS IsPass							  ,
         |	 IFNULL( CASE incomplete_pass			            WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( incomplete_pass			       AS STRING )	END , '' ) AS IsIncomplete					,
         |	 IFNULL( CASE touchdown					              WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( touchdown					         AS STRING )	END , '' ) AS IsTouchdown					,
         |	 IFNULL( CASE sack								            WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( sack								         AS STRING )	END , '' ) AS IsSack							  ,
         |	 IFNULL( CASE replay_or_challenge             WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( replay_or_challenge         AS STRING )	END , '' ) AS IsChallenge					,
         |	 IFNULL( CASE replay_or_challenge_result      WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( replay_or_challenge_result  AS STRING )	END , '' ) AS IsChallengeReversed	,
         |	 IFNULL( CASE interception				            WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( interception				         AS STRING )	END , '' ) AS IsInterception				,
         |	 IFNULL( CASE fumble  							          WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( fumble  							       AS STRING )	END , '' ) AS IsFumble						  ,
         |	 IFNULL( CASE penalty 						            WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( penalty 						         AS STRING )	END , '' ) AS IsPenalty						,
         |	 IFNULL( CASE two_point_attempt   	          WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( two_point_attempt   	       AS STRING )	END , '' ) AS IsTwoPointConversion	,
         |	 IFNULL( CASE two_point_conv_result         	WHEN '0' THEN 'N' WHEN '1' THEN 'Y' ELSE CAST( two_point_conv_result       AS STRING )	END , '' ) AS IsTwoPointConversionSuccessful
         |FROM PlayByPlay """.stripMargin
    }
    else
      throw new RuntimeException("""Dim Etl ERROR: Unknown stg source while loading dimension """)

    val spark = SparkSession.builder().getOrCreate()
    val dfStgSource = spark.sql(sqlStgSource)

    if (DwNFL.getIsDebug) {
      dfStgSource.printSchema()
      dfStgSource.show(10)
    }

    Some(dfStgSource)
  }

}
