c:
cd %SPARK_HOME%\bin

set CURRENT_TIME=%date:~-4%%date:~-10,2%%date:~-7,2%_%time:~0,2%%time:~3,2%%time:~6,2%
set CURRENT_TIME=%CURRENT_TIME: =0%
set JOB_LOG_NAME=dw_compare_%CURRENT_TIME%

REM other options to concider
REM --conf spark.sql.shuffle.partitions=16^
REM --conf spark.default.parallelism=8^
REM --conf spark.sql.adaptive.enabled=true^
REM --conf spark.ui.showConsoleProgress=false^
REM --master "local[8]"^
spark-submit^
 --name "NFL Data Reconciliation"^
 --conf "spark.driver.host=localhost"^
 --executor-memory 40g^
 --driver-memory 40g^
 --conf "spark.driver.extraJavaOptions=--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"^
 --conf "spark.executor.extraJavaOptions=--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"^
 --conf "spark.driver.extraJavaOptions=-Dlog4j.configurationFile=file:///C:/dwspark/nfl_sample_dw_for_dwtools_2.13-4.0/code/NFLDataSourceRecon/src/main/resources/log4j2.properties -DlogFilename=C:/dwspark/nfl_sample_dw_for_dwtools_2.13-4.0/job_logs/%JOB_LOG_NAME%"^
 --conf "spark.executor.extraJavaOptions=-Dlog4j.configurationFile=file:///C:/dwspark/nfl_sample_dw_for_dwtools_2.13-4.0/code/NFLDataSourceRecon/src/main/resources/log4j2.properties -DlogFilename=C:/dwspark/nfl_sample_dw_for_dwtools_2.13-4.0/job_logs/%JOB_LOG_NAME%"^
 --class com.dbtimes.nflsourcerecon.SrcReconNFL^
 --master "local[8]"^
 C:\dwspark\nfl_sample_dw_for_dwtools_2.13-4.0\code\NFLDataSourceRecon\target\NFLDataSourceRecon-1.0-SNAPSHOT-jar-with-dependencies.jar^
 C:\dwspark\nfl_sample_dw_for_dwtools_2.13-4.0\configs\nfl_recon_test.json

REM nfl_recon.json

pause
