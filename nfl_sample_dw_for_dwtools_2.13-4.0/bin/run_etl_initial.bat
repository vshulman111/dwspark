c:
cd %SPARK_HOME%\bin

set CURRENT_TIME=%date:~-4%%date:~-10,2%%date:~-7,2%_%time:~0,2%%time:~3,2%%time:~6,2%
set CURRENT_TIME=%CURRENT_TIME: =0%
set JOB_LOG_NAME=dw_etl_%CURRENT_TIME%

spark-submit^
 --name "Spark NFL DW"^
 --conf "spark.driver.host=localhost"^
 --driver-memory 40g^
 --conf spark.driver.maxResultSize=15g^
 --conf spark.memory.offHeap.enabled=true^
 --conf spark.memory.offHeap.size=15g^
 --conf spark.driver.memoryOverhead=20g^
 --conf spark.executor.memoryOverhead=20g^
 --conf "spark.driver.extraJavaOptions=--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"^
 --conf "spark.executor.extraJavaOptions=--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"^
 --conf "spark.driver.extraJavaOptions=-Dlog4j.configurationFile=file:///C:/dwspark/nfl_sample_dw_for_dwtools_2.13-4.0/code/NFLDwEtl/src/main/resources/log4j2.properties -DlogFilename=C:/dwspark/nfl_sample_dw_for_dwtools_2.13-4.0/job_logs/%JOB_LOG_NAME%"^
 --conf "spark.executor.extraJavaOptions=-Dlog4j.configurationFile=file:///C:/dwspark/nfl_sample_dw_for_dwtools_2.13-4.0/code/NFLDwEtl/src/main/resources/log4j2.properties -DlogFilename=C:/dwspark/nfl_sample_dw_for_dwtools_2.13-4.0/job_logs/%JOB_LOG_NAME%"^
 --class com.dbtimes.nfldw.DwNFL^
 --master "local[8]"^
 C:\dwspark\nfl_sample_dw_for_dwtools_2.13-4.0\code\NFLDwEtl\target\NFLDwEtl-1.0-SNAPSHOT-jar-with-dependencies.jar^
 nfl_initial.json

pause
