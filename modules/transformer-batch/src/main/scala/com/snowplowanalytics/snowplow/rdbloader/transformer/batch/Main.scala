/*
 * Copyright (c) 2012-present Snowplow Analytics Ltd.
 * All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd.,
 * under the terms of the Snowplow Limited Use License Agreement, Version 1.0
 * located at https://docs.snowplow.io/limited-use-license-1.0
 * BY INSTALLING, DOWNLOADING, ACCESSING, USING OR DISTRIBUTING ANY PORTION
 * OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */
package com.snowplowanalytics.snowplow.rdbloader.transformer.batch

import io.sentry.{Sentry, SentryOptions}
import org.apache.spark.SparkConf
import org.apache.spark.serializer.KryoSerializer
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory
import cats.syntax.either._

import com.snowplowanalytics.snowplow.rdbloader.common.config.License
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.generated.BuildInfo
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.spark.Serialization

object Main {

  private lazy val logger = LoggerFactory.getLogger(getClass)

  private val DefaultParallelism = "spark.default.parallelism"
  private val ShufflePartitions  = "spark.sql.shuffle.partitions"
  private val CoalescePartitions = "spark.sql.adaptive.coalescePartitions.enabled"

  private lazy val configured: (SparkConf, List[(String, String)]) = {
    val conf = new SparkConf()
      .setAppName(getClass.getSimpleName)
      .setIfMissing("spark.master", "local[*]")
      .set("spark.serializer", classOf[KryoSerializer].getName)
      .set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
      .set("spark.sql.legacy.parquet.datetimeRebaseModeInWrite", "CORRECTED")
      .registerKryoClasses(Serialization.classesToRegister)
    val origins = setSqlShuffleDefaults(conf)
    (conf, origins)
  }

  lazy val sparkConfig: SparkConf = configured._1

  /**
   * Make one setting, `spark.default.parallelism`, size every shuffle in this job, the Spark SQL
   * one included, instead of Spark SQL's own default of 200 partitions.
   *
   * The grouping in natural deduplication is the only Spark SQL shuffle these settings size; the
   * job's other shuffles are RDD shuffles, which follow `spark.default.parallelism`. With natural
   * deduplication and Broadcast-mode synthetic deduplication, the job writes its output from the
   * grouping's partitions, so their number also sets how many tasks write it. Unless they are set
   * explicitly:
   *   - `spark.sql.shuffle.partitions` takes the value of `spark.default.parallelism`, when that is
   *     set.
   *   - `spark.sql.adaptive.coalescePartitions.enabled` is `false` whenever the shuffle's partition
   *     count is set, so that adaptive execution does not merge partitions below it. With neither
   *     set, adaptive execution may coalesce Spark's default of 200 down to fit the batch.
   *
   * @return
   *   for each of the two settings, where its value comes from, for the startup log
   */
  private[batch] def setSqlShuffleDefaults(conf: SparkConf): List[(String, String)] = {
    val partitions =
      if (conf.contains(ShufflePartitions)) Some("set explicitly")
      else
        conf.getOption(DefaultParallelism).map { parallelism =>
          conf.set(ShufflePartitions, parallelism)
          s"derived from $DefaultParallelism"
        }
    val coalesce =
      if (conf.contains(CoalescePartitions)) "set explicitly"
      else if (partitions.isDefined) {
        conf.set(CoalescePartitions, "false")
        "derived, so that the shuffle keeps its partition count"
      } else s"Spark's default, as neither $ShufflePartitions nor $DefaultParallelism is set"
    List(
      ShufflePartitions -> partitions.getOrElse(s"Spark's default, as $DefaultParallelism is not set"),
      CoalescePartitions -> coalesce
    )
  }

  def main(args: Array[String]): Unit =
    (for {
      c <- CliConfig.loadConfigFrom(BuildInfo.name, BuildInfo.description)(args)
      _ <- License.checkLicense(c.config.license)
    } yield c) match {
      case Right(cli) =>
        val spark = SparkSession
          .builder()
          .config(sparkConfig)
          .getOrCreate()
        configured._2.foreach { case (key, origin) =>
          logger.info(s"$key = ${spark.conf.get(key)} ($origin)")
        }
        val sentryClient = cli.config.monitoring.sentry.map(s => Sentry.init(SentryOptions.defaults(s.dsn.toString)))
        Either
          .catchNonFatal(ShredJob.run(spark, cli.igluConfig, cli.duplicateStorageConfig, cli.config)) match {
          case Left(throwable) =>
            sentryClient.foreach(_.sendException(throwable))
            spark.stop()
            throw throwable
          case Right(_) =>
            spark.stop()
        }
      case Left(error) =>
        System.err.println(error)
        System.exit(2)
    }
}
