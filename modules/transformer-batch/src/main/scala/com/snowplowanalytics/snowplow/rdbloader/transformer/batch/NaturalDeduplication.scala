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

import java.time.Instant
import java.time.format.DateTimeParseException
import java.time.temporal.ChronoUnit
import java.util.UUID

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Column, DataFrame, Dataset, Encoders, SparkSession}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions._

import com.snowplowanalytics.snowplow.analytics.scalasdk.Event
import com.snowplowanalytics.snowplow.eventsmanifest.EventsManifestConfig

import com.snowplowanalytics.snowplow.rdbloader.common.config.TransformerConfig.Validations
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.spark.singleton.DuplicateStorageSingleton

/**
 * Natural and cross-batch deduplication over raw enriched TSV lines, in Spark SQL.
 *
 * Spark sizes the JVM objects an RDD aggregation holds by sampling them, and when the sizes of the
 * events in a partition have a heavy tail the estimate falls well short of the real heap: the
 * executor never reaches its spill threshold and runs out of memory instead. Spark SQL holds rows
 * as bytes it allocated itself and counts them exactly, so nothing here holds a parsed `Event`: the
 * grouping, the cross-batch step and the cache all work on the line and a few fields read from it.
 *
 * A line reaches the grouping only when it has the number of fields the analytics SDK expects, an
 * event_id the SDK reads as a UUID, and timestamps the SDK can parse and that pass
 * `validations.minimumTimestamp`, so that an earlier duplicate failing on one of these cannot win
 * its group and take a good event with it. The screen checks nothing else, so a line that fails to
 * parse on any other field can still win its group. A line that fails the screen is never grouped
 * with another.
 */
object NaturalDeduplication {

  /** Every enriched field, in the order the analytics SDK reads and writes them */
  private val FieldNames: Vector[String] =
    Event.minimal(new UUID(0L, 0L), Instant.EPOCH, "", "").ordered.map(_._1).toVector

  private def fieldIndex(name: String): Int = {
    val index = FieldNames.indexOf(name)
    require(index >= 0, s"The analytics SDK has no field $name")
    index
  }

  private[batch] val ExpectedFieldCount: Int = FieldNames.size
  private[batch] val EventIdIndex: Int       = fieldIndex("event_id")
  private[batch] val EtlTstampIndex: Int     = fieldIndex("etl_tstamp")
  private[batch] val FingerprintIndex: Int   = fieldIndex("event_fingerprint")

  /** The timestamps `ShredderValidations` checks; collector_tstamp, the first, is required */
  private[batch] val ValidatedTimestampIndices: List[Int] =
    List(
      "collector_tstamp",
      "derived_tstamp",
      "dvce_created_tstamp",
      "dvce_sent_tstamp",
      "etl_tstamp",
      "refr_dvce_tstamp",
      "true_tstamp"
    ).map(fieldIndex)

  private val Line        = "line"
  private val EventId     = "event_id"
  private val Fingerprint = "event_fingerprint"
  private val EtlTstamp   = "etl_tstamp"
  private val Position    = "position"
  private val Grouped     = "grouped"
  private val Error       = "manifest_error"

  private val RowEncoder = Encoders.tuple(Encoders.STRING, Encoders.STRING, Encoders.STRING)

  /**
   * A timestamp as the analytics SDK reads it, so that what passes here passes there. None for an
   * empty field, which the SDK reads as a missing optional timestamp.
   */
  private[batch] def sdkTimestamp(value: String): Either[Unit, Option[Instant]] =
    if (value.isEmpty) Right(None)
    else
      try Right(Some(Instant.parse(value.replace(' ', 'T') + "Z")))
      catch { case _: DateTimeParseException => Left(()) }

  /**
   * An event_id as the analytics SDK reads it, in canonical form so that equal ids group together
   */
  private val canonicalEventId: UserDefinedFunction =
    udf { (value: String) =>
      if (value == null) null
      else
        try UUID.fromString(value).toString
        catch { case _: IllegalArgumentException => null }
    }

  /**
   * etl_tstamp in microseconds since the epoch, null when it is missing, unreadable or too far from
   * the epoch to count in microseconds
   */
  private val etlMicros: UserDefinedFunction =
    udf { (value: String) =>
      Option(value).map(sdkTimestamp) match {
        case Some(Right(Some(instant))) =>
          try java.lang.Long.valueOf(ChronoUnit.MICROS.between(Instant.EPOCH, instant))
          catch { case _: ArithmeticException => null: java.lang.Long }
        case _ => null: java.lang.Long
      }
    }

  /**
   * Whether all the timestamps `ShredderValidations` checks parse, and pass `minimumTimestamp` when
   * it is set. The first, collector_tstamp, must be present.
   */
  private[batch] def timestampsPass(minimumTimestamp: Option[Instant])(values: Seq[String]): Boolean =
    values.headOption.exists(_.nonEmpty) && values.forall { value =>
      sdkTimestamp(value) match {
        case Right(Some(instant)) => minimumTimestamp.forall(minimum => !instant.isBefore(minimum))
        case Right(None)          => true
        case Left(_)              => false
      }
    }

  /**
   * Read from each line what deduplication needs, and whether the line may take part in it.
   *
   * A line's position is where the scan found it, so that of two equally early duplicates the one
   * read first is kept.
   *
   * The fields are only read from a line with the expected number of them, so a short line neither
   * fails the query nor offers a field from the wrong position.
   */
  private[batch] def screen(lines: DataFrame, validations: Validations): DataFrame = {
    val fields     = split(col("value"), "\t", -1)
    val wellFormed = size(fields) === ExpectedFieldCount
    def field(index: Int) = when(wellFormed, fields.getItem(index))
    val passTimestamps          = udf(timestampsPass(validations.minimumTimestamp) _)
    val eventId: Column         = canonicalEventId(field(EventIdIndex))
    val etl: Column             = etlMicros(field(EtlTstampIndex))
    val timestamps: Seq[Column] = ValidatedTimestampIndices.map(field)
    lines.select(
      col("value").as(Line),
      eventId.as(EventId),
      field(FingerprintIndex).as(Fingerprint),
      etl.as(EtlTstamp),
      monotonically_increasing_id().as(Position),
      when(wellFormed && eventId.isNotNull, passTimestamps(array(timestamps: _*))).otherwise(false).as(Grouped)
    )
  }

  /**
   * Deduplicate an input folder's lines, in a single shuffle that every line goes through.
   *
   * Lines that passed the screen and have an event_fingerprint are grouped by it and their
   * event_id, keeping the earliest by etl_tstamp, with a missing etl_tstamp first, and then by
   * position in the input. Every other line is keyed by its position, unique to it and the same
   * again if Spark recomputes the scan, so its group is just itself. Lines that passed the screen
   * without an event_fingerprint are never natural duplicates, but still meet the events manifest;
   * lines that failed the screen meet neither.
   *
   * Sending every line through the one shuffle lets the caller read the result as many times as it
   * needs from the shuffle's output rather than from the input, because Spark SQL never shares a
   * scan between separate queries.
   *
   * The grouping combines on the map side, so each input partition ships at most one row per key: a
   * batch that is mostly copies of one line must not funnel through one task.
   *
   * The grouping shuffles into `spark.sql.shuffle.partitions` partitions, unless adaptive execution
   * coalesces them.
   *
   * @return
   *   one row for each line kept: the line; its event_id, or null when it failed the screen; and
   *   the message of the manifest failure it met, or null
   */
  def run(
    lines: DataFrame,
    validations: Validations,
    eventsManifest: Option[EventsManifestConfig],
    cache: Boolean
  ): Deduplicated = {
    val screened = screen(lines, validations)
    val grouped  = col(Grouped) && col(Fingerprint) =!= ""
    val keyId    = when(grouped, col(EventId)).as("key_event_id")
    val keyPrint = when(grouped, col(Fingerprint)).as("key_fingerprint")
    val keyLine  = when(!grouped, col(Position)).as("key_position")
    val kept     = struct(col(Line), when(col(Grouped), col(EventId)).as(EventId), when(grouped, col(Fingerprint)).as(Fingerprint))
    val earliest = struct(col(EtlTstamp).isNotNull, col(EtlTstamp), col(Position))
    val survivors = screened
      .select(keyId, keyPrint, keyLine, kept.as("kept"), earliest.as("earliest"))
      .groupBy("key_event_id", "key_fingerprint", "key_position")
      .agg(min_by(col("kept"), col("earliest")).as("kept"))
      .select(col("kept.*"))
      .as(RowEncoder)

    val afterCrossBatch = eventsManifest match {
      case Some(_) =>
        val batchTimestamp = earliestEtlTstamp(screened.filter(col(Grouped))).getOrElse(Instant.now())
        survivors.mapPartitions { (rows: Iterator[(String, String, String)]) =>
          val storage = DuplicateStorageSingleton.get(eventsManifest)
          rows.flatMap {
            case (line, null, _) => Some((line, null: String, null: String))
            case (line, eventId, fingerprint) =>
              Deduplication.crossBatch(UUID.fromString(eventId), Option(fingerprint), batchTimestamp, storage) match {
                case Right(true)  => Some((line, eventId, null: String))
                case Right(false) => None
                case Left(error)  => Some((line, eventId, error))
              }
          }
        }(RowEncoder)
      case None =>
        survivors.select(col(Line), col(EventId), lit(null).cast("string").as(Error)).as(RowEncoder)
    }

    val dataset = if (cache) afterCrossBatch.cache() else afterCrossBatch
    Deduplicated(dataset, dataset.rdd)
  }

  /**
   * What natural deduplication kept.
   *
   * @param dataset
   *   the query, cached when asked to
   * @param rows
   *   the query as an RDD, for every consumer to share
   */
  final case class Deduplicated(dataset: Dataset[(String, String, String)], rows: RDD[(String, String, String)]) {

    /** A cached Dataset stays registered with Spark SQL until it is unpersisted */
    def release(): Unit = { dataset.unpersist(); () }
  }

  /** The earliest etl_tstamp among the lines that passed the screen */
  private def earliestEtlTstamp(checked: DataFrame): Option[Instant] = {
    val row = checked.agg(min(col(EtlTstamp))).head()
    if (row.isNullAt(0)) None else Some(Instant.EPOCH.plus(row.getLong(0), ChronoUnit.MICROS))
  }

  /**
   * Read an input folder with Spark SQL's text source, one row per line. Selecting `value` keeps
   * out any partition columns Spark adds for `key=value` subfolders, and run folders are named
   * `run=…`.
   */
  def readLines(spark: SparkSession, folder: String): DataFrame =
    spark.read.text(folder).select("value")
}
