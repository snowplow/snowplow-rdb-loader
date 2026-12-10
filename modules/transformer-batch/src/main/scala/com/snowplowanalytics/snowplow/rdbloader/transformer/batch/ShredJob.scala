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

import cats.Id
import cats.implicits._
import com.snowplowanalytics.iglu.client.resolver.Resolver.ResolverConfig
import com.snowplowanalytics.iglu.client.resolver.registries.JavaNetRegistryLookup._
import com.snowplowanalytics.iglu.client.{Client, Resolver}
import com.snowplowanalytics.iglu.client.validator.CirceValidator
import com.snowplowanalytics.snowplow.rdbloader.common.cloud.BlobStorage
import com.snowplowanalytics.snowplow.rdbloader.common.config.TransformerConfig.Formats
import com.snowplowanalytics.snowplow.rdbloader.common.transformation.Transformed
import com.snowplowanalytics.snowplow.rdbloader.common.transformation.parquet.{AtomicFieldsProvider, NonAtomicFieldsProvider}
import com.snowplowanalytics.snowplow.rdbloader.common.transformation.parquet.fields.AllFields
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.Config.Output.BadSink
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.badrows.GoodOnlyIterator
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.spark.singleton.{BadrowSinkSingleton, EventParserSingleton}
import io.circe.Json
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd.RDD
import org.apache.spark.util.SerializableConfiguration

import java.time.Instant
import java.util.UUID
import scala.concurrent.{Await, TimeoutException}
import scala.concurrent.duration._

// Spark
import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession

// Snowplow
import com.snowplowanalytics.snowplow.badrows.{BadRow, Processor}

import com.snowplowanalytics.snowplow.analytics.scalasdk.Event

import com.snowplowanalytics.snowplow.eventsmanifest.EventsManifestConfig

import com.snowplowanalytics.snowplow.rdbloader.common._
import com.snowplowanalytics.snowplow.rdbloader.common.LoaderMessage._
import com.snowplowanalytics.snowplow.rdbloader.common.cloud.BlobStorage.Folder
import com.snowplowanalytics.snowplow.rdbloader.common.transformation.{EventUtils, ShredderValidations}
import com.snowplowanalytics.snowplow.rdbloader.common.config.TransformerConfig

import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.Discovery.MessageProcessor
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.spark.TypesAccumulator
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.spark.singleton.{DuplicateStorageSingleton, IgluSingleton}

import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.generated.BuildInfo

/**
 * The Snowplow Shred job, written in Spark.
 * @param spark
 *   Spark session used throughout the job
 * @param shredConfig
 *   parsed command-line arguments
 */
class ShredJob[T](
  @transient val spark: SparkSession,
  transformer: Transformer[T],
  config: Config,
  resolverConfig: ResolverConfig
) extends Serializable {
  @transient private val sc: SparkContext = spark.sparkContext

  /**
   * Runs the shred job by:
   *   - shredding the Snowplow enriched events
   *   - separating out malformed rows from the properly-formed
   *   - finding synthetic duplicates and adding them back with new ids
   *   - writing out JSON contexts as well as properly-formed and malformed events
   */
  def run(folderName: String, eventsManifest: Option[EventsManifestConfig]): LoaderMessage.ShreddingComplete = {
    val jobStarted: Instant             = Instant.now()
    val inputFolder: BlobStorage.Folder = BlobStorage.Folder.coerce(config.input.toString).append(folderName)
    val outFolder: BlobStorage.Folder   = BlobStorage.Folder.coerce(config.output.path.toString).append(folderName)
    transformer.register(sc)
    // Enriched TSV lines along with their shredded components

    // Perform in-batch and cross-batch natural deduplications and writes found types to accumulator
    // only one event from an event id and event fingerprint combination is kept
    val input: ShredJob.Input =
      if (config.deduplication.natural) {
        // Parse only after deduplicating. Spark can only estimate the size of parsed events it holds
        // in a shuffle or cache, and on heavy-tailed partitions it underestimates them until
        // executors run out of memory.
        val lines = NaturalDeduplication.readLines(spark, inputFolder)
        // Check first if spark cache is enabled explicitly.
        // If it is not enabled, check if CB deduplication is enabled.
        val shouldCacheEnabled = config.featureFlags.sparkCacheEnabled.getOrElse(eventsManifest.isDefined)
        val deduplicated =
          NaturalDeduplication.run(lines, config.validations, eventsManifest, shouldCacheEnabled)

        // One RDD for every consumer, so that after the first the rest read the shuffle's output
        // (or the cache) rather than scanning the input again
        val rows = deduplicated.rows
        val good = rows.map { case (line, _, manifestError) =>
          parse(line).flatMap { event =>
            Option(manifestError).map(Deduplication.crossBatchBadRow(event, _)).toLeft(event)
          }
        }
        // Synthetic deduplication only needs the ids, so take them from the rows rather than
        // parsing every line a second time
        val ids = rows.flatMap {
          case (_, eventId, null) if eventId != null => Some(UUID.fromString(eventId))
          case _                                     => None
        }
        ShredJob.Input(sc.emptyRDD[Either[BadRow, Event]], good, Some(ids), () => deduplicated.release())
      } else {
        val common = sc
          .textFile(inputFolder)
          .map(parse)
          .setName("common")

        val parsedGood = common.flatMap(_.toOption)

        // Events that could not be parsed
        val parsedBad = common.flatMap(_.swap.toOption.map(_.asLeft[Event]))

        ShredJob.Input(parsedBad, parsedGood.map(_.asRight[BadRow]), None, () => ())
      }

    try transform(folderName, outFolder, jobStarted, input)
    finally input.release()
  }

  private def transform(
    folderName: String,
    outFolder: BlobStorage.Folder,
    jobStarted: Instant,
    input: ShredJob.Input
  ): LoaderMessage.ShreddingComplete = {
    val ShredJob.Input(parsedBad, good, goodIds, _) = input

    // The events counter
    // Using accumulators for counting is unreliable, but we don't
    // need a precise value and chance of retry is very small
    val goodEventsCounter = sc.longAccumulator("good-events")
    val badEventsCounter  = sc.longAccumulator("bad-events")

    val result: Deduplication.Result = goodIds match {
      case Some(ids) => Deduplication.sytheticDeduplication(config.deduplication, good, ids)
      case None      => Deduplication.sytheticDeduplication(config.deduplication, good)
    }

    val syntheticDupesBroadcasted = sc.broadcast(result.duplicates)
    val hadoopConfigBroadcasted   = sc.broadcast(new SerializableConfiguration(spark.sparkContext.hadoopConfiguration))

    // Join the properly-formed events with the synthetic duplicates, generate a new event ID for
    // those that are synthetic duplicates
    val transformed = (parsedBad ++ result.events).flatMap {
      case Right(event) =>
        val isSyntheticDupe = syntheticDupesBroadcasted.value.contains(event.event_id)
        val withDupeContext = if (isSyntheticDupe) Deduplication.withSynthetic(event) else event
        transformer.goodTransform(withDupeContext, goodEventsCounter, badEventsCounter)
      case Left(badRow) => List(transformer.badTransform(badRow, badEventsCounter))
    }

    val readyToSinkRDD: RDD[Transformed] = handleBadData(folderName, hadoopConfigBroadcasted, transformed)

    val maxRecordsPerFile =
      if (config.featureFlags.enableMaxRecordsPerFile)
        config.output.maxRecordsPerFile
      else
        0L

    // Final output
    transformer.sink(spark, config.output.compression, readyToSinkRDD, outFolder, maxRecordsPerFile)

    val batchTimestamps = transformer.timestampsAccumulator.value
    val timestamps      = Timestamps(jobStarted, Instant.now(), batchTimestamps.map(_.min), batchTimestamps.map(_.max))

    LoaderMessage.ShreddingComplete(
      outFolder,
      transformer.typesInfo(config.skipSchemas),
      timestamps,
      config.output.compression,
      MessageProcessor,
      Some(LoaderMessage.Count(goodEventsCounter.value, Some(badEventsCounter.value)))
    )
  }

  private def parse(line: String): Either[BadRow, Event] =
    for {
      event <- EventUtils.parseEvent(ShredJob.BadRowsProcessor, line, EventParserSingleton.get(config, resolverConfig))
      _ <- ShredderValidations(ShredJob.BadRowsProcessor, event, config.validations).toLeft(())
    } yield event

  private def handleBadData(
    folderName: String,
    hadoopConfigBroadcasted: Broadcast[SerializableConfiguration],
    transformed: RDD[Transformed]
  ): RDD[Transformed] =
    config.formats match {
      case Formats.WideRow.PARQUET =>
        sinkBad(transformed, folderName, hadoopConfigBroadcasted, config.output.maxBadBufferSize)

      // For JSON - use custom Kinesis sink when configured.
      // Current custom file sink would work, but as opposed to parquet, it's not really necessary, so we can still rely on classic Spark sink.
      // For Shred - use custom Kinesis sink when configured.
      // Current custom file sink doesn't support directory partitioning required by shredded output, so we have to rely on classic Spark sink.
      case Formats.WideRow.JSON | _: Formats.Shred =>
        config.output.bad match {
          case _: BadSink.Kinesis =>
            sinkBad(transformed, folderName, hadoopConfigBroadcasted, config.output.maxBadBufferSize)
          case BadSink.File =>
            transformed // do nothing here, use Spark file sink for Json and shredded output format
        }
    }

  private def sinkBad(
    transformed: RDD[Transformed],
    folderName: String,
    hadoopConfigBroadcasted: Broadcast[SerializableConfiguration],
    badBufferMaxSize: Int
  ): RDD[Transformed] =
    transformed.mapPartitionsWithIndex { case (partitionIndex, partitionData) =>
      new GoodOnlyIterator(
        partitionData.buffered,
        partitionIndex,
        BadrowSinkSingleton.get(config, folderName, hadoopConfigBroadcasted),
        badBufferMaxSize
      )
    }
}

class TypeAccumJob(@transient val spark: SparkSession, config: Config) extends Serializable {
  @transient private val sc: SparkContext = spark.sparkContext

  def run(folderName: String): List[TypesInfo.WideRow.Type] = {
    val inputFolder: BlobStorage.Folder = BlobStorage.Folder.coerce(config.input.toString).append(folderName)
    val types = sc
      .textFile(inputFolder)
      .map { line =>
        for {
          event <- EventUtils.parseEvent(ShredJob.BadRowsProcessor, line, Event.parser())
          _ <- ShredderValidations(ShredJob.BadRowsProcessor, event, config.validations).toLeft(())
        } yield event
      }
      .flatMap {
        case Right(event) =>
          event.inventory
            .filterNot(t => Transformer.inSkipSchemas(config.skipSchemas, t.schemaKey))
            .map(TypesAccumulator.wideRowTypeConverter)
        case Left(_) =>
          List.empty
      }
      .distinct()
      .collect()
      .toList

    config.deduplication.synthetic match {
      case Config.Deduplication.Synthetic.None => types
      // Include duplicate schema to types list if synthetic deduplication is enabled
      case _ => TypesInfo.WideRow.Type(Deduplication.DuplicateSchema, SnowplowEntity.Context) :: types
    }
  }
}

/** Helpers method for the shred job */
object ShredJob {

  val BadRowsProcessor: Processor = Processor(BuildInfo.name, BuildInfo.version)

  /**
   * What the transform reads from the input folder.
   *
   * @param parsedBad
   *   lines that could not be parsed, when they are kept apart from `good`
   * @param good
   *   events, and the bad rows deduplication made
   * @param goodIds
   *   the event_ids synthetic deduplication counts, when they can be had without parsing again:
   *   those of the events in `good`, and of any line that passed the screen but then fails to parse
   * @param release
   *   frees whatever the input holds once the folder's output is written
   */
  final case class Input(
    parsedBad: RDD[Either[BadRow, Event]],
    good: RDD[Either[BadRow, Event]],
    goodIds: Option[RDD[UUID]],
    release: () => Unit
  )

  def run(
    spark: SparkSession,
    igluConfig: Json,
    duplicateStorageConfig: Option[Json],
    config: Config
  ): Unit = {

    val resolverConfig = Resolver
      .parseConfig(igluConfig)
      .valueOr(error => throw new IllegalArgumentException(s"Could not parse iglu resolver config: ${error.getMessage()}"))
    val s3Client = Cloud.createS3Client(config.output.region)

    config.archival.source.foreach { source =>
      Archival.run(source, config.input, config.output.region, spark)
    }

    val enrichedFolder = Folder.coerce(config.input.toString)
    val shreddedFolder = Folder.coerce(config.output.path.toString)

    val (incomplete, unshredded) = Discovery
      .getState(
        enrichedFolder,
        shreddedFolder,
        config.runInterval,
        Instant.now,
        Cloud.listDirs(s3Client, _, _),
        Cloud.keyExists(s3Client, _),
        Cloud.folderHasContent(s3Client, _)
      )

    val eventsManifest: Option[EventsManifestConfig] = duplicateStorageConfig.map { json =>
      val igluClient = Client[Id, Json](IgluSingleton.get(resolverConfig), CirceValidator)
      val config = EventsManifestConfig
        .parseJson[Id](igluClient, json)
        .valueOr(err => throw new IllegalArgumentException(err))
      val _ = DuplicateStorageSingleton.get(Some(config)) // Just to check it can be initialized
      config
    }

    val sendToQueue = config.queue match {
      case q: Config.QueueConfig.SQS =>
        val sqsClient = Cloud.createSqsClient(q.region)
        Cloud.sendToSqs(sqsClient, q.queueName, _, _)
      case q: Config.QueueConfig.SNS =>
        val snsClient = Cloud.creteSnsClient(q.region)
        Cloud.sendToSns(snsClient, q.topicArn, _, _)
    }
    val putToS3 = Cloud.putToS3(s3Client, _, _, _)

    unshredded.foreach { folder =>
      System.out.println(s"Batch Transformer: processing $folder")
      val transformer = config.formats match {
        case f: TransformerConfig.Formats.Shred =>
          Transformer.ShredTransformer(resolverConfig, f, maxRecordsPerFile = 0, config.skipSchemas, config.exitOnMissingIgluSchema)
        case TransformerConfig.Formats.WideRow.JSON => Transformer.WideRowJsonTransformer()
        case TransformerConfig.Formats.WideRow.PARQUET =>
          val resolver       = IgluSingleton.get(resolverConfig)
          val allTypesForRun = new TypeAccumJob(spark, config).run(folder.folderName)

          val nonAtomicFields = NonAtomicFieldsProvider
            .build[Id](resolver, allTypesForRun)
            .fold(error => throw new RuntimeException(s"Error while building non-atomic DDL fields. ${error.show}"), identity)
          val allFields = AllFields(AtomicFieldsProvider.static, nonAtomicFields)
          val schema    = SparkSchema.build(allFields)

          Transformer.WideRowParquetTransformer(allFields, schema)
      }
      val beginning = System.currentTimeMillis()
      val job       = new ShredJob(spark, transformer, config, resolverConfig)
      val completed = job.run(folder.folderName, eventsManifest)
      Discovery.seal(completed, sendToQueue, putToS3, config.featureFlags.legacyMessageFormat)

      config.monitoring.metrics.cloudwatch.foreach { metrics =>
        Metrics.sendDuration(
          metrics.namespace,
          metrics.transformDuration,
          (System.currentTimeMillis() - beginning).millis,
          metrics.dimensions
        )
      }
    }

    Either.catchOnly[TimeoutException](Await.result(incomplete, 2.minutes)) match {
      case Right(Nil) =>
        System.out.println("No incomplete folders were discovered")
      case Right(incomplete) =>
        incomplete.foreach { folder =>
          System.err.println(s"$folder was not successfully shredded")
        }
      case Left(_) =>
        System.err.println("Incomplete folders discovered has timed out")
    }

  }
}
