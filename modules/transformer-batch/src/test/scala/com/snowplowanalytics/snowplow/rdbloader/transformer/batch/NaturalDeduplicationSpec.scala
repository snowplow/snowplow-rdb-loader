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

import java.io.{File, FileOutputStream, OutputStreamWriter}
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import java.util.zip.GZIPOutputStream

import org.apache.spark.{ListenerBusAccess, SparkConf}
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}

import org.apache.spark.sql.{DataFrame, Encoders}
import org.apache.spark.sql.functions.{col, substring}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.storage.StorageLevel

import org.specs2.mutable.Specification

import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException

import com.snowplowanalytics.snowplow.analytics.scalasdk.Event
import com.snowplowanalytics.snowplow.badrows.BadRow
import com.snowplowanalytics.snowplow.eventsmanifest.{EventsManifest, EventsManifestConfig}

import com.snowplowanalytics.snowplow.rdbloader.common.config.TransformerConfig.Validations
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.good.EventDeduplicationSpec
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.spark.InMemoryEventManifest
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.spark.singleton.DuplicateStorageSingleton

class NaturalDeduplicationSpec extends Specification with SparkSpec {
  import NaturalDeduplicationSpec._

  override def appName = "natural-deduplication"
  sequential

  private def dataFrame(lines: List[String]): DataFrame =
    spark.createDataset(lines)(Encoders.STRING).toDF("value")

  /** Records the tasks of `job` read from shuffles */
  private def shuffleRecordsRead(job: => Unit): Long = {
    val read = new AtomicLong(0L)
    val listener = new SparkListener {
      override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit =
        Option(taskEnd.taskMetrics).foreach(metrics => read.addAndGet(metrics.shuffleReadMetrics.recordsRead))
    }
    ListenerBusAccess.waitUntilEmpty(spark.sparkContext)
    spark.sparkContext.addSparkListener(listener)
    try {
      job
      ListenerBusAccess.waitUntilEmpty(spark.sparkContext)
      read.get
    } finally spark.sparkContext.removeSparkListener(listener)
  }

  /**
   * Run `test` in the session with the Spark SQL settings of `conf`, and `more`, then restore the
   * session's settings
   */
  private def withSession[A](conf: SparkConf, more: (String, String)*)(test: => A): A = {
    val settings = conf.getAll.toList.filter(_._1.startsWith("spark.sql.")) ++ more
    val keys     = (settings.map(_._1) ++ List("spark.sql.shuffle.partitions", "spark.sql.adaptive.coalescePartitions.enabled")).distinct
    val original = keys.map(key => key -> spark.conf.getAll.get(key))
    // Neither setting is left to the session, so it plans the default partition count otherwise
    keys.foreach(spark.conf.unset)
    settings.foreach { case (key, value) => spark.conf.set(key, value) }
    try test
    finally
      original.foreach {
        case (key, Some(value)) => spark.conf.set(key, value)
        case (key, None)        => spark.conf.unset(key)
      }
  }

  /**
   * The partition counts of deduplicating 20 lines, cached and uncached, read three times each
   * after an unrelated query; every read must hold all 20 lines
   */
  private def counts: List[List[Int]] = {
    val input    = dataFrame((1 to 20).toList.map(_ => withField(base, "event_id", UUID.randomUUID().toString)))
    val cached   = NaturalDeduplication.run(input, Validations(None), None, cache = true)
    val uncached = NaturalDeduplication.run(input, Validations(None), None, cache = false)
    val _        = input.groupBy(substring(col("value"), 1, 1)).count().collect()
    def read = List(cached, uncached).map(_.rows.mapPartitions(rows => Iterator(rows.size)).collect().toList)
    val reads = List(read, read, read)
    cached.release()
    reads.foreach(read => require(read.map(_.sum) == List(20, 20), s"Lost lines: $read"))
    reads.map(_.map(_.length))
  }

  private def deduplicate(
    lines: List[String],
    validations: Validations                     = Validations(None),
    eventsManifest: Option[EventsManifestConfig] = None,
    cache: Boolean                               = false
  ): (List[(String, String)], List[String]) = {
    val result = NaturalDeduplication.run(dataFrame(lines), validations, eventsManifest, cache)
    val rows   = result.rows.collect().toList
    result.release()
    // Lines that passed the screen carry their event_id; those that failed it carry none
    val (checked, unchecked) = rows.partition(_._2 != null)
    (checked.map { case (line, _, error) => (line, error) }, unchecked.map(_._1))
  }

  "NaturalDeduplication's field positions" should {
    "match the analytics SDK's own TSV serialization" in {
      val eventId = UUID.randomUUID()
      val event = Event
        .minimal(eventId, Instant.parse("2026-01-01T00:00:01Z"), "v_collector", "v_etl")
        .copy(
          etl_tstamp          = Some(Instant.parse("2026-01-01T00:00:05Z")),
          derived_tstamp      = Some(Instant.parse("2026-01-01T00:00:02Z")),
          dvce_created_tstamp = Some(Instant.parse("2026-01-01T00:00:03Z")),
          dvce_sent_tstamp    = Some(Instant.parse("2026-01-01T00:00:04Z")),
          refr_dvce_tstamp    = Some(Instant.parse("2026-01-01T00:00:06Z")),
          true_tstamp         = Some(Instant.parse("2026-01-01T00:00:07Z")),
          event_fingerprint   = Some("a-fingerprint")
        )
      val fields = event.toTsv.split("\t", -1)

      val fieldCount  = fields.length mustEqual NaturalDeduplication.ExpectedFieldCount
      val id          = fields(NaturalDeduplication.EventIdIndex) mustEqual eventId.toString
      val fingerprint = fields(NaturalDeduplication.FingerprintIndex) mustEqual "a-fingerprint"
      val etl = NaturalDeduplication.sdkTimestamp(fields(NaturalDeduplication.EtlTstampIndex)) must beRight(
        Option(Instant.parse("2026-01-01T00:00:05Z"))
      )
      // collector, derived, dvce_created, dvce_sent, etl, refr_dvce, true: the order ShredderValidations checks them in
      val timestamps = NaturalDeduplication.ValidatedTimestampIndices.map(i => NaturalDeduplication.sdkTimestamp(fields(i))) mustEqual
        List(1, 2, 3, 4, 5, 6, 7).map(s => Right(Some(Instant.parse(f"2026-01-01T00:00:$s%02dZ"))))

      fieldCount.and(id).and(fingerprint).and(etl).and(timestamps)
    }
  }

  "NaturalDeduplication.readLines" should {
    "yield the same lines as sc.textFile for the transformer's inputs" in {
      val folder = Files.folder(
        "plain" -> List(base, "", withField(base, "user_ipaddress", "1.2.3.x"), "not\ta\tvalid\tline", unicode),
        "crlf" -> List(
          s"$base\r",
          s"${withField(base, "user_ipaddress", "4.5.6.x")}\r",
          s"${withField(unicode, "user_ipaddress", "4.5.6.y")}\r"
        ),
        "_SUCCESS" -> Nil,
        ".hidden" -> List("never read")
      )
      Files.gzip(
        new File(folder, "compressed.gz"),
        List(base, withField(base, "user_ipaddress", "7.8.9.x"), withField(unicode, "user_ipaddress", "7.8.9.y"))
      )

      val fromSql = NaturalDeduplication.readLines(spark, folder.toURI.toString).as(Encoders.STRING).collect().toList
      val fromRdd = spark.sparkContext.textFile(folder.toURI.toString).collect().toList

      val unicodeKept = fromSql.filter(_.contains(unicodeTitle)) must haveSize(3)

      (fromSql.sorted mustEqual fromRdd.sorted).and(fromSql must haveSize(11)).and(unicodeKept)
    }
  }

  "NaturalDeduplication.run" should {
    "keep the duplicate with the earliest etl_tstamp" in {
      val earlier = withField(withField(unicode, "etl_tstamp", "2016-11-27 08:46:39.000"), "user_ipaddress", "1.1.1.x")
      val later   = withField(base, "etl_tstamp", "2016-11-27 08:46:41.000")

      deduplicate(List(later, earlier, later)) mustEqual ((List((earlier, null)), Nil))
    }

    "keep a duplicate with no etl_tstamp over one that has it" in {
      val missing = withField(withField(base, "etl_tstamp", ""), "user_ipaddress", "1.1.1.x")
      val present = withField(base, "etl_tstamp", "2016-11-27 08:46:39.000")

      deduplicate(List(present, missing)) mustEqual ((List((missing, null)), Nil))
    }

    "keep the first of two duplicates with equal etl_tstamps" in {
      val second = withField(base, "user_ipaddress", "1.1.1.x")

      deduplicate(List(base, second)) mustEqual ((List((base, null)), Nil))
    }

    "never merge events without an event_fingerprint" in {
      val first  = withField(base, "event_fingerprint", "")
      val second = withField(first, "user_ipaddress", "1.1.1.x")

      val (checked, unchecked) = deduplicate(List(first, second))
      (checked.map(_._1) must containTheSameElementsAs(List(first, second))).and(unchecked must beEmpty)
    }

    "merge event_ids that differ only in case, as the analytics SDK reads them as one UUID" in {
      val upper = withField(base, "event_id", eventIdOf(base).toUpperCase)

      deduplicate(List(base, upper))._1 must haveSize(1)
    }

    "keep an earlier duplicate failing minimumTimestamp out of the grouping" in {
      val failing = withField(withField(base, "etl_tstamp", "2016-11-27 08:46:39.000"), "dvce_created_tstamp", "2016-11-27 06:00:00.000")
      val later   = withField(base, "etl_tstamp", "2016-11-27 08:46:41.000")

      val withMinimum = deduplicate(List(failing, later), Validations(Some(Instant.parse("2016-11-27T07:00:00Z"))))
      val noMinimum   = deduplicate(List(failing, later))

      (withMinimum mustEqual ((List((later, null)), List(failing))))
        .and(noMinimum mustEqual ((List((failing, null)), Nil)))
    }

    "keep a line with the wrong number of fields out of the grouping" in {
      val truncated = withField(base, "etl_tstamp", "2016-11-27 08:46:39.000").split("\t", -1).dropRight(1).mkString("\t")

      deduplicate(List(truncated, base)) mustEqual ((List((base, null)), List(truncated)))
    }

    "keep lines whose event_id or timestamps the analytics SDK cannot read out of the grouping" in {
      val badId        = withField(base, "event_id", "not-a-uuid")
      val badTimestamp = withField(base, "derived_tstamp", "yesterday")
      val noCollector  = withField(base, "collector_tstamp", "")

      val (checked, unchecked) = deduplicate(List(badId, badTimestamp, noCollector, base))
      (checked mustEqual List((base, null))).and(unchecked must containTheSameElementsAs(List(badId, badTimestamp, noCollector)))
    }

    "group lines that will fail to parse into one, when they have the expected shape" in {
      val unparseable = withField(base, "doc_width", "wide")

      deduplicate(List(unparseable, unparseable)) mustEqual ((List((unparseable, null)), Nil))
    }

    "carry the canonical event_id of each line that passed the screen, for synthetic deduplication" in {
      val upper     = withField(base, "event_id", eventIdOf(base).toUpperCase)
      val truncated = base.split("\t", -1).dropRight(1).mkString("\t")

      val rows =
        NaturalDeduplication.run(dataFrame(List(upper, truncated)), Validations(None), None, cache = false).rows.collect().toList

      rows must containTheSameElementsAs(List((upper, eventIdOf(base), null), (truncated, null, null)))
    }

    "treat an etl_tstamp too far from the epoch to count in microseconds as missing" in {
      val farFuture = withField(withField(base, "etl_tstamp", "+300000-01-01 00:00:00.000"), "user_ipaddress", "1.1.1.x")
      val present   = withField(base, "etl_tstamp", "2016-11-27 08:46:39.000")

      deduplicate(List(present, farFuture)) mustEqual ((List((farFuture, null)), Nil))
    }

    "cache the deduplicated lines only when asked to" in {
      val cached   = NaturalDeduplication.run(dataFrame(List(base)), Validations(None), None, cache = true)
      val uncached = NaturalDeduplication.run(dataFrame(List(base)), Validations(None), None, cache = false)

      val levels =
        (cached.dataset.storageLevel mustNotEqual StorageLevel.NONE).and(uncached.dataset.storageLevel mustEqual StorageLevel.NONE)
      cached.release()
      levels
    }

    "shuffle into the partitions spark.default.parallelism gives, cached or not, through the application's defaults" in {
      val conf     = new SparkConf(false).set("spark.default.parallelism", "7")
      val origins  = Main.setSqlShuffleDefaults(conf)
      val settings = withSession(conf)(counts)

      (origins mustEqual List(
        "spark.sql.shuffle.partitions" -> "derived from spark.default.parallelism",
        "spark.sql.adaptive.coalescePartitions.enabled" -> "derived, so that the shuffle keeps its partition count"
      )).and(settings must contain(be_==(List(7, 7))).forall)
    }

    "respect an explicitly set spark.sql.shuffle.partitions over spark.default.parallelism" in {
      val conf = new SparkConf(false)
        .set("spark.default.parallelism", "7")
        .set("spark.sql.shuffle.partitions", "5")
      val origins  = Main.setSqlShuffleDefaults(conf)
      val settings = withSession(conf)(counts)

      (origins.head mustEqual ("spark.sql.shuffle.partitions" -> "set explicitly"))
        .and(conf.get("spark.sql.shuffle.partitions") mustEqual "5")
        .and(settings must contain(be_==(List(5, 5))).forall)
    }

    "leave both settings to Spark when neither spark.sql.shuffle.partitions nor spark.default.parallelism is set" in {
      val unset   = new SparkConf(false)
      val origins = Main.setSqlShuffleDefaults(unset)

      (origins mustEqual List(
        "spark.sql.shuffle.partitions" -> "Spark's default, as spark.default.parallelism is not set",
        "spark.sql.adaptive.coalescePartitions.enabled" -> "Spark's default, as neither spark.sql.shuffle.partitions nor spark.default.parallelism is set"
      )).and(unset.contains("spark.sql.shuffle.partitions") must beFalse)
        .and(unset.contains("spark.sql.adaptive.coalescePartitions.enabled") must beFalse)
    }

    "turn coalescing off for an explicitly set spark.sql.shuffle.partitions, and respect an explicit coalescing setting" in {
      val partitions = new SparkConf(false).set("spark.sql.shuffle.partitions", "5")
      val explicit = new SparkConf(false)
        .set("spark.default.parallelism", "7")
        .set("spark.sql.adaptive.coalescePartitions.enabled", "true")
      val origins = (Main.setSqlShuffleDefaults(partitions), Main.setSqlShuffleDefaults(explicit))

      (origins._1.last mustEqual ("spark.sql.adaptive.coalescePartitions.enabled" -> "derived, so that the shuffle keeps its partition count"))
        .and(origins._2.last mustEqual ("spark.sql.adaptive.coalescePartitions.enabled" -> "set explicitly"))
        .and(partitions.get("spark.sql.adaptive.coalescePartitions.enabled") mustEqual "false")
        .and(explicit.get("spark.sql.adaptive.coalescePartitions.enabled") mustEqual "true")
    }

    "combine a hot key on the map side, shipping at most one row per input partition" in {
      val copies = spark.createDataset(spark.sparkContext.parallelize(List.fill(1000)(base), 4))(Encoders.STRING).toDF("value")

      val shuffled = shuffleRecordsRead {
        val result = NaturalDeduplication.run(copies, Validations(None), None, cache = false)
        val _      = result.rows.count()
      }
      val plan      = NaturalDeduplication.run(copies, Validations(None), None, cache = false).dataset.queryExecution.executedPlan
      val exchanges = new AdaptiveSparkPlanHelper {}.collect(plan) { case exchange: ShuffleExchangeExec => exchange }

      (shuffled must beBetween(1L, 4L))
        .and(exchanges must haveSize(1))
        .and(exchanges.head.child.toString must contain("partial_min_by"))
    }

    "persist the deduplicated lines to disk with every class Kryo needs registered" in {
      val onDisk = NaturalDeduplication
        .run(dataFrame(List(base, unicode, withField(base, "event_fingerprint", ""))), Validations(None), None, cache = false)
        .dataset
        .persist(StorageLevel.DISK_ONLY)

      val count = onDisk.count() mustEqual 2L
      val again = onDisk.collect().map(_._1).toList must containTheSameElementsAs(List(base, withField(base, "event_fingerprint", "")))
      onDisk.unpersist()
      count.and(again)
    }
  }

  "NaturalDeduplication.run with an events manifest" should {
    val manifestConfig = EventsManifestConfig.DynamoDb(None, "local", None, "eu-central-1", "local-table")
    val manifest       = DuplicateStorageSingleton.get(Some(manifestConfig)).get.asInstanceOf[InMemoryEventManifest]

    val batchTstamp   = "2016-11-27 08:46:39.000"
    val previousBatch = Instant.parse("2016-11-26T08:00:00Z")
    val seenBefore    = withField(withField(base, "event_id", UUID.randomUUID().toString), "etl_tstamp", batchTstamp)
    val interrupted   = withField(withField(base, "event_id", UUID.randomUUID().toString), "etl_tstamp", batchTstamp)
    val unique        = withField(base, "etl_tstamp", "2016-11-27 08:46:41.000")
    val noFingerprint = withField(withField(base, "event_id", UUID.randomUUID().toString), "event_fingerprint", "")
    // Fails the screen, so neither its etl_tstamp nor its event reaches the manifest
    val earlierButShort = withField(base, "etl_tstamp", "2016-11-27 08:00:00.000").split("\t", -1).dropRight(1).mkString("\t")

    "drop lines the manifest has seen in an earlier batch and keep the rest, stamped with the batch's earliest etl_tstamp" in {
      manifest.deleteEvents()
      manifest.put(UUID.fromString(eventIdOf(seenBefore)), fingerprint, previousBatch)
      manifest.put(UUID.fromString(eventIdOf(interrupted)), fingerprint, Instant.parse("2016-11-27T08:46:39Z"))

      val (checked, unchecked) = deduplicate(
        List(seenBefore, interrupted, unique, unique, noFingerprint, earlierButShort),
        eventsManifest = Some(manifestConfig),
        cache          = true
      )

      val kept     = checked must containTheSameElementsAs(List((interrupted, null), (unique, null), (noFingerprint, null)))
      val screened = unchecked mustEqual List(earlierButShort)
      val stamped =
        manifest.events((UUID.fromString(eventIdOf(unique)), fingerprint)) mustEqual Instant.parse("2016-11-27T08:46:39Z").getEpochSecond
      val noPrint   = manifest.events.keys.filter(_._1 == UUID.fromString(eventIdOf(noFingerprint))).map(_._2) must not(contain(""))
      val allStored = manifest.events must haveSize(4)

      kept.and(screened).and(stamped).and(noPrint).and(allStored)
    }
  }

  "Deduplication.crossBatch" should {
    val eventId = UUID.randomUUID()
    def failingWith(e: Throwable): Option[EventsManifest] =
      Some(new EventsManifest {
        def put(
          eventId: UUID,
          eventFingerprint: String,
          etlTstamp: Instant
        ): Boolean = throw e
      })

    "report a manifest failure for the caller to make a bad row of" in {
      val result = Deduplication.crossBatch(eventId, Some(fingerprint), Instant.now(), failingWith(new RuntimeException("boom")))
      val badRow = Deduplication.crossBatchBadRow(Event.minimal(eventId, Instant.now(), "v_collector", "v_etl"), "boom")

      (result must beLeft("boom")).and(badRow must beAnInstanceOf[BadRow.LoaderRuntimeError])
    }

    "abort on exceeded provisioned throughput" in {
      val throttled = ProvisionedThroughputExceededException.builder().message("slow down").build()

      Deduplication.crossBatch(eventId, Some(fingerprint), Instant.now(), failingWith(throttled)) must throwA[
        ProvisionedThroughputExceededException
      ]
    }

    "treat every event as unique when there is no manifest" in {
      Deduplication.crossBatch(eventId, None, Instant.now(), None) must beRight(true)
    }
  }
}

object NaturalDeduplicationSpec {

  private val FieldNames: List[String] =
    Event.minimal(new UUID(0L, 0L), Instant.EPOCH, "", "").ordered.map(_._1)

  /** A valid enriched event with an event_fingerprint and an etl_tstamp */
  val base: String = EventDeduplicationSpec.lines(0)

  val unicodeTitle: String = "日本語のページ 🚀"

  /** `base` with Unicode in its page_title, so the same event as `base` */
  val unicode: String = withField(base, "page_title", unicodeTitle)

  val fingerprint: String = base.split("\t", -1)(FieldNames.indexOf("event_fingerprint"))

  def eventIdOf(line: String): String = line.split("\t", -1)(FieldNames.indexOf("event_id"))

  /** The line with one field, named as in the analytics SDK, replaced */
  def withField(
    line: String,
    name: String,
    value: String
  ): String = {
    val index = FieldNames.indexOf(name)
    require(index >= 0, s"No field $name")
    line.split("\t", -1).updated(index, value).mkString("\t")
  }

  object Files {
    def folder(files: (String, List[String])*): File = {
      val dir = File.createTempFile("natural-deduplication-", "")
      dir.delete()
      dir.mkdirs()
      files.foreach { case (name, lines) =>
        write(new FileOutputStream(new File(dir, name)), lines)
      }
      dir
    }

    def gzip(file: File, lines: List[String]): Unit =
      write(new GZIPOutputStream(new FileOutputStream(file)), lines)

    private def write(out: java.io.OutputStream, lines: List[String]): Unit = {
      val writer = new OutputStreamWriter(out, StandardCharsets.UTF_8)
      lines.foreach(line => writer.write(s"$line\n"))
      writer.close()
    }
  }
}
