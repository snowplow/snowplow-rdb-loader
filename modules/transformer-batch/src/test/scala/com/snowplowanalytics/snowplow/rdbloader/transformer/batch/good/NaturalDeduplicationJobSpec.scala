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
package com.snowplowanalytics.snowplow.rdbloader.transformer.batch.good

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong

import scala.jdk.CollectionConverters._

import org.apache.spark.ListenerBusAccess
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerTaskEnd, StageInfo}
import org.apache.spark.storage.RDDInfo

import org.specs2.mutable.Specification

import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.{Deduplication, ShredJobSpec}
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.NaturalDeduplicationSpec.{base, unicode, withField}

/**
 * What a whole job leaves behind in Spark when it deduplicates naturally.
 *
 * Only `transformerBatch` runs these specs, so they hold on its Spark 3.5; `transformerBatchDocker`
 * builds against Spark 4 but runs no tests.
 */
class NaturalDeduplicationJobSpec extends Specification with ShredJobSpec {
  import ShredJobSpec._

  override def appName = "natural-deduplication-job"
  sequential

  /** Input records the job's tasks read, from the input folder rather than from a shuffle */
  private def recordsRead(job: => Unit): Long = {
    val read = new AtomicLong(0L)
    val listener = new SparkListener {
      override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit =
        Option(taskEnd.taskMetrics).foreach(metrics => read.addAndGet(metrics.inputMetrics.recordsRead))
    }
    ListenerBusAccess.waitUntilEmpty(spark.sparkContext)
    spark.sparkContext.addSparkListener(listener)
    try {
      job
      ListenerBusAccess.waitUntilEmpty(spark.sparkContext)
      read.get
    } finally spark.sparkContext.removeSparkListener(listener)
  }

  /** Every stage of the jobs `job` runs, skipped stages included */
  private def stagesOf(job: => Unit): List[StageInfo] = {
    val stages = new ConcurrentLinkedQueue[StageInfo]()
    val listener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit =
        jobStart.stageInfos.foreach(stages.add)
    }
    ListenerBusAccess.waitUntilEmpty(spark.sparkContext)
    spark.sparkContext.addSparkListener(listener)
    try {
      job
      ListenerBusAccess.waitUntilEmpty(spark.sparkContext)
      stages.asScala.toList
    } finally spark.sparkContext.removeSparkListener(listener)
  }

  /** Spark SQL's exchange, and the read adaptive execution puts over it */
  private val SqlShuffleScopes = Set("Exchange", "AQEShuffleRead")

  /**
   * The RDDs that read a shuffle: those with a parent in another stage. Each has the scope of the
   * operation that made it, which `setName` does not change: one of `SqlShuffleScopes` when Spark
   * SQL made it, or an RDD method such as `reduceByKey`.
   */
  private def shuffleReads(stages: List[StageInfo]): List[RDDInfo] =
    stages
      .flatMap { stage =>
        val inStage = stage.rddInfos.map(_.id).toSet
        stage.rddInfos.filter(_.parentIds.exists(parent => !inStage(parent)))
      }
      .map(rdd => rdd.id -> rdd)
      .toMap
      .values
      .toList

  private val Why =
    "Natural deduplication must run in Spark SQL over raw lines and parse only afterwards. Spark sizes the " +
      "JVM objects an RDD shuffle, aggregation or cache holds by sampling them, and on partitions whose event " +
      "sizes have a heavy tail it underestimates them, so executors run out of memory instead of spilling. "

  /**
   * The scopes Spark SQL gives the RDD that holds a cached Dataset's rows, as bytes it counts
   * exactly: the in-memory scan's, or, when the cached plan runs under adaptive execution, the
   * cached plan's own. Spark SQL only gives a scope to the RDDs it makes while running a plan, so
   * an RDD cached by the job itself has neither.
   */
  private val SqlCacheScopes = Set("InMemoryTableScan", "AdaptiveSparkPlan")

  private def inSqlCache(rdd: RDDInfo): Boolean =
    rdd.storageLevel.isValid && rdd.scope.exists(scope => SqlCacheScopes.contains(scope.name))

  /** RDDs persisted other than by the Spark SQL cache, with why that fails */
  private def persistedOutsideSqlCache(rdds: List[RDDInfo]) = {
    val persisted = rdds
      .filter(rdd => rdd.storageLevel.isValid && !inSqlCache(rdd))
      .map(rdd => s"${rdd.name.takeWhile(_ != '\n')} (${rdd.callSite}, scope ${rdd.scope.fold("none")(_.name)})")
      .distinct
    val why = Why + s"Only Spark SQL may cache, in its own scopes. Found persisted: " + persisted.mkString("; ")
    persisted.aka(why)
  }

  /** RDDs persisted by the Spark SQL cache */
  private def sqlCaches(rdds: List[RDDInfo]): List[Int] =
    rdds.filter(inSqlCache).map(_.id).distinct

  // Events with and without an event_fingerprint, a natural duplicate, a line that fails the
  // screen and one that passes it but fails to parse
  private val lines: List[String] = {
    val distinct = (1 to 196).toList.map(_ => withField(base, "event_id", UUID.randomUUID().toString))
    val noFingerprint = (1 to 2).toList.map { _ =>
      withField(withField(base, "event_id", UUID.randomUUID().toString), "event_fingerprint", "")
    }
    val truncated   = base.split("\t", -1).dropRight(1).mkString("\t")
    val unparseable = withField(withField(base, "event_id", UUID.randomUUID().toString), "doc_width", "wide")
    unicode :: base :: distinct ++ noFingerprint ++ List(truncated, unparseable)
  }

  "A job deduplicating naturally with the default configuration" should {
    val testOutputDirs = OutputDirs(randomFile("output"))
    val read           = recordsRead { val _ = runShredJob(Lines(lines: _*), outputDirs = Some(testOutputDirs)) }

    "scan its input only once" in {
      (lines must haveSize(202)).and(read mustEqual lines.size.toLong)
    }
  }

  "A job deduplicating naturally" should {
    val testOutputDirs = OutputDirs(randomFile("output"))
    val stages         = stagesOf { val _ = runShredJob(Lines(lines: _*), outputDirs = Some(testOutputDirs)) }
    val rdds           = stages.flatMap(_.rddInfos)

    val (sqlExchanges, rddShuffles) = shuffleReads(stages).partition(_.scope.exists(scope => SqlShuffleScopes.contains(scope.name)))
    val unexpected = rddShuffles.filterNot(_.name == Deduplication.SyntheticIdCounts).map { rdd =>
      s"${rdd.name.takeWhile(_ != '\n')} (${rdd.callSite}, scope ${rdd.scope.fold("none")(_.name)})"
    }

    "deduplicate in a Spark SQL exchange, with no RDD shuffle but synthetic deduplication's over event_ids" in {
      val why = Why + s"Only the shuffle named ${Deduplication.SyntheticIdCounts}, which carries event_ids, " +
        "may be an RDD shuffle. Found: "
      (unexpected.aka(why + unexpected.mkString("; ")) must beEmpty)
        .and(sqlExchanges must not(beEmpty))
        .and(rddShuffles.map(_.name) must contain(Deduplication.SyntheticIdCounts))
    }

    "persist no RDD" in {
      (persistedOutsideSqlCache(rdds) must beEmpty).and(sqlCaches(rdds) must beEmpty)
    }
  }

  "A job deduplicating naturally with its result cached" should {
    spark.catalog.clearCache()
    val testOutputDirs = OutputDirs(randomFile("output"))
    val rdds = stagesOf {
      val _ = runShredJob(Lines(lines: _*), crossBatchDedupe = true, outputDirs = Some(testOutputDirs))
    }.flatMap(_.rddInfos)

    "persist no RDD but the Spark SQL cache of the deduplicated lines" in {
      (persistedOutsideSqlCache(rdds) must beEmpty).and(sqlCaches(rdds) must haveSize(1))
    }

    "leave nothing cached once the folder is written" in {
      spark.sharedState.cacheManager.isEmpty must beTrue
    }

    "leave no RDD persisted" in {
      spark.sparkContext.getPersistentRDDs must beEmpty
    }
  }
}
