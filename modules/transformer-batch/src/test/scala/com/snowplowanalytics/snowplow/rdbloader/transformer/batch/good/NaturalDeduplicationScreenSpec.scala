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

import io.circe.parser.parse

import org.specs2.mutable.Specification

import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.{Config, ShredJobSpec}
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.NaturalDeduplicationSpec.{base, eventIdOf, withField}

/**
 * Natural duplicates where one of them fails, run through the whole job: the failing one becomes a
 * bad row of its own, and never takes its good duplicate with it.
 */
class NaturalDeduplicationScreenSpec extends Specification with ShredJobSpec {
  import ShredJobSpec._

  override def appName = "natural-deduplication-screen"
  sequential

  private val naturalOnly = Config.Deduplication(synthetic = Config.Deduplication.Synthetic.None, natural = true)

  private def ipAddresses(dirs: OutputDirs): List[String] =
    readPartFile(dirs.goodRows, AtomicFolder).toList.flatMap(_._1).map(_.split("\t", -1).apply(13))

  private def badRowSchemas(dirs: OutputDirs): List[String] =
    readPartFile(dirs.badRows).toList
      .flatMap(_._1)
      .map(row => parse(row).toOption.flatMap(_.hcursor.get[String]("schema").toOption).getOrElse(row))

  "A job provided with natural duplicates, the earlier of which fails minimumTimestamp" should {
    val testOutputDirs = OutputDirs(randomFile("output"))
    val failing = withField(
      withField(withField(base, "etl_tstamp", "2016-11-27 08:46:39.000"), "dvce_created_tstamp", "2016-11-27 06:00:00.000"),
      "user_ipaddress",
      "1.1.1.x"
    )
    val later = withField(base, "etl_tstamp", "2016-11-27 08:46:41.000")
    runShredJob(
      Lines(failing, later),
      outputDirs       = Some(testOutputDirs),
      deduplication    = naturalOnly,
      minimumTimestamp = "2016-11-27T07:00:00Z"
    )

    "keep the later duplicate as a good event" in {
      ipAddresses(testOutputDirs) mustEqual List("185.124.153.x")
    }

    "make the earlier duplicate a bad row" in {
      badRowSchemas(testOutputDirs) mustEqual List("iglu:com.snowplowanalytics.snowplow.badrows/generic_error/jsonschema/1-0-0")
    }
  }

  "A job provided with natural duplicates, the earlier of which has the wrong number of fields" should {
    val testOutputDirs = OutputDirs(randomFile("output"))
    val truncated      = withField(base, "etl_tstamp", "2016-11-27 08:46:39.000").split("\t", -1).dropRight(1).mkString("\t")
    runShredJob(Lines(truncated, base), outputDirs = Some(testOutputDirs), deduplication = naturalOnly)

    "keep the well-formed duplicate as a good event" in {
      ipAddresses(testOutputDirs) mustEqual List("185.124.153.x")
    }

    "make the truncated line a bad row" in {
      badRowSchemas(testOutputDirs) mustEqual List("iglu:com.snowplowanalytics.snowplow.badrows/loader_parsing_error/jsonschema/2-0-0")
    }
  }

  "A job provided with two identical natural duplicates that fail to parse" should {
    val testOutputDirs = OutputDirs(randomFile("output"))
    val unparseable    = withField(base, "doc_width", "wide")
    runShredJob(Lines(unparseable, unparseable), outputDirs = Some(testOutputDirs), deduplication = naturalOnly)

    "write no good event" in {
      ipAddresses(testOutputDirs) must beEmpty
    }

    "write one bad row for the two of them" in {
      badRowSchemas(testOutputDirs) mustEqual List("iglu:com.snowplowanalytics.snowplow.badrows/loader_parsing_error/jsonschema/2-0-0")
    }
  }

  "A job provided with natural duplicates, one of which has no etl_tstamp" should {
    val testOutputDirs = OutputDirs(randomFile("output"))
    val missing        = withField(withField(base, "etl_tstamp", ""), "user_ipaddress", "1.1.1.x")
    val present        = withField(base, "etl_tstamp", "2016-11-27 08:46:39.000")
    runShredJob(Lines(present, missing), outputDirs = Some(testOutputDirs), deduplication = naturalOnly)

    "keep the one with no etl_tstamp" in {
      ipAddresses(testOutputDirs) mustEqual List("1.1.1.x")
    }

    "not write any bad row JSONs" in {
      testOutputDirs.badRows must beEmptyDir
    }
  }

  "A job deduplicating naturally with Join synthetic deduplication, given bad lines" should {
    val testOutputDirs = OutputDirs(randomFile("output"))
    val join           = Config.Deduplication(synthetic = Config.Deduplication.Synthetic.Join, natural = true)
    // Same event_id as base, different fingerprint: a synthetic duplicate
    val synthetic = withField(withField(base, "event_fingerprint", "another-fingerprint"), "user_ipaddress", "1.1.1.x")
    val truncated = base.split("\t", -1).dropRight(1).mkString("\t")
    val unparseable = (1 to 3).toList.map { _ =>
      withField(withField(base, "event_id", UUID.randomUUID().toString), "doc_width", "wide")
    }
    runShredJob(Lines(base :: synthetic :: truncated :: unparseable: _*), outputDirs = Some(testOutputDirs), deduplication = join)

    val good = readPartFile(testOutputDirs.goodRows, AtomicFolder).toList.flatMap(_._1).map(_.split("\t", -1))

    "keep both synthetic duplicates, each with a new event_id" in {
      (good.map(_(13)) must containTheSameElementsAs(List("185.124.153.x", "1.1.1.x")))
        .and(good.map(_(6)).distinct must haveSize(2))
        .and(good.map(_(6)) must not(contain(eventIdOf(base))))
    }

    "write a bad row for each line that fails to parse" in {
      badRowSchemas(testOutputDirs) mustEqual
        List.fill(4)("iglu:com.snowplowanalytics.snowplow.badrows/loader_parsing_error/jsonschema/2-0-0")
    }
  }
}
