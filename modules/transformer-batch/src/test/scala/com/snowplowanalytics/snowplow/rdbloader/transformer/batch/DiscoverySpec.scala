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

import com.snowplowanalytics.snowplow.rdbloader.common.cloud.BlobStorage
import java.time.Instant
import java.util.concurrent.TimeUnit

import scala.concurrent.Await
import scala.concurrent.duration._
import BlobStorage.Folder
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.Config.RunInterval

import org.specs2.mutable.Specification

class DiscoverySpec extends Specification {

  val enrichedFolder: Folder = Folder.coerce("s3://enriched_path1/enriched_path2/")
  val shreddedFolder: Folder = Folder.coerce("s3://shredded_path1/shredded_path2/")

  "Discovery.getState" should {
    "return unshredded folders correctly" in {
      def listDirs(f: Folder): List[Folder] = f match {
        case `enrichedFolder` => List("enriched1", "enriched2", "enriched3").map(f.append)
        case `shreddedFolder` => List("shredded1", "shredded2", "shredded3").map(f.append)
      }

      val expectedUnshredded = List(
        s"enriched1",
        s"enriched2",
        s"enriched3"
      ).map(enrichedFolder.append)

      val (incomplete, unshredded) = getState(enrichedFolder, shreddedFolder, listDirs)

      unshredded must beEqualTo(expectedUnshredded)
      incomplete must beEqualTo(List.empty)
    }

    "return unshredded and incomplete folders correctly" in {
      def listDirs(f: Folder): List[Folder] = f match {
        case `enrichedFolder` =>
          List("enriched1", "enriched2", "enriched3", "common-incomplete1", "common-incomplete2", "common").map(f.append)
        case `shreddedFolder` =>
          List("shredded1", "shredded2", "shredded3", "common-incomplete1", "common-incomplete2", "common").map(f.append)
      }

      val expectedUnshredded = List(
        s"enriched1",
        s"enriched2",
        s"enriched3"
      ).map(enrichedFolder.append)

      val expectedIncomplete = List(
        s"common-incomplete1",
        s"common-incomplete2"
      ).map(enrichedFolder.append)

      val (incomplete, unshredded) = getState(enrichedFolder, shreddedFolder, listDirs)

      unshredded must beEqualTo(expectedUnshredded)
      incomplete must beEqualTo(expectedIncomplete)
    }

    "return folders correctly according to given interval" in {
      def listDirs(f: Folder): List[Folder] = f match {
        case `enrichedFolder` =>
          List(
            "run=2021-09-05-13-00-27",
            "run=2021-09-06-13-00-27",
            "run=2021-09-07-13-41-27",
            "run=2021-09-08-13-41-27",
            "run=2021-09-09-13-41-27",
            "run=2021-09-10-13-41-27",
            "run=2021-09-11-13-41-27"
          ).map(f.append)
        case `shreddedFolder` =>
          List(
            "run=2021-09-01-13-41-27",
            "run=2021-09-02-13-41-27",
            "run=2021-09-03-13-41-27",
            "run=2021-09-04-13-41-27",
            "run=2021-09-06-13-00-27"
          ).map(f.append)
      }
      val expectedUnshredded = List(
        s"run=2021-09-07-13-41-27",
        s"run=2021-09-08-13-41-27",
        s"run=2021-09-09-13-41-27"
      ).map(enrichedFolder.append)

      val start                    = Instant.parse("2021-09-06T13:15:00.00Z")
      val end                      = Instant.parse("2021-09-10T13:15:00.00Z")
      val runInterval              = RunInterval(Some(RunInterval.IntervalInstant(start)), None, Some(RunInterval.IntervalInstant(end)))
      val (incomplete, unshredded) = getState(enrichedFolder, shreddedFolder, listDirs, runInterval)

      incomplete must beEqualTo(List.empty)
      unshredded must beEqualTo(expectedUnshredded)
    }

    "return folders correctly according to given interval when there are incomplete folder" in {
      def listDirs(f: Folder): List[Folder] = f match {
        case `enrichedFolder` =>
          List(
            "run=2021-08-05-12-41-27",
            "run=2021-08-05-13-41-27",
            "run=2021-08-06-13-41-27",
            "run=2021-08-07-13-41-27",
            "run=2021-08-08-13-41-27",
            "run=2021-08-09-13-41-27",
            "run=2021-08-11-13-41-27",
            "run=2021-08-12-13-41-27",
            "run=2021-08-12-14-41-27"
          ).map(f.append)
        case `shreddedFolder` =>
          List(
            "run=2021-08-01-13-41-27",
            "run=2021-08-02-13-41-27",
            "run=2021-08-03-13-41-27",
            "run=2021-08-04-13-41-27",
            "run=2021-08-05-12-41-27",
            "run=2021-08-05-13-41-27"
          ).map(f.append)
      }
      val expectedUnshredded = List(
        s"run=2021-08-06-13-41-27",
        s"run=2021-08-07-13-41-27",
        s"run=2021-08-08-13-41-27",
        s"run=2021-08-09-13-41-27"
      ).map(enrichedFolder.append)
      val expectedIncomplete = List(
        s"run=2021-08-05-12-41-27",
        s"run=2021-08-05-13-41-27"
      ).map(enrichedFolder.append)

      val end                      = Instant.parse("2021-08-10T13:15:00.00Z")
      val runInterval              = RunInterval(None, None, Some(RunInterval.IntervalInstant(end)))
      val (incomplete, unshredded) = getState(enrichedFolder, shreddedFolder, listDirs, runInterval)

      incomplete must beEqualTo(expectedIncomplete)
      unshredded must beEqualTo(expectedUnshredded)
    }

    "ignore folders that do not have correct date format when a bound is set" in {
      def listDirs(f: Folder): List[Folder] = f match {
        case `enrichedFolder` =>
          List(
            "run=2021-08-04-10-41-27",
            "run=2021-08-04-12-41-27",
            "run=2021-08-05-12-41-27",
            "run=2021-08-05-13-41-27",
            "run=2021-08-06-13-41-27",
            "run=2021-08-07-13-41-27",
            "run=2021-08-08-13-41-27",
            "run=2021-08-09-13-41-27",
            "run=2021-08-11-13-41-27",
            "unformatted-folder1",
            "unformatted-folder2",
            "unformatted-common-1",
            "unformatted-common-2",
            "unformatted-common-incomplete-1",
            "unformatted-common-incomplete-2"
          ).map(f.append)
        case `shreddedFolder` =>
          List(
            "run=2021-08-01-13-41-27",
            "run=2021-08-02-13-41-27",
            "run=2021-08-03-13-41-27",
            "run=2021-08-04-13-41-27",
            "run=2021-08-05-12-41-27",
            "run=2021-08-05-13-41-27",
            "unformatted-common-1",
            "unformatted-common-2",
            "unformatted-common-incomplete-1",
            "unformatted-common-incomplete-2"
          ).map(f.append)
      }
      val expectedUnshredded = List(
        s"run=2021-08-07-13-41-27",
        s"run=2021-08-08-13-41-27",
        s"run=2021-08-09-13-41-27",
        s"run=2021-08-11-13-41-27"
      ).map(enrichedFolder.append)
      val expectedIncomplete = List.empty[Folder]

      val start                    = Instant.parse("2021-08-06T14:15:00.00Z")
      val runInterval              = RunInterval(Some(RunInterval.IntervalInstant(start)), None, None)
      val (incomplete, unshredded) = getState(enrichedFolder, shreddedFolder, listDirs, runInterval)

      incomplete must beEqualTo(expectedIncomplete)
      unshredded must beEqualTo(expectedUnshredded)
    }
  }

  "return folders correctly according to given interval when given since value is duration" in {
    def listDirs(f: Folder): List[Folder] = f match {
      case `enrichedFolder` =>
        List(
          "run=2021-09-05-13-00-27",
          "run=2021-09-10-13-00-27",
          "run=2021-09-11-13-41-27",
          "run=2021-09-12-13-41-27",
          "run=2021-09-13-13-41-27",
          "run=2021-09-14-13-41-27",
          "run=2021-09-15-13-41-27"
        ).map(f.append)
      case `shreddedFolder` =>
        List(
          "run=2021-08-12-13-41-27",
          "run=2021-09-05-13-00-27",
          "run=2021-09-12-13-41-27",
          "run=2021-09-14-13-41-27"
        ).map(f.append)
    }
    val expectedUnshredded = List(
      "run=2021-09-11-13-41-27",
      "run=2021-09-13-13-41-27"
    ).map(enrichedFolder.append)

    val start        = FiniteDuration(4, TimeUnit.DAYS)
    val startInstant = Instant.parse("2021-09-01T13:41:27.00Z")
    val end          = Instant.parse("2021-09-15T12:41:27.00Z")
    val now          = Instant.parse("2021-09-14T13:41:27.00Z")
    val runInterval  = RunInterval(Some(RunInterval.IntervalInstant(startInstant)), Some(start), Some(RunInterval.IntervalInstant(end)))
    val (incomplete, unshredded) = getState(enrichedFolder, shreddedFolder, listDirs, runInterval, now = now)

    incomplete must beEqualTo(List.empty)
    unshredded must beEqualTo(expectedUnshredded)
  }

  "Discovery.getState with a lower bound" should {
    val enrichedNames = List(
      "run=2021-09-01-10-00-00",
      "run=2021-09-02-10-00-00",
      "run=2021-09-03-10-00-00",
      "run=2021-09-04-10-00-00",
      "run=2021-09-05-10-00-00",
      "unformatted-folder"
    )
    val shreddedNames = List(
      "run=2021-09-01-10-00-00", // incomplete, but older than the window
      "run=2021-09-03-10-00-00", // incomplete, at exactly the since second
      "run=2021-09-04-10-00-00", // complete
      "unformatted-folder"
    )
    val since = Instant.parse("2021-09-03T10:00:00Z")
    val now   = Instant.parse("2021-09-06T10:00:00Z")

    def fixture(
      runInterval: RunInterval
    ): (List[Folder], List[Folder], Map[Folder, Option[String]], List[BlobStorage.Key]) = {
      val listing = new FakeListing({
        case `enrichedFolder` => enrichedNames.map(enrichedFolder.append)
        case `shreddedFolder` => shreddedNames.map(shreddedFolder.append)
      })
      val checked = scala.collection.mutable.ListBuffer.empty[BlobStorage.Key]
      val ke: BlobStorage.Key => Boolean = { k =>
        checked.synchronized(checked += k)
        k.contains("2021-09-04")
      }
      val (incomplete, unshredded) = Discovery.getState(enrichedFolder, shreddedFolder, runInterval, now, listing.listDirs, ke, _ => true)
      val incompleteResult         = Await.result(incomplete, 2.seconds)
      (incompleteResult, unshredded, listing.received, checked.synchronized(checked.toList))
    }

    "pass the since start-after key to both listings when sinceTimestamp is set" in {
      val (incomplete, unshredded, received, checked) =
        fixture(RunInterval(Some(RunInterval.IntervalInstant(since)), None, None))

      received must beEqualTo(
        Map(
          enrichedFolder -> Some("enriched_path2/run=2021-09-03-10-00-00"),
          shreddedFolder -> Some("shredded_path2/run=2021-09-03-10-00-00")
        )
      )
      unshredded must beEqualTo(List("run=2021-09-05-10-00-00").map(enrichedFolder.append))
      incomplete must beEqualTo(List.empty)
      checked must beEqualTo(List(shreddedFolder.append("run=2021-09-04-10-00-00").withKey(Discovery.FinalKeyName)))
    }

    "pass the since start-after key to both listings when sinceAge is set" in {
      val (incomplete, unshredded, received, checked) =
        fixture(RunInterval(None, Some(FiniteDuration(3, TimeUnit.DAYS)), None))

      received.values.toSet must beEqualTo(
        Set(Some("enriched_path2/run=2021-09-03-10-00-00"), Some("shredded_path2/run=2021-09-03-10-00-00"))
      )
      unshredded must beEqualTo(List("run=2021-09-05-10-00-00").map(enrichedFolder.append))
      incomplete must beEqualTo(List.empty)
      checked must haveSize(1)
    }

    "exclude the folder at exactly the since second, which S3 still lists" in {
      val listing = new FakeListing({ case f => List("run=2021-09-03-10-00-00", "run=2021-09-03-10-00-01").map(f.append) })
      val key     = Discovery.startAfterKey(enrichedFolder, since)

      listing.listDirs(enrichedFolder, Some(key)) must contain(enrichedFolder.append("run=2021-09-03-10-00-00"))
      Discovery.findIntervalFolders(listing.listDirs(enrichedFolder, Some(key)), Some(since), None) must beEqualTo(
        List(enrichedFolder.append("run=2021-09-03-10-00-01"))
      )
    }

    "still exclude folders after until" in {
      val until = Instant.parse("2021-09-05T00:00:00Z")
      val (_, unshredded, received, _) =
        fixture(
          RunInterval(
            Some(RunInterval.IntervalInstant(Instant.parse("2021-09-01T12:00:00Z"))),
            None,
            Some(RunInterval.IntervalInstant(until))
          )
        )

      received(enrichedFolder) must beSome("enriched_path2/run=2021-09-01-12-00-00")
      unshredded must beEqualTo(List("run=2021-09-02-10-00-00").map(enrichedFolder.append))
    }

    "list everything and consider every folder when no bound is set" in {
      val (incomplete, unshredded, received, _) = fixture(RunInterval(None, None, None))

      received must beEqualTo(Map(enrichedFolder -> None, shreddedFolder -> None))
      unshredded must beEqualTo(
        List("run=2021-09-02-10-00-00", "run=2021-09-05-10-00-00").map(enrichedFolder.append)
      )
      incomplete must beEqualTo(
        List("run=2021-09-01-10-00-00", "run=2021-09-03-10-00-00", "unformatted-folder").map(enrichedFolder.append)
      )
    }
  }

  "Discovery.findIntervalFolders" should {
    "return folders correctly according to given interval" in {
      val enrichedFolders = List(
        "run=2021-08-07-18-41-27",
        "run=2021-08-04-10-41-27",
        "run=2021-08-04-12-41-27",
        "run=2021-08-05-12-41-27",
        "run=2021-08-05-13-41-27",
        "run=2021-08-06-13-41-27",
        "run=2021-08-07-13-41-27",
        "run=2021-08-08-13-41-27",
        "run=2021-09-09-13-41-27",
        "run=2021-09-09-18-41-27",
        "run=2021-09-11-13-41-27",
        "run=2021-09-12-13-41-27",
        "run=2021-09-13-13-41-27",
        "run=2021-09-14-13-41-27"
      ).map(enrichedFolder.append)

      Discovery.findIntervalFolders(
        enrichedFolders,
        Some(Instant.parse("2021-08-05T13:15:00.00Z")),
        Some(Instant.parse("2021-09-09T14:15:00.00Z"))
      ) must beEqualTo(
        List(
          "run=2021-08-07-18-41-27",
          "run=2021-08-05-13-41-27",
          "run=2021-08-06-13-41-27",
          "run=2021-08-07-13-41-27",
          "run=2021-08-08-13-41-27",
          "run=2021-09-09-13-41-27"
        ).map(enrichedFolder.append)
      )

      Discovery.findIntervalFolders(
        enrichedFolders,
        Some(Instant.parse("2021-08-04T13:15:00.00Z")),
        Some(Instant.parse("2021-09-12T14:15:00.00Z"))
      ) must beEqualTo(
        List(
          "run=2021-08-07-18-41-27",
          "run=2021-08-05-12-41-27",
          "run=2021-08-05-13-41-27",
          "run=2021-08-06-13-41-27",
          "run=2021-08-07-13-41-27",
          "run=2021-08-08-13-41-27",
          "run=2021-09-09-13-41-27",
          "run=2021-09-09-18-41-27",
          "run=2021-09-11-13-41-27",
          "run=2021-09-12-13-41-27"
        ).map(enrichedFolder.append)
      )

      Discovery.findIntervalFolders(
        enrichedFolders,
        Some(Instant.parse("2021-08-06T14:15:00.00Z")),
        Some(Instant.parse("2021-08-07T12:15:00.00Z"))
      ) must beEqualTo(List.empty)
    }

    "drop the folders that do not have correct date format when a bound is set" in {
      val enrichedFolders = List(
        "run=2021-08-04-10-41-27",
        "run=2021-08-04-12-41-27",
        "run=2021-08-05-12-41-27",
        "run=2021-08-05-13-41-27",
        "run=2021-08-06-13-41-27",
        "2021-09-14-13-41-27",
        "2021-08-14-13-41-27",
        "run=2021-08-07-13-41-27",
        "run=2021:09:14:13:41:27",
        "run=2021:09:14:13:41:27",
        "run=2021-08-08-13-41-27",
        "unformatted-run1",
        "unformatted-run2",
        "run=2021-09-09-13-41-27",
        "run=2021-09-09-18-41-27",
        "run=2021-09-11-13-41-27",
        "run=2021-09-12-13-41-27",
        "run=2021-09-13-13-41-27",
        "run=2021-09-14-13-41-27"
      ).map(enrichedFolder.append)

      Discovery.findIntervalFolders(
        enrichedFolders,
        Some(Instant.parse("2021-08-05T13:15:00.00Z")),
        Some(Instant.parse("2021-09-09T14:15:00.00Z"))
      ) must beEqualTo(
        List(
          "run=2021-08-05-13-41-27",
          "run=2021-08-06-13-41-27",
          "run=2021-08-07-13-41-27",
          "run=2021-08-08-13-41-27",
          "run=2021-09-09-13-41-27"
        ).map(enrichedFolder.append)
      )

      Discovery.findIntervalFolders(
        enrichedFolders,
        None,
        Some(Instant.parse("2021-08-05T13:00:00.00Z"))
      ) must beEqualTo(
        List(
          "run=2021-08-04-10-41-27",
          "run=2021-08-04-12-41-27",
          "run=2021-08-05-12-41-27"
        ).map(enrichedFolder.append)
      )
    }

    "return every folder when no bound is set" in {
      val enrichedFolders = List("run=2021-08-04-10-41-27", "unformatted-run1", "run=2021:09:14:13:41:27").map(enrichedFolder.append)

      Discovery.findIntervalFolders(enrichedFolders, None, None) must beEqualTo(enrichedFolders)
    }

    "exclude empty enriched folders from unshredded list" in {
      val (_, unshredded) = getState(
        enrichedFolder,
        shreddedFolder,
        listDirs = {
          case f if f == enrichedFolder => List("enriched1", "enriched2").map(f.append)
          case _                        => Nil
        },
        folderHasContent = _.folderName != "enriched2"
      )

      unshredded must beEqualTo(List(enrichedFolder.append("enriched1")))
    }
  }

  def getState(
    enrichedFolder: Folder,
    shreddedFolder: Folder,
    listDirs: Folder => List[Folder],
    runInterval: RunInterval            = RunInterval(None, None, None),
    ke: BlobStorage.Key => Boolean      = keyExists,
    now: Instant                        = Instant.now,
    folderHasContent: Folder => Boolean = _ => true
  ): (List[Folder], List[Folder]) = {
    val listing = new FakeListing(listDirs)
    val (incomplete, unshredded) =
      Discovery.getState(enrichedFolder, shreddedFolder, runInterval, now, listing.listDirs, ke, folderHasContent)
    (Await.result(incomplete, 2.seconds), unshredded)
  }

  /**
   * Behaves like S3's ListObjectsV2 StartAfter: only directories whose key sorts after it are
   * returned
   */
  class FakeListing(dirs: Folder => List[Folder]) {
    @volatile var received: Map[Folder, Option[String]] = Map.empty

    def listDirs(f: Folder, startAfter: Option[String]): List[Folder] = {
      synchronized(received = received + (f -> startAfter))
      dirs(f).filter(d => startAfter.forall(BlobStorage.splitPath(d)._2 > _))
    }
  }

  def keyExists(k: BlobStorage.Key): Boolean = !(k.contains("incomplete") || k.contains("2021-08-05"))
}
