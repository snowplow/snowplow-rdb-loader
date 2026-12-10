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

import scala.concurrent.Future
import scala.concurrent.ExecutionContext.global

import com.snowplowanalytics.iglu.core.circe.implicits._
import com.snowplowanalytics.snowplow.rdbloader.common.{Common, LoaderMessage}
import com.snowplowanalytics.snowplow.rdbloader.common.cloud.BlobStorage.Folder
import com.snowplowanalytics.snowplow.rdbloader.common.cloud.BlobStorage
import com.snowplowanalytics.snowplow.rdbloader.common.config.Semver

import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.generated.BuildInfo
import com.snowplowanalytics.snowplow.rdbloader.transformer.batch.Config.RunInterval

object Discovery {

  final val FinalKeyName = "shredding_complete.json"

  /** Amount of folders at the end of archive that will be checked for corrupted state */
  final val FoldersToCheck = 512

  private final val MessageProcessorVersion = Semver
    .decodeSemver(BuildInfo.version)
    .fold(e => throw new IllegalStateException(s"Cannot parse project version $e"), identity)

  final val MessageProcessor: LoaderMessage.Processor =
    LoaderMessage.Processor(BuildInfo.name, MessageProcessorVersion)

  /**
   * Get an async computation, looking for incomplete folders (ones where shredding hasn't completed
   * successfully) and list of folders ready to be shredded
   */
  def getState(
    enrichedFolder: Folder,
    shreddedFolder: Folder,
    runInterval: RunInterval,
    now: Instant,
    listDirs: (Folder, Option[String]) => List[Folder],
    keyExists: BlobStorage.Key => Boolean,
    folderHasContent: Folder => Boolean
  ): (Future[List[Folder]], List[Folder]) = {
    val since = getConcrete(runInterval, now)
    val enrichedDirs =
      findIntervalFolders(listDirs(enrichedFolder, since.map(startAfterKey(enrichedFolder, _))), since, runInterval.until.map(_.value))
    val shreddedDirs = listDirs(shreddedFolder, since.map(startAfterKey(shreddedFolder, _)))

    val enrichedFolderNames = enrichedDirs.map(Folder.coerce).map(_.folderName)
    val shreddedFolderNames = shreddedDirs.map(Folder.coerce).map(_.folderName)

    val unshredded = enrichedFolderNames
      .diff(shreddedFolderNames)
      .map(enrichedFolder.append)
      .filter(folderHasContent)

    // Folders that exist both in enriched and shredded
    val intersecting = enrichedFolderNames.intersect(shreddedFolderNames).takeRight(FoldersToCheck)

    val incomplete = Future {
      intersecting.collect {
        case folder if !keyExists(shreddedFolder.append(folder).withKey(FinalKeyName)) =>
          enrichedFolder.append(folder)
      }
    }(global)

    (incomplete, unshredded)
  }

  /**
   * The key, relative to the bucket, after which a listing of `folder` starts. `run=<since>/` sorts
   * after it, so the folder at exactly `since` is still listed; `findIntervalFolders` drops it.
   * Folders whose names do not start with `run=` may sort either side of this key, which is why
   * `findIntervalFolders` ignores them whenever a bound is set.
   */
  private[batch] def startAfterKey(folder: Folder, since: Instant): String =
    BlobStorage.splitPath(folder)._2 + "run=" + Common.FolderTimeFormatter.format(since)

  def getConcrete(runInterval: RunInterval, now: Instant): Option[Instant] = {
    val instantForDuration = runInterval.sinceAge.map(v => now.minusMillis(v.toMillis))
    (runInterval.sinceTimestamp.map(_.value), instantForDuration) match {
      case (None, None)                   => None
      case (i1 @ Some(v1), i2 @ Some(v2)) => if (v1.isAfter(v2)) i1 else i2
      case (v1, None)                     => v1
      case (None, v2)                     => v2
    }
  }

  /**
   * Returns the folders named "run=yyyy-MM-dd-HH-mm-ss" whose timestamp is strictly after `since`
   * and strictly before `until`. When either bound is set, folders not named that way are dropped.
   * With no bound, every folder is returned.
   */
  def findIntervalFolders(
    folders: List[Folder],
    since: Option[Instant],
    until: Option[Instant]
  ): List[Folder] =
    (since, until) match {
      case (None, None) => folders
      case _ =>
        folders.filter { f =>
          val folderName = f.folderName
          folderName.startsWith("run=") && {
            val time = folderName.stripPrefix("run=")
            Common
              .parseFolderTime(time)
              .fold(
                _ => false,
                time => since.fold(true)(_.isBefore(time)) && until.fold(true)(_.isAfter(time))
              )
          }
        }
    }

  /**
   * Send message to queue and save thumb file on S3, signalising that the folder has been shredded
   * and can be loaded now
   */
  def seal(
    message: LoaderMessage.ShreddingComplete,
    sendToQueue: (String, String) => Either[Throwable, Unit],
    putToS3: (String, String, String) => Either[Throwable, Unit],
    legacyMessageFormat: Boolean
  ): Unit = {
    val (bucket, key) = BlobStorage.splitKey(message.base.withKey(FinalKeyName))
    val asString      = message.selfDescribingData(legacyMessageFormat).asString

    sendToQueue("shredding", asString) match {
      case Left(e) =>
        throw new RuntimeException(s"Could not send shredded types $asString to queue for ${message.base}", e)
      case _ =>
        ()
    }

    putToS3(bucket, key, asString) match {
      case Left(e) =>
        throw new RuntimeException(
          s"Could send shredded types $asString to queue but could not write ${message.base.withKey(FinalKeyName)}",
          e
        )
      case _ =>
        ()
    }
  }
}
