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
package com.snowplowanalytics.snowplow.rdbloader.transformer.stream.kafka.experimental

import com.snowplowanalytics.snowplow.analytics.scalasdk.Event
import com.snowplowanalytics.snowplow.eventgen.GenConfig
import com.snowplowanalytics.snowplow.eventgen.enrich.{SdkEvent => EventGenerator}
import org.scalacheck.Gen
import org.scalacheck.rng.Seed

import java.time.Instant
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.Random

final case class InputBatch(content: InputBatch.Content, delay: FiniteDuration = 0.minutes) {
  def delayed(value: FiniteDuration) = this.copy(delay = value)
}

object InputBatch {

  sealed trait Content
  object Content {
    final case class TextLines(lines: List[String]) extends Content
    final case class SdkEvents(events: List[Event]) extends Content
  }

  private val frequencies = GenConfig.EventsFrequencies(
    struct                        = 1,
    unstruct                      = 1,
    pageView                      = 1,
    pagePing                      = 1,
    transaction                   = 0,
    transactionItem               = 0,
    unstructEventFrequencyDefault = 0,
    unstructEventFrequencies      = Map("change_form" -> 1, "funnel_interaction" -> 1, "link_click" -> 1)
  )

  def good(count: Int): InputBatch = InputBatch(
    Content.SdkEvents(
      EventGenerator
        .gen(
          eventsPerPayload    = GenConfig.EventsPerPayload(count, count),
          time                = Instant.now(),
          frequencies         = frequencies,
          contexts            = GenConfig.ContextsPerEvent(0, 5),
          generateEnrichments = false,
          identitySource      = GenConfig.IdentitySource.NoIdentity,
          duplicates          = None,
          appIds              = List("app1", "app2", "app3")
        )
        .apply(Gen.Parameters.default, Seed(Random.nextLong()))
        .get
    )
  )

  def bad(count: Int): InputBatch = InputBatch(
    Content.TextLines {
      (1 to count).map(idx => s"Some broken input - $idx").toList
    }
  )

  def asTextLines(content: Content): List[String] = content match {
    case Content.TextLines(lines)  => lines
    case Content.SdkEvents(events) => events.map(_.toTsv)
  }
}
