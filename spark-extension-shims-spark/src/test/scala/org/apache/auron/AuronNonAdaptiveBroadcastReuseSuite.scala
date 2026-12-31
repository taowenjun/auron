/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.auron

import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.DynamicPruningExpression
import org.apache.spark.sql.execution.{FileSourceScanExec, InSubqueryExec, SubqueryBroadcastExec}
import org.apache.spark.sql.execution.auron.plan.NativeBroadcastExchangeBase
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ReusedExchangeExec}

class AuronNonAdaptiveBroadcastReuseSuite extends QueryTest with BaseAuronSQLSuite {
  for (withOtherBroadcast <- Seq(false, true)) {
    test(s"non-adaptive DPP shares the join broadcast with extra broadcast=$withOtherBroadcast") {
      withTable("dpp_fact", "dpp_dim") {
        sql("CREATE TABLE dpp_fact (id INT, p INT) USING parquet PARTITIONED BY (p)")
        sql("INSERT INTO dpp_fact VALUES (11, 1), (22, 2), (33, 3)")
        sql("CREATE TABLE dpp_dim (k INT, p INT) USING parquet")
        sql("INSERT INTO dpp_dim VALUES (1, 2), (2, 9), (3, 1), (4, 22)")

        for (skipReuse <- Seq(true, false)) {
          withSQLConf(
            "spark.sql.adaptive.enabled" -> "false",
            "spark.sql.exchange.reuse" -> "true",
            "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
            "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "true",
            "spark.auron.enable.scan.parquet" -> "false",
            "spark.auron.test.skipDppBroadcastReuse" -> skipReuse.toString) {
            // The second broadcast scans the same table but builds a different set of keys.
            val hints = if (withOtherBroadcast) "d, other" else "d"
            val otherJoin =
              if (withOtherBroadcast) "JOIN dpp_dim other ON f.id = other.p AND other.k = 4"
              else ""
            val query = sql(s"""
               |SELECT /*+ BROADCAST($hints) */ f.id
               |FROM dpp_fact f JOIN dpp_dim d ON f.p = d.p $otherJoin
               |WHERE d.k = 1
               |""".stripMargin)
            assert(query.collect().toSeq == Seq(Row(22)))
            val plan = query.queryExecution.executedPlan
            val fact = plan.collectFirst {
              case scan: FileSourceScanExec if scan.output.exists(_.name == "id") => scan
            }.get
            val pruning = fact.partitionFilters
              .collect { case DynamicPruningExpression(in: InSubqueryExec) =>
                in.plan
              }
              .collect { case subquery: SubqueryBroadcastExec => subquery.child }
            assert(pruning.size == 1, plan.toString)
            assert(fact.metrics("numFiles").value == 1L, plan.toString)
            val joinBroadcasts = plan.collect {
              case exchange: NativeBroadcastExchangeBase => exchange
              case reuse: ReusedExchangeExec
                  if reuse.child.isInstanceOf[NativeBroadcastExchangeBase] =>
                reuse.child.asInstanceOf[NativeBroadcastExchangeBase]
            }
            val expectedBroadcasts = if (withOtherBroadcast) 2 else 1
            assert(joinBroadcasts.size == expectedBroadcasts, plan.toString)
            assert(
              joinBroadcasts.map(_.canonicalized).distinct.size == expectedBroadcasts,
              plan.toString)
            val pruningBroadcast = pruning.head match {
              case reused: ReusedExchangeExec => reused.child
              case exchange => exchange
            }
            if (skipReuse) {
              assert(pruningBroadcast.isInstanceOf[BroadcastExchangeExec], plan.toString)
              assert(pruningBroadcast.metrics("numOutputRows").value > 0, plan.toString)
            } else {
              assert(joinBroadcasts.count(_ eq pruningBroadcast) == 1, plan.toString)
            }
            info(
              s"DPP evidence: skipReuse=$skipReuse, files=1, exchange=${pruningBroadcast.nodeName}")
          }
        }
      }
    }
  }
}
