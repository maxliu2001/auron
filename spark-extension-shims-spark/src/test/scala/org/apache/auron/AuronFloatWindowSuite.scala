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

import org.apache.spark.sql.AuronQueryTest
import org.apache.spark.sql.auron.AuronPlanDiagnostics
import org.apache.spark.sql.execution.auron.plan.NativeWindowBase

import org.apache.auron.util.AuronTestUtils

class AuronFloatWindowSuite
    extends AuronQueryTest
    with BaseAuronSQLSuite
    with AuronSQLTestHelper {
  import testImplicits._

  private def withFloatView(f: => Unit): Unit = {
    val files = Seq(
      Seq(
        (0, 0, Some(0.0), false),
        (1, 0, Some(Double.NaN), true),
        (2, 1, Some(0.0), true),
        (3, 1, Some(Double.NaN), false)),
      Seq(
        (4, 0, Some(0.0), true),
        (5, 0, Some(Double.NaN), false),
        (6, 1, Some(0.0), false),
        (7, 1, Some(Double.NaN), true),
        (8, 0, Some(1.0), false),
        (9, 1, None, false)))
    withTable("float_window_input") {
      files.foreach { rows =>
        rows
          .toDF("id", "k", "d", "neg")
          .coalesce(1)
          .write
          .mode("append")
          .saveAsTable("float_window_input")
      }
      sql(
        "create or replace temp view float_window_view as " +
          "select id, k, if(neg, -d, d) as d, cast(if(neg, -d, d) as float) as f " +
          "from float_window_input")
      f
    }
  }

  private def checkNativeWindow(query: String): Unit = {
    val df = checkSparkAnswer(query)
    val plan = stripAQEPlan(df.queryExecution.executedPlan)
    assert(plan.collectFirst { case _: NativeWindowBase => true }.nonEmpty, plan.toString)
  }

  test("floating-point window peers and partition keys match Spark") {
    for (adaptive <- Seq("false", "true")) {
      withSQLConf(
        "spark.auron.enable.window" -> "true",
        "spark.sql.adaptive.enabled" -> adaptive,
        "spark.sql.shuffle.partitions" -> "2") {
        withFloatView {
          withSQLConf("spark.auron.enable" -> "false") {
            val nan = sql("select d from float_window_view where id = 1").head().getDouble(0)
            assert(java.lang.Double.doubleToRawLongBits(nan) == 0xfff8000000000000L)
          }
          for (key <- Seq("d", "f")) {
            checkNativeWindow(s"""select id, k,
                |rank() over (partition by k order by $key asc nulls last) as r,
                |dense_rank() over (partition by k order by $key asc nulls last) as dr,
                |percent_rank() over (partition by k order by $key asc nulls last) as pr,
                |cume_dist() over (partition by k order by $key asc nulls last) as cd
                |from float_window_view""".stripMargin)
            checkNativeWindow(s"""select id,
                |row_number() over (partition by $key order by id) as rn
                |from float_window_view""".stripMargin)
            checkNativeWindow(s"""select id,
                |rank() over (partition by $key order by k) as r
                |from float_window_view""".stripMargin)
            checkNativeWindow(s"""select id,
                |rank() over (order by $key desc nulls first) as r,
                |dense_rank() over (order by $key desc nulls first) as dr
                |from float_window_view""".stripMargin)
            checkNativeWindow(s"""select id,
                |row_number() over (partition by k order by $key, id) as rn
                |from float_window_view""".stripMargin)
          }
        }
      }
    }
  }

  test("floating-point rank group limits retain peers") {
    if (AuronTestUtils.isSparkV35OrGreater) {
      for (adaptive <- Seq("false", "true")) {
        withSQLConf(
          "spark.auron.enable.window" -> "true",
          "spark.sql.adaptive.enabled" -> adaptive,
          "spark.sql.shuffle.partitions" -> "2") {
          withFloatView {
            for (key <- Seq("d", "f")) {
              val df = checkSparkAnswer(s"""select * from (
                  |select id, k, rank() over (
                  |  partition by k order by $key asc nulls last) as r
                  |from float_window_view) where r <= 1""".stripMargin)
              val plan = stripAQEPlan(df.queryExecution.executedPlan)
              val limits = AuronPlanDiagnostics
                .collect(df.queryExecution.executedPlan)
                .count(_.name == "NativeWindowGroupLimit")
              assert(limits >= 2, plan.toString)
              val rowNumber = checkSparkAnswer(s"""select * from (
                  |select id, k, row_number() over (
                  |  partition by k order by $key, id) as r
                  |from float_window_view) where r <= 2""".stripMargin)
              val rowPlan = stripAQEPlan(rowNumber.queryExecution.executedPlan)
              assert(
                AuronPlanDiagnostics
                  .collect(rowNumber.queryExecution.executedPlan)
                  .count(_.name == "NativeWindowGroupLimit") >= 2,
                rowPlan.toString)
              val floatPartition = checkSparkAnswer(s"""select * from (
                  |select id, rank() over (
                  |  partition by $key order by k) as r
                  |from float_window_view) where r <= 1""".stripMargin)
              val floatPlan = stripAQEPlan(floatPartition.queryExecution.executedPlan)
              assert(
                AuronPlanDiagnostics
                  .collect(floatPartition.queryExecution.executedPlan)
                  .count(_.name == "NativeWindowGroupLimit") >= 2,
                floatPlan.toString)
            }
          }
        }
      }
    }
  }
}
