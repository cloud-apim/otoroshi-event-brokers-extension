package com.cloud.apim.otoroshi.extensions.eventbrokers.analytics

import io.vertx.sqlclient.{Pool, Row}
import otoroshi.env.Env
import otoroshi.next.analytics.exporter.UserAnalyticsExporterSettings
import otoroshi.next.analytics.queries.*
import play.api.libs.json.*

import scala.concurrent.{ExecutionContext, Future}

/** everything a query needs to run, so a catalogue entry can be a single expression */
final case class QueryContext(
    filters: Filters,
    params: JsObject,
    bucket: Bucket,
    settings: UserAnalyticsExporterSettings,
    pool: Pool
)(using val ec: ExecutionContext, val env: Env)

/** a catalogue entry: what the widget wizard shows, and the function that answers it */
final class CatalogQuery(
    val id: String,
    val name: String,
    val description: String,
    val shape: AnalyticsShape,
    val defaultWidget: String,
    override val supportsCompare: Boolean = false,
    override val params: Seq[QueryParam] = Seq.empty
)(run: QueryContext => Future[QueryResult])
    extends AnalyticsQuery {
  def execute(f: Filters, p: JsObject, b: Bucket, s: UserAnalyticsExporterSettings, pool: Pool)(using ec: ExecutionContext, env: Env): Future[QueryResult] =
    run(QueryContext(f, p, b, s, pool))
}

/**
 * SQL building blocks shaped after the platform's own queries, so that the results render in the same
 * widgets. Every clause goes through `FilterSql.whereClause`: period, route, api, api key, group, tenant
 * and error filters behave as they do on the gateway traffic. (The same blocks as the LLM extension's.)
 */
object Sql {

  def and(where: String, extra: String): String =
    if (extra.isEmpty) where else if (where.isEmpty) s" WHERE $extra" else s"$where AND $extra"

  private def number(row: Row, idx: Int, asDouble: Boolean): JsNumber =
    if (asDouble) JsNumber(BigDecimal(QueryHelpers.safeDouble(row, idx))) else JsNumber(QueryHelpers.safeLong(row, idx))

  /** the chart widgets read a series name as a path: `orders.v1` would be `orders` → `v1` */
  def seriesName(name: String): String = name.replace('.', '․')

  private def limit(ctx: QueryContext, default: Int = 10): Int = (ctx.params \ "top_n").asOpt[Int].getOrElse(default).max(1).min(1000)

  def scalar(table: String, expr: String, label: String, extra: QueryContext => String, asDouble: Boolean = false)(ctx: QueryContext): Future[QueryResult] = {
    given ExecutionContext = ctx.ec
    val (where, vals)      = FilterSql.whereClause(ctx.filters)
    QueryHelpers.runSelect(ctx.pool, s"SELECT $expr AS value FROM $table${and(where, extra(ctx))}", vals).map { rows =>
      val value = rows.headOption.map(r => number(r, 0, asDouble)).getOrElse(JsNumber(0))
      QueryResult(AnalyticsShape.Scalar, Json.obj("value" -> value, "label" -> label), JsArray(Seq(Json.obj("value" -> value))))
    }
  }

  def pie(table: String, key: String, label: String, value: String, extra: QueryContext => String)(ctx: QueryContext): Future[QueryResult] = {
    given ExecutionContext = ctx.ec
    val (where, vals)      = FilterSql.whereClause(ctx.filters)
    val sql                = s"SELECT $key AS key, $value AS value FROM $table${and(where, extra(ctx))} GROUP BY 1 ORDER BY value DESC NULLS LAST"
    QueryHelpers.runSelect(ctx.pool, sql, vals).map { rows =>
      val items = rows.map(r => Json.obj("key" -> QueryHelpers.optString(r, 0).getOrElse("(default)"), "value" -> number(r, 1, asDouble = false)))
      QueryResult(AnalyticsShape.Pie, Json.obj("label" -> label, "items" -> JsArray(items)), JsArray(items))
    }
  }

  def topN(table: String, key: String, value: String, extra: QueryContext => String, labelField: Option[String] = None, asDouble: Boolean = false)(
      ctx: QueryContext
  ): Future[QueryResult] = {
    given ExecutionContext = ctx.ec
    val (where, vals)      = FilterSql.whereClause(ctx.filters)
    val select             = labelField.map(l => s"$key AS key, MAX($l) AS label, $value AS value").getOrElse(s"$key AS key, $value AS value")
    val sql                = s"SELECT $select FROM $table${and(where, extra(ctx))} GROUP BY $key ORDER BY value DESC NULLS LAST LIMIT ${limit(ctx)}"
    QueryHelpers.runSelect(ctx.pool, sql, vals).map { rows =>
      val items = rows.map { r =>
        val k = QueryHelpers.optString(r, 0).getOrElse("(default)")
        val l = labelField.flatMap(_ => QueryHelpers.optString(r, 1)).getOrElse(k)
        Json.obj("key" -> k, "label" -> l, "value" -> number(r, if (labelField.isDefined) 2 else 1, asDouble))
      }
      QueryResult(AnalyticsShape.TopN, Json.obj("items" -> JsArray(items)), JsArray(items))
    }
  }

  /** a ranking with several figures per row, for the table widget. `columns` are (name, expression, isDouble) */
  def table(table: String, key: String, keyName: String, columns: Seq[(String, String, Boolean)], extra: QueryContext => String)(ctx: QueryContext): Future[QueryResult] = {
    given ExecutionContext = ctx.ec
    val (where, vals)      = FilterSql.whereClause(ctx.filters)
    val select             = (s"$key AS key" +: columns.map { case (n, e, _) => s"$e AS $n" }).mkString(", ")
    val sql                = s"SELECT $select FROM $table${and(where, extra(ctx))} GROUP BY $key ORDER BY 2 DESC NULLS LAST LIMIT ${limit(ctx, 25)}"
    QueryHelpers.runSelect(ctx.pool, sql, vals).map { rows =>
      val items = rows.map { r =>
        val k      = QueryHelpers.optString(r, 0).getOrElse("(default)")
        val fields = columns.zipWithIndex.map { case ((n, _, d), i) => n -> (number(r, i + 1, d): JsValue) }
        JsObject(Seq("key" -> JsString(k), keyName -> JsString(k)) ++ fields)
      }
      QueryResult(AnalyticsShape.Table, Json.obj("items" -> JsArray(items)), JsArray(items))
    }
  }

  /**
   * the traffic broken down by `key`, with the column naming it when there is one: one row per key, the figures of
   * `columns` (name, expression, isDouble), busiest first
   */
  def breakdown(table: String, key: String, label: Option[String], columns: Seq[(String, String, Boolean)], extra: QueryContext => String)(ctx: QueryContext): Future[QueryResult] = {
    given ExecutionContext = ctx.ec
    val (where, vals)      = FilterSql.whereClause(ctx.filters)
    val select             = (Seq(s"$key AS key", s"${label.map(l => s"MAX($l)").getOrElse("NULL")} AS label") ++ columns.map { case (n, e, _) => s"$e AS $n" }).mkString(", ")
    val sql                =
      s"SELECT $select FROM $table${and(where, extra(ctx))} GROUP BY $key ORDER BY SUM(published + consumed + delivered) DESC NULLS LAST LIMIT ${limit(ctx, 50)}"
    QueryHelpers.runSelect(ctx.pool, sql, vals).map { rows =>
      val items = rows.map { r =>
        val k = QueryHelpers.optString(r, 0)
        JsObject(
          Seq("key" -> k.map(JsString.apply).getOrElse(JsNull), "label" -> JsString(QueryHelpers.optString(r, 1).orElse(k).getOrElse("(default)"))) ++
            columns.zipWithIndex.map { case ((n, _, d), i) => n -> (number(r, i + 2, d): JsValue) }
        )
      }
      QueryResult(AnalyticsShape.Table, Json.obj("items" -> JsArray(items)), JsArray(items))
    }
  }

  /** values over time, empty buckets filled: one expression is a `points` series, several are named `series` */
  def series(table: String, aggregates: Seq[(String, String)], extra: QueryContext => String, asDouble: Boolean = false)(ctx: QueryContext): Future[QueryResult] = {
    given ExecutionContext = ctx.ec
    val (where, vals)      = FilterSql.whereClause(ctx.filters)
    val agg                = aggregates.zipWithIndex.map { case ((_, expr), i) => s"$expr AS v$i" }.mkString(", ")
    val sql                = TimeseriesQueries.buildSeriesQuery(agg, ctx.bucket, and(where, extra(ctx)), table)
    QueryHelpers.runSelect(ctx.pool, sql, vals).map { rows =>
      def points(i: Int): JsArray = JsArray(rows.map(r => Json.obj("ts" -> QueryHelpers.jsTs(r.getOffsetDateTime(0)), "value" -> number(r, 2 + i, asDouble))))
      if (aggregates.size == 1) {
        val pts = points(0)
        QueryResult(AnalyticsShape.Timeseries, Json.obj("bucket" -> ctx.bucket.name, "points" -> pts), pts)
      } else {
        val all = aggregates.zipWithIndex.map { case ((name, _), i) => Json.obj("name" -> name, "points" -> points(i)) }
        QueryResult(AnalyticsShape.Timeseries, Json.obj("bucket" -> ctx.bucket.name, "series" -> JsArray(all)), JsArray())
      }
    }
  }

  private def buckets(ctx: QueryContext): Seq[Long] = {
    val step  = ctx.bucket.seconds
    val first = Math.floorDiv(ctx.filters.from.getEpochSecond, step) * step
    val last  = Math.floorDiv(ctx.filters.to.getEpochSecond, step) * step
    (first to last by step).map(_ * 1000L)
  }

  /** one series per key, for the `top_n` keys with the largest total over the period, empty buckets filled */
  def seriesByKey(table: String, key: String, value: String, extra: QueryContext => String, defaultTopN: Int = 5)(ctx: QueryContext): Future[QueryResult] = {
    given ExecutionContext = ctx.ec
    val (where, vals)      = FilterSql.whereClause(ctx.filters)
    val filtered           = and(and(where, s"$key IS NOT NULL"), extra(ctx))
    val n                  = (ctx.params \ "top_n").asOpt[Int].getOrElse(defaultTopN).max(1).min(20)
    val sql                =
      s"""WITH top AS (SELECT $key AS k FROM $table$filtered GROUP BY 1 ORDER BY $value DESC NULLS LAST LIMIT $n)
         |SELECT ${ctx.bucket.truncSql("ts")} AS bucket, $key AS k, $value AS v
         |FROM $table${and(filtered, s"$key IN (SELECT k FROM top)")}
         |GROUP BY 1, 2""".stripMargin
    QueryHelpers.runSelect(ctx.pool, sql, vals).map { rows =>
      val cells = rows.map(r => (r.getOffsetDateTime(0).toInstant.toEpochMilli, QueryHelpers.optString(r, 1).getOrElse("(default)")) -> QueryHelpers.safeLong(r, 2)).toMap
      val keys  = cells.toSeq.groupMapReduce(_._1._2)(_._2)(_ + _).toSeq.sortBy(-_._2).map(_._1)
      val all   = keys.map { k =>
        Json.obj("name" -> seriesName(k), "points" -> JsArray(buckets(ctx).map(b => Json.obj("ts" -> b, "value" -> cells.getOrElse((b, k), 0L)))))
      }
      QueryResult(AnalyticsShape.Timeseries, Json.obj("bucket" -> ctx.bucket.name, "series" -> JsArray(all)), JsArray())
    }
  }

  /**
   * A gauge over time: `gauge` is reported by each `per` key (a node, a route, ...) in every row; a bucket
   * takes the most each key reported in it, summed over the keys.
   */
  def gauge(table: String, gauge: String, per: Seq[String], extra: QueryContext => String)(ctx: QueryContext): Future[QueryResult] = {
    given ExecutionContext = ctx.ec
    val (where, vals)      = FilterSql.whereClause(ctx.filters)
    val keys               = per.mkString(", ")
    val sql                =
      s"""SELECT bucket, SUM(m) FROM (
         |  SELECT ${ctx.bucket.truncSql("ts")} AS bucket, $keys, MAX($gauge) AS m
         |  FROM $table${and(where, extra(ctx))}
         |  GROUP BY 1, ${per.indices.map(i => (i + 2).toString).mkString(", ")}
         |) g GROUP BY 1""".stripMargin
    QueryHelpers.runSelect(ctx.pool, sql, vals).map { rows =>
      val cells = rows.map(r => r.getOffsetDateTime(0).toInstant.toEpochMilli -> QueryHelpers.safeLong(r, 1)).toMap
      val pts   = JsArray(buckets(ctx).map(b => Json.obj("ts" -> b, "value" -> cells.getOrElse(b, 0L))))
      QueryResult(AnalyticsShape.Timeseries, Json.obj("bucket" -> ctx.bucket.name, "points" -> pts), pts)
    }
  }

  /** the latest rows, most recent first, for the table widget: every column as text */
  def latest(table: String, columns: Seq[(String, String)], extra: QueryContext => String, defaultLimit: Int = 25)(ctx: QueryContext): Future[QueryResult] = {
    given ExecutionContext = ctx.ec
    val (where, vals)      = FilterSql.whereClause(ctx.filters)
    val n                  = (ctx.params \ "top_n").asOpt[Int].getOrElse(defaultLimit).max(1).min(200)
    val select             = ("id AS key" +: "(extract(epoch from ts) * 1000)::bigint AS at" +: columns.map { case (name, expr) => s"$expr AS $name" }).mkString(", ")
    val sql                = s"SELECT $select FROM $table${and(where, extra(ctx))} ORDER BY ts DESC LIMIT $n"
    QueryHelpers.runSelect(ctx.pool, sql, vals).map { rows =>
      val items = rows.map { r =>
        JsObject(
          Seq("key" -> JsString(QueryHelpers.optString(r, 0).getOrElse("")), "ts" -> JsNumber(QueryHelpers.safeLong(r, 1))) ++
            columns.zipWithIndex.map { case ((name, _), i) => name -> JsString(QueryHelpers.optString(r, i + 2).getOrElse("—")) }
        )
      }
      QueryResult(AnalyticsShape.Table, Json.obj("items" -> JsArray(items)), JsArray(items))
    }
  }
}
