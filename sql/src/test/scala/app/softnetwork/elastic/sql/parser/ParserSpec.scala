package app.softnetwork.elastic.sql.parser

import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.{
  BooleanValue,
  DateMathScript,
  Identifier,
  IngestTimestampValue,
  IntValue,
  NamePart,
  Null,
  ObjectValue,
  StringValue,
  StringValues,
  Value
}
import app.softnetwork.elastic.sql.http._
import app.softnetwork.elastic.sql.`type`.SQLTypes
import app.softnetwork.elastic.sql.function.FunctionWithIdentifier
import app.softnetwork.elastic.sql.function.time.{CurrentDate, DateSub, DateTimeFunction}
import app.softnetwork.elastic.sql.operator.GT
import app.softnetwork.elastic.sql.policy.EnrichPolicyType
import app.softnetwork.elastic.sql.query._
import app.softnetwork.elastic.sql.schema.{
  mapper,
  Column,
  DateIndexNameProcessor,
  EnrichProcessor,
  EnrichShapeRelation,
  IngestPipelineType,
  IngestProcessorType,
  PartitionDate,
  PrimaryKeyProcessor,
  ScriptProcessor,
  SetProcessor,
  Table,
  TableType
}
import app.softnetwork.elastic.sql.time.TimeUnit.DAYS
import app.softnetwork.elastic.sql.time.{CalendarInterval, TimeUnit}
import app.softnetwork.elastic.sql.transform.{Delay, Frequency, TransformTimeUnit}
import app.softnetwork.elastic.sql.watcher._
import com.fasterxml.jackson.databind.JsonNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.immutable.ListMap

object Queries {
  val numericalEq = "SELECT t.col1, t.col2 FROM Table AS t WHERE t.identifier = 1.0"
  val numericalLt = "SELECT * FROM Table WHERE identifier < 1"
  val numericalLe = "SELECT * FROM Table WHERE identifier <= 1"
  val numericalGt = "SELECT * FROM Table WHERE identifier > 1"
  val numericalGe = "SELECT * FROM Table WHERE identifier >= 1"
  val numericalNe = "SELECT * FROM Table WHERE identifier <> 1"
  val literalEq = "SELECT * FROM Table WHERE identifier = 'un'"
  val literalLt = "SELECT * FROM Table WHERE createdAt < 'now-35M/M'"
  val literalLe = "SELECT * FROM Table WHERE createdAt <= 'now-35M/M'"
  val literalGt = "SELECT * FROM Table WHERE createdAt > 'now-35M/M'"
  val literalGe = "SELECT * FROM Table WHERE createdAt >= 'now-35M/M'"
  val literalNe = "SELECT * FROM Table WHERE identifier <> 'un'"
  val boolEq = "SELECT * FROM Table WHERE identifier = true"
  val boolNe = "SELECT * FROM Table WHERE identifier <> false"
  val literalLike = "SELECT * FROM Table WHERE identifier LIKE '%u_n%'"
  val literalRlike = "SELECT * FROM Table WHERE identifier RLIKE '.*u.n.*'"
  val literalNotLike = "SELECT * FROM Table WHERE identifier NOT LIKE '%un%'"
  val betweenExpression = "SELECT * FROM Table WHERE identifier BETWEEN '1' AND '2'"
  val andPredicate = "SELECT * FROM Table WHERE identifier1 = 1 AND identifier2 > 2"
  val orPredicate = "SELECT * FROM Table WHERE identifier1 = 1 OR identifier2 > 2"
  val leftPredicate =
    "SELECT * FROM Table WHERE (identifier1 = 1 AND identifier2 > 2) OR identifier3 = 3"
  val rightPredicate =
    "SELECT * FROM Table WHERE identifier1 = 1 AND (identifier2 > 2 OR identifier3 = 3)"
  val predicates =
    "SELECT * FROM Table WHERE (identifier1 = 1 AND identifier2 > 2) OR (identifier3 = 3 AND identifier4 = 4)"
  val nestedPredicate =
    "SELECT * FROM Table JOIN UNNEST(Table.nested) AS nested WHERE identifier1 = 1 AND (nested.identifier2 > 2 OR nested.identifier3 = 3)"
  val nestedCriteria =
    "SELECT * FROM Table JOIN UNNEST(Table.nested) AS nested WHERE identifier1 = 1 AND nested.identifier3 = 3"
  val childPredicate =
    "SELECT * FROM Table WHERE identifier1 = 1 AND child(child.identifier2 > 2 OR child.identifier3 = 3)"
  val childCriteria = "SELECT * FROM Table WHERE identifier1 = 1 AND child(child.identifier3 = 3)"
  val parentPredicate =
    "SELECT * FROM Table WHERE identifier1 = 1 AND parent(parent.identifier2 > 2 OR parent.identifier3 = 3)"
  val parentCriteria =
    "SELECT * FROM Table WHERE identifier1 = 1 AND parent(parent.identifier3 = 3)"
  // Story 21.4 / #250 - N-ARY relation predicates. Before the fix these could not match the
  // strictly BINARY `predicate`, fell through to the `start.? ... end.?` criteria form, and parsed
  // with the relation scope SILENTLY COLLAPSED to the first criterion, the rest escaping onto the
  // PARENT document. The bridge specs assert the generated ES query, which is where that mattered.
  val childPredicateN =
    "SELECT * FROM Table WHERE child(child.identifier2 = 2 AND child.identifier3 = 3 AND child.identifier4 = 4)"
  val childPredicateNOr =
    "SELECT * FROM Table WHERE child(child.identifier2 = 2 OR child.identifier3 = 3 OR child.identifier4 = 4)"
  val childPredicateNWithParentCriterion =
    "SELECT * FROM Table WHERE identifier1 = 1 AND child(child.identifier2 = 2 AND child.identifier3 = 3 AND child.identifier4 = 4)"
  val parentPredicateN =
    "SELECT * FROM Table WHERE parent(parent.identifier2 = 2 AND parent.identifier3 = 3 AND parent.identifier4 = 4)"
  // OR + a genuine PARENT-level criterion. Guards the MIRROR-IMAGE bug of the one 21.4 fixed:
  // an implementation that OVER-scopes (pulls `identifier1` inside the relation) passes every
  // all-inside assertion, so only a mixed shape can detect it.
  val childPredicateNOrWithParentCriterion =
    "SELECT * FROM Table WHERE identifier1 = 1 AND child(child.identifier2 = 2 OR child.identifier3 = 3 OR child.identifier4 = 4)"
  // NESTED is only meaningful once `JOIN UNNEST(...) AS <alias>` has DECLARED the path: without
  // one, `buildNestedTrees(criteria.nestedElements)` is Nil and the bridge emits `match_all`
  // (pre-existing, all arities - docs/issues/local-21.4-nested-without-declared-path.md). The
  // N-ary NESTED assertion therefore uses the declared spelling, which is the one that can be
  // wrong in an interesting way.
  val nestedPredicateNDeclared =
    "SELECT * FROM Table JOIN UNNEST(Table.nested) AS nested WHERE nested(nested.identifier2 = 2 AND nested.identifier3 = 3 AND nested.identifier4 = 4)"
  val inLiteralExpression = "SELECT * FROM Table WHERE identifier IN ('val1','val2','val3')"
  val inNumericalExpressionWithIntValues = "SELECT * FROM Table WHERE identifier IN (1,2,3)"
  val inNumericalExpressionWithDoubleValues =
    "SELECT * FROM Table WHERE identifier IN (1.0,2.1,3.4)"
  val notInLiteralExpression =
    "SELECT * FROM Table WHERE identifier NOT IN ('val1','val2','val3')"
  val notInNumericalExpressionWithIntValues = "SELECT * FROM Table WHERE identifier NOT IN (1,2,3)"
  val notInNumericalExpressionWithDoubleValues =
    "SELECT * FROM Table WHERE identifier NOT IN (1.0,2.1,3.4)"
  val nestedWithBetween =
    "SELECT * FROM Table JOIN UNNEST(Table.ciblage) AS ciblage WHERE ciblage.Archivage_CreationDate BETWEEN 'now-3M/M' AND 'now' AND ciblage.statutComportement = 1"
  val COUNT = "SELECT COUNT(t.id) AS c1 FROM Table AS t WHERE t.nom = 'Nom'"
  val countDistinct = "SELECT COUNT(distinct t.id) AS c2 FROM Table AS t WHERE t.nom = 'Nom'"
  val countNested =
    "SELECT COUNT(email.value) AS email FROM crmgp WHERE profile.postalCode IN ('75001','75002')"
  val isNull = "SELECT * FROM Table WHERE identifier is null"
  val isNotNull = "SELECT * FROM Table WHERE identifier is NOT null"
  val geoDistanceCriteria =
    "SELECT * FROM Table WHERE ST_DISTANCE(profile.location, POINT(-70.0, 40.0)) <= 5 km"
  val except = "SELECT * except(col1,col2) FROM Table"
  val matchCriteria =
    "SELECT * FROM Table WHERE match (identifier1,identifier2,identifier3) against ('value')"
  val groupBy =
    "SELECT identifier, COUNT(identifier2) FROM Table WHERE identifier2 is NOT null GROUP BY identifier"
  val orderBy = "SELECT * FROM Table ORDER BY identifier DESC"
  val orderByNullsFirst = "SELECT * FROM Table ORDER BY identifier DESC NULLS FIRST"
  val orderByNullsLast = "SELECT * FROM Table ORDER BY identifier ASC NULLS LAST"
  val orderByMixedNulls =
    "SELECT * FROM Table ORDER BY a DESC NULLS LAST, b ASC NULLS FIRST"
  val orderByLowerNulls = "SELECT * FROM Table ORDER BY id desc nulls first"
  val orderByNullsNoDirection = "SELECT * FROM Table ORDER BY identifier NULLS LAST"
  val joinWithOrderBy =
    "SELECT e.name, e.salary, d.dept_name FROM emp e JOIN dept d ON e.dept_id = d.dept_id ORDER BY e.salary DESC"
  val joinWithMixedOrderBy =
    "SELECT e.name, e.salary, d.dept_name FROM emp e JOIN dept d ON e.dept_id = d.dept_id ORDER BY e.salary DESC, dept_name ASC"
  val unnestWithOrderBy =
    "SELECT o.id, oi.quantity FROM orders o JOIN UNNEST(o.items) AS oi ORDER BY oi.quantity DESC"
  val groupByOrderByCountDistinct =
    "SELECT country, COUNT(DISTINCT customer_id) AS cnt FROM orders GROUP BY country ORDER BY COUNT(DISTINCT customer_id) DESC"
  val joinWithOrderByNulls =
    "SELECT e.name, e.salary FROM emp e JOIN dept d ON e.dept_id = d.dept_id ORDER BY e.salary DESC NULLS LAST"
  val orderByBareTableAlias = "SELECT e.name FROM emp e ORDER BY e"
  val orderByBareUnnestAlias =
    "SELECT o.id, oi.quantity FROM orders o JOIN UNNEST(o.items) AS oi ORDER BY oi"
  val rowNumberUnaliasedQualified =
    "SELECT e.name, ROW_NUMBER() OVER (ORDER BY e.salary DESC) FROM emp e"
  val limit = "SELECT * FROM Table LIMIT 10 OFFSET 2"
  val groupByWithOrderByAndLimit: String =
    """SELECT identifier, COUNT(identifier2)
      |FROM Table
      |WHERE identifier is NOT null
      |GROUP BY identifier
      |ORDER BY identifier2 DESC
      |limit 10""".stripMargin.replaceAll("\n", " ")
  val groupByWithHaving: String =
    """SELECT COUNT(CustomerID) AS cnt, City, Country
      |FROM Customers
      |GROUP BY Country, City
      |HAVING Country <> 'USA' AND City <> 'Berlin' AND COUNT(CustomerID) > 1
      |ORDER BY COUNT(CustomerID) DESC, Country ASC""".stripMargin.replaceAll("\n", " ")
  val dateTimeWithIntervalFields: String =
    "SELECT CURRENT_TIMESTAMP() - INTERVAL 3 DAY AS ct, CURRENT_DATE AS cd, CURRENT_TIME AS t, NOW AS n, TODAY as td FROM dual"
  val fieldsWithInterval: String =
    "SELECT createdAt - INTERVAL 35 MINUTE AS ct, identifier FROM Table"
  val filterWithDateTimeAndInterval: String =
    "SELECT * FROM Table WHERE createdAt < CURRENT_TIMESTAMP() AND createdAt >= CURRENT_TIMESTAMP() - INTERVAL 10 DAY"
  val filterWithDateAndInterval: String =
    "SELECT * FROM Table WHERE createdAt < CURRENT_DATE AND createdAt >= CURRENT_DATE() - INTERVAL 10 DAY"
  val filterWithTimeAndInterval: String =
    "SELECT * FROM Table WHERE createdAt < CURRENT_TIME AND createdAt >= CURRENT_TIME() - INTERVAL 10 MINUTE"
  val groupByWithHavingAndDateTimeFunctions: String =
    """SELECT COUNT(CustomerID) AS cnt, City, Country, MAX(createdAt) AS lastSeen
      |FROM Table
      |GROUP BY Country, City
      |HAVING Country <> 'USA' AND City != 'Berlin' AND COUNT(CustomerID) > 1 AND MAX(createdAt) > NOW - INTERVAL 7 DAY
      |ORDER BY Country ASC""".stripMargin
      .replaceAll("\n", " ")
  val dateParse =
    "SELECT identifier, COUNT(identifier2) AS ct, MAX(DATE_PARSE(createdAt, '%Y-%m-%d')) AS lastSeen FROM Table WHERE identifier2 is NOT null GROUP BY identifier ORDER BY COUNT(identifier2) DESC"
  val dateTimeParse: String =
    """SELECT identifier, COUNT(identifier2) AS ct,
      |MAX(
      |year(
      |date_trunc(
      |datetime_parse(
      |createdAt,
      |'%Y-%m-%d %H:%i:%s.%f'
      |), MINUTE))) AS lastSeen
      |FROM Table
      |WHERE identifier2 is NOT null
      |GROUP BY identifier
      |ORDER BY COUNT(identifier2) DESC""".stripMargin
      .replaceAll("\n", " ")
      .replaceAll("\\( ", "(")
      .replaceAll(" \\)", ")")

  val dateDiff = "SELECT date_diff(createdAt, updatedAt, DAY) AS diff, identifier FROM Table"

  val aggregationWithDateDiff =
    "SELECT MAX(date_diff(datetime_parse(createdAt, '%Y-%m-%d %H:%i:%s.%f'), updatedAt, DAY)) AS max_diff FROM Table GROUP BY identifier"

  val dateFormat: String =
    """SELECT
      |identifier,
      |date_format(date_trunc(lastUpdated, YEAR), '%Y-%m-%d') AS y,
      |date_format(date_trunc(YEAR, lastUpdated), '%Y-%m-%d') AS y2,
      |date_format(date_trunc(lastUpdated, QUARTER), '%Y-%m-%d') AS q,
      |date_format(date_trunc(QUARTER, lastUpdated), '%Y-%m-%d') AS q2,
      |date_format(date_trunc(lastUpdated, MONTH), '%Y-%m-%d') AS m,
      |date_format(date_trunc(MONTH, lastUpdated), '%Y-%m-%d') AS m2,
      |date_format(date_trunc(lastUpdated, WEEK), '%Y-%m-%d') AS w,
      |date_format(date_trunc(WEEK, lastUpdated), '%Y-%m-%d') AS w2,
      |date_format(date_trunc(lastUpdated, DAY), '%Y-%m-%d') AS d,
      |date_format(date_trunc(DAY, lastUpdated), '%Y-%m-%d') AS d2,
      |date_format(date_trunc(lastUpdated, HOUR), '%Y-%m-%d') AS h,
      |date_format(date_trunc(HOUR, lastUpdated), '%Y-%m-%d') AS h2,
      |date_format(date_trunc(lastUpdated, MINUTE), '%Y-%m-%d') AS mi,
      |date_format(date_trunc(MINUTE, lastUpdated), '%Y-%m-%d') AS mi2,
      |date_format(date_trunc(lastUpdated, SECOND), '%Y-%m-%d') AS lastSeen,
      |date_format(date_trunc(SECOND, lastUpdated), '%Y-%m-%d') AS lastSeen2
      |FROM Table
      |WHERE identifier2 IS NOT NULL""".stripMargin.replaceAll("\n", " ")
  val dateTimeFormat =
    "SELECT identifier, datetime_format(date_trunc(lastUpdated, MONTH), '%Y-%m-%d %H:%i:%s') AS lastSeen FROM Table WHERE identifier2 is NOT null"
  val dateAdd =
    "SELECT identifier, date_add(lastUpdated, INTERVAL 10 DAY) AS lastSeen, date_add(WEEK, 1, createdDate) as trigger FROM Table WHERE identifier2 is NOT null"
  val dateSub =
    "SELECT identifier, date_sub(lastUpdated, INTERVAL 10 DAY) AS lastSeen, date_sub(MONTH, 2, createdDate) as lastMonth FROM Table WHERE identifier2 is NOT null"
  val dateTimeAdd =
    "SELECT identifier, datetime_add(lastUpdated, INTERVAL 10 DAY) AS lastSeen FROM Table WHERE identifier2 is NOT null"
  val dateTimeSub =
    "SELECT identifier, datetime_sub(lastUpdated, INTERVAL 10 DAY) AS lastSeen FROM Table WHERE identifier2 is NOT null"

  val isnull = "SELECT ISNULL(identifier) AS flag FROM Table"
  val isnotnull = "SELECT identifier, ISNOTNULL(identifier2) AS flag FROM Table"
  val isNullCriteria = "SELECT * FROM Table WHERE ISNULL(identifier)"
  val isNotNullCriteria = "SELECT * FROM Table WHERE ISNOTNULL(identifier)"
  val coalesce: String =
    "SELECT COALESCE(createdAt - INTERVAL 35 MINUTE, CURRENT_DATE) AS c, identifier FROM Table"
  val greatest2: String =
    "SELECT GREATEST(price_us, price_eu) AS hi FROM products"
  val greatest3: String =
    "SELECT GREATEST(price_us, price_eu, price_uk) AS hi, sku FROM products"
  val least2: String =
    "SELECT LEAST(price_us, price_eu) AS lo FROM products"
  val least3: String =
    "SELECT LEAST(price_us, price_eu, price_uk) AS lo, sku FROM products"
  val greatestLiteral: String =
    "SELECT GREATEST(0, price_us) AS hi FROM products"
  val rowNumber: String =
    "SELECT name, ROW_NUMBER() OVER (PARTITION BY department ORDER BY salary DESC) AS rn FROM emp"
  val rankSql: String =
    "SELECT name, RANK() OVER (PARTITION BY department ORDER BY salary DESC) AS r FROM emp"
  val denseRank: String =
    "SELECT name, DENSE_RANK() OVER (PARTITION BY department ORDER BY salary DESC) AS dr FROM emp"
  val rowNumberNoPartition: String =
    "SELECT name, ROW_NUMBER() OVER (ORDER BY salary DESC) AS rn FROM emp"
  val rankTopN: String =
    "SELECT name, salary, RANK() OVER (PARTITION BY department ORDER BY salary DESC LIMIT 3) AS r FROM emp"
  // Story 14.4 — STDDEV / VARIANCE family
  val stddevSql: String =
    "SELECT department, STDDEV(salary) AS sd FROM emp GROUP BY department"
  val stddevSampSql: String =
    "SELECT department, STDDEV_SAMP(salary) AS sd FROM emp GROUP BY department"
  val stddevPopSql: String =
    "SELECT department, STDDEV_POP(salary) AS sdp FROM emp GROUP BY department"
  val varianceSql: String =
    "SELECT department, VARIANCE(salary) AS v FROM emp GROUP BY department"
  val varSampSql: String =
    "SELECT department, VAR_SAMP(salary) AS v FROM emp GROUP BY department"
  val varPopSql: String =
    "SELECT department, VAR_POP(salary) AS vp FROM emp GROUP BY department"
  val varianceOverSql: String =
    "SELECT name, salary, VARIANCE(salary) OVER (PARTITION BY department) AS v FROM emp"
  val nullif: String =
    "SELECT COALESCE(NULLIF(createdAt, DATE_PARSE('2025-09-11', '%Y-%m-%d') - INTERVAL 2 DAY), CURRENT_DATE) AS c, identifier FROM Table"
  val conversion: String =
    "SELECT TRY_CAST(COALESCE(NULLIF(createdAt, DATE_PARSE('2025-09-11', '%Y-%m-%d')), CURRENT_DATE - INTERVAL 2 HOUR) BIGINT) AS c, CONVERT(CURRENT_TIMESTAMP, BIGINT) AS c2, CURRENT_TIMESTAMP::DATE AS c3, '125'::BIGINT AS c4, '2025-09-11'::DATE AS c5, identifier FROM Table"
  val allCasts =
    "SELECT CAST(identifier AS int) AS c1, CAST(identifier AS bigint) AS c2, CAST(identifier AS double) AS c3, CAST(identifier AS real) AS c4, CAST(identifier AS boolean) AS c5, CAST(identifier AS char) AS c6, CAST(identifier AS varchar) AS c7, CAST(createdAt AS date) AS c8, CAST(createdAt AS time) AS c9, CAST(createdAt AS datetime) AS c10, CAST(createdAt AS timestamp) AS c11, CAST(identifier AS smallint) AS c12, CAST(identifier AS tinyint) AS c13 FROM Table"
  val caseWhen: String =
    "SELECT CASE WHEN lastUpdated > NOW - INTERVAL 7 DAY THEN lastUpdated WHEN ISNOTNULL(lastSeen) THEN lastSeen + INTERVAL 2 DAY ELSE createdAt END AS c, identifier FROM Table"
  val caseWhenExpr: String =
    "SELECT CASE CURRENT_DATE - INTERVAL 7 DAY WHEN CAST(lastUpdated AS date) - INTERVAL 3 DAY THEN lastUpdated WHEN lastSeen THEN lastSeen + INTERVAL 2 DAY ELSE createdAt END AS c, identifier FROM Table"

  val extract: String =
    "SELECT EXTRACT(DAY FROM createdAt) AS dom, EXTRACT(WEEKDAY FROM createdAt) AS dow, EXTRACT(YEARDAY FROM createdAt) AS doy, EXTRACT(MONTH FROM createdAt) AS m, EXTRACT(YEAR FROM createdAt) AS y, EXTRACT(HOUR FROM createdAt) AS h, EXTRACT(MINUTE FROM createdAt) AS minutes, EXTRACT(SECOND FROM createdAt) AS s, EXTRACT(NANOSECOND FROM createdAt) AS nano, EXTRACT(MICROSECOND FROM createdAt) AS micro, EXTRACT(MILLISECOND FROM createdAt) AS milli, EXTRACT(EPOCHDAY FROM createdAt) AS epoch, EXTRACT(OFFSET_SECONDS FROM createdAt) AS off, EXTRACT(WEEK FROM createdAt) AS w, EXTRACT(QUARTER FROM createdAt) AS q FROM Table"

  val arithmetic: String =
    "SELECT identifier, identifier + 1 AS add, identifier - 1 AS sub, identifier * 2 AS mul, identifier / 2 AS div, identifier % 2 AS mod, (identifier * identifier2) - 10 FROM Table WHERE identifier * (EXTRACT(year FROM CURRENT_DATE) - 10) > 10000"

  val mathematical: String =
    "SELECT identifier, (ABS(identifier) + 1.0) * 2, CEIL(identifier), FLOOR(identifier), SQRT(identifier), EXP(identifier), LOG(identifier), LOG10(identifier), POW(identifier, 3), ROUND(identifier), ROUND(identifier, 2), SIGN(identifier), COS(identifier), ACOS(identifier), SIN(identifier), ASIN(identifier), TAN(identifier), ATAN(identifier), ATAN2(identifier, 3.0) FROM Table WHERE SQRT(identifier) > 100.0"

  val string: String =
    "SELECT identifier, LENGTH(identifier2) AS len, LOWER(identifier2) AS low, UPPER(identifier2) AS upp, SUBSTRING(identifier2, 1, 3) AS sub, TRIM(identifier2) AS tr, LTRIM(identifier2) AS ltr, RTRIM(identifier2) AS rtr, CONCAT(identifier2, '_test', 1) AS con, LEFT(identifier2, 5) AS l, RIGHT(identifier2, 3) AS r, REPLACE(identifier2, 'el', 'le') AS rep, REVERSE(identifier2) AS rev, POSITION('soft', identifier2, 1) AS pos, REGEXP_LIKE(identifier2, 'soft', 'im') AS reg FROM Table WHERE LENGTH(TRIM(identifier2)) > 10"

  val topHits: String =
    "SELECT department AS dept, firstName, CAST(hire_date AS DATE) AS hire_date, FIRST_VALUE(salary) OVER (PARTITION BY department ORDER BY hire_date ASC) AS first_salary, LAST_VALUE(salary) OVER (PARTITION BY department ORDER BY hire_date ASC) AS last_salary, ARRAY_AGG(name) OVER (PARTITION BY department ORDER BY hire_date ASC, salary DESC) AS employees FROM emp LIMIT 1000"

  val lastDay: String =
    "SELECT LAST_DAY(CAST(createdAt AS DATE)) AS ld, identifier FROM Table WHERE EXTRACT(DAY FROM LAST_DAY(CURRENT_TIMESTAMP)) > 28"

  val extractors: String =
    "SELECT YEAR(createdAt) AS y, MONTH(createdAt) AS m, WEEKDAY(createdAt) AS wd, YEARDAY(createdAt) AS yd, DAY(createdAt) AS d, HOUR(createdAt) AS h, MINUTE(createdAt) AS minutes, SECOND(createdAt) AS s, NANOSECOND(createdAt) AS nano, MICROSECOND(createdAt) AS micro, MILLISECOND(createdAt) AS milli, EPOCHDAY(createdAt) AS epoch, OFFSET_SECONDS(createdAt) AS off, WEEK(createdAt) AS w, QUARTER(createdAt) AS q FROM Table"

  val geoDistance =
    "SELECT ST_DISTANCE(POINT(-70.0, 40.0), toLocation) AS d1, ST_DISTANCE(fromLocation, POINT(-70.0, 40.0)) AS d2, ST_DISTANCE(POINT(-70.0, 40.0), POINT(0.0, 0.0)) AS d3 FROM Table WHERE ST_DISTANCE(POINT(-70.0, 40.0), toLocation) BETWEEN 4000 km AND 5000 km AND ST_DISTANCE(fromLocation, toLocation) < 2000 km AND ST_DISTANCE(POINT(-70.0, 40.0), POINT(-70.0, 40.0)) < 1000 km"

  val betweenTemporal =
    "SELECT * FROM Table WHERE createdAt BETWEEN CURRENT_DATE - INTERVAL 1 MONTH AND CURRENT_DATE AND lastUpdated BETWEEN LAST_DAY('2025-09-11'::DATE) AND DATE_TRUNC(CURRENT_TIMESTAMP, DAY)"

  val nestedOfNested =
    "SELECT matched_comments.author AS comment_authors, matched_comments.comments AS comments, matched_replies.reply_author, matched_replies.reply_text FROM blogs AS blogs JOIN UNNEST(blogs.comments) AS matched_comments JOIN UNNEST(matched_comments.replies) AS matched_replies WHERE MATCH (matched_comments.content) AGAINST ('Nice') AND matched_replies.lastUpdated < LAST_DAY('2025-09-10'::DATE) LIMIT 5" // GROUP BY 1

  val predicateWithDistinctNested =
    "SELECT matched_comments.author AS comment_authors, matched_comments.comments AS comments, matched_replies.reply_author, matched_replies.reply_text FROM blogs AS blogs JOIN UNNEST(blogs.comments) AS matched_comments JOIN UNNEST(blogs.replies) AS matched_replies WHERE MATCH (matched_comments.content) AGAINST ('Nice') AND NOT matched_replies.lastUpdated < LAST_DAY('2025-09-10'::DATE) LIMIT 5" // GROUP BY 1

  val nestedWithoutCriteria =
    "SELECT matched_comments.author AS comment_authors, matched_comments.comments AS comments, matched_replies.reply_author, matched_replies.reply_text FROM blogs AS blogs JOIN UNNEST(blogs.comments) AS matched_comments JOIN UNNEST(matched_comments.replies) AS matched_replies WHERE blogs.lastUpdated::DATE < CURRENT_DATE LIMIT 5" // GROUP BY 1

  val determinationOfTheAggregationContext: String =
    """SELECT AVG(blogs.popularity) AS avg_popularity,
      |AVG(comments.likes) AS avg_comment_likes
      |FROM blogs
      |JOIN UNNEST(blogs.comments) AS comments""".stripMargin.replaceAll("\n", " ")

  val aggregationWithNestedOfNestedContext: String =
    """SELECT AVG(replies.likes) AS avg_reply_likes
      |FROM blogs
      |JOIN UNNEST(blogs.comments) AS comments
      |JOIN UNNEST(comments.replies) AS replies""".stripMargin.replaceAll("\n", " ")

  val whereFiltersAccordingToScope: String =
    """SELECT COUNT(comments.id) AS nb_comments
      |FROM blogs
      |JOIN UNNEST(blogs.comments) AS comments
      |WHERE blogs.status = 'active'
      |AND comments.sentiment = 'positive'""".stripMargin.replaceAll("\n", " ")
}

/** Created by smanciot on 15/02/17.
  */
class ParserSpec extends AnyFlatSpec with Matchers {

  import Queries._

  implicit def criteriaToNode: Criteria => JsonNode = _ => mapper.createObjectNode()

  behavior of "Parser DQL"

  it should "parse numerical EQ" in {
    val result = Parser(numericalEq)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(numericalEq) shouldBe true
  }

  it should "parse numerical NE" in {
    val result = Parser(numericalNe)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(numericalNe) shouldBe true
  }

  it should "parse numerical LT" in {
    val result = Parser(numericalLt)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(numericalLt) shouldBe true
  }

  it should "parse numerical LE" in {
    val result = Parser(numericalLe)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(numericalLe) shouldBe true
  }

  it should "parse numerical GT" in {
    val result = Parser(numericalGt)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(numericalGt) shouldBe true
  }

  it should "parse numerical GE" in {
    val result = Parser(numericalGe)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(numericalGe) shouldBe true
  }

  it should "parse literal EQ" in {
    val result = Parser(literalEq)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(literalEq) shouldBe true
  }

  it should "parse literal LIKE" in {
    val result = Parser(literalLike)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(literalLike) shouldBe true
  }

  it should "parse literal RLIKE" in {
    val result = Parser(literalRlike)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(literalRlike) shouldBe true
  }

  it should "parse literal NOT LIKE" in {
    val result = Parser(literalNotLike)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(literalNotLike) shouldBe true
  }

  it should "parse literal NE" in {
    val result = Parser(literalNe)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(literalNe) shouldBe true
  }

  it should "parse literal LT" in {
    val result = Parser(literalLt)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(literalLt) shouldBe true
  }

  it should "parse literal LE" in {
    val result = Parser(literalLe)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(literalLe) shouldBe true
  }

  it should "parse literal GT" in {
    val result = Parser(literalGt)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(literalGt) shouldBe true
  }

  it should "parse literal GE" in {
    val result = Parser(literalGe)
    result.toOption.map(_.sql).getOrElse("") equalsIgnoreCase literalGe
  }

  it should "parse boolean EQ" in {
    val result = Parser(boolEq)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(boolEq) shouldBe true
  }

  it should "parse boolean NE" in {
    val result = Parser(boolNe)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(boolNe) shouldBe true
  }

  it should "parse BETWEEN" in {
    val result = Parser(betweenExpression)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(betweenExpression) shouldBe true
  }

  it should "parse AND predicate" in {
    val result = Parser(andPredicate)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(andPredicate) shouldBe true
  }

  it should "parse OR predicate" in {
    val result = Parser(orPredicate)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(orPredicate) shouldBe true
  }

  it should "parse left predicate with criteria" in {
    val result = Parser(leftPredicate)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(leftPredicate) shouldBe true
  }

  it should "parse right predicate with criteria" in {
    val result = Parser(rightPredicate)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(rightPredicate) shouldBe true
  }

  it should "parse multiple predicates" in {
    val result = Parser(predicates)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(predicates) shouldBe true
  }

  it should "parse nested predicate" in {
    val result = Parser(nestedPredicate)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe nestedPredicate
  }

  it should "parse nested criteria" in {
    val result = Parser(nestedCriteria)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(nestedCriteria) shouldBe true
  }

  it should "parse child predicate" in {
    val result = Parser(childPredicate)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(childPredicate) shouldBe true
  }

  it should "parse child criteria" in {
    val result = Parser(childCriteria)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(childCriteria) shouldBe true
  }

  it should "parse parent predicate" in {
    val result = Parser(parentPredicate)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(parentPredicate) shouldBe true
  }

  it should "parse parent criteria" in {
    val result = Parser(parentCriteria)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(parentCriteria) shouldBe true
  }

  it should "parse IN literal expression" in {
    val result = Parser(inLiteralExpression)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(inLiteralExpression) shouldBe true
  }

  it should "parse IN numerical expression with Int values" in {
    val result = Parser(inNumericalExpressionWithIntValues)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(inNumericalExpressionWithIntValues) shouldBe true
  }

  it should "parse IN numerical expression with Double values" in {
    val result = Parser(inNumericalExpressionWithDoubleValues)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(inNumericalExpressionWithDoubleValues) shouldBe true
  }

  it should "parse NOT IN literal expression" in {
    val result = Parser(notInLiteralExpression)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(notInLiteralExpression) shouldBe true
  }

  it should "parse NOT IN numerical expression with Int values" in {
    val result = Parser(notInNumericalExpressionWithIntValues)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(notInNumericalExpressionWithIntValues) shouldBe true
  }

  it should "parse NOT IN numerical expression with Double values" in {
    val result = Parser(notInNumericalExpressionWithDoubleValues)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(notInNumericalExpressionWithDoubleValues) shouldBe true
  }

  it should "parse nested with BETWEEN" in {
    val result = Parser(nestedWithBetween)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(nestedWithBetween) shouldBe true
  }

  it should "parse COUNT" in {
    val result = Parser(COUNT)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(COUNT) shouldBe true
  }

  it should "parse DISTINCT COUNT" in {
    val result = Parser(countDistinct)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(countDistinct) shouldBe true
  }

  it should "parse COUNT with nested criteria" in {
    val result = Parser(countNested)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(countNested) shouldBe true
  }

  it should "parse IS NULL" in {
    val result = Parser(isNull)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(isNull) shouldBe true
  }

  it should "parse IS NOT NULL" in {
    val result = Parser(isNotNull)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(isNotNull) shouldBe true
  }

  it should "parse geo distance criteria" in {
    val result = Parser(geoDistanceCriteria)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe geoDistanceCriteria
  }

  it should "parse EXCEPT fields" in {
    val result = Parser(except)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(except) shouldBe true
  }

  it should "parse MATCH criteria" in {
    val result = Parser(matchCriteria)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(matchCriteria) shouldBe true
  }

  it should "parse GROUP BY" in {
    val result = Parser(groupBy)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(groupBy) shouldBe true
  }

  it should "parse ORDER BY" in {
    val result = Parser(orderBy)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(orderBy) shouldBe true
  }

  it should "parse ORDER BY with NULLS FIRST" in {
    val result = Parser(orderByNullsFirst)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(orderByNullsFirst) shouldBe true
  }

  it should "parse ORDER BY with NULLS LAST" in {
    val result = Parser(orderByNullsLast)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(orderByNullsLast) shouldBe true
  }

  it should "parse ORDER BY with mixed null ordering" in {
    val result = Parser(orderByMixedNulls)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(orderByMixedNulls) shouldBe true
  }

  it should "parse ORDER BY with lowercase nulls first" in {
    val result = Parser(orderByLowerNulls)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(orderByLowerNulls) shouldBe true
  }

  it should "parse ORDER BY with NULLS ordering and no explicit direction" in {
    // No ASC/DESC: the grammar still accepts NULLS LAST; the default ASC is
    // injected on round-trip.
    val result = Parser(orderByNullsNoDirection)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase("SELECT * FROM Table ORDER BY identifier ASC NULLS LAST") shouldBe true
  }

  it should "parse NULLS FIRST / NULLS LAST on a GROUP BY's ORDER BY, and reject it beside a window" in {
    // the groups are ordered once they are rows, NULLs where the clause says
    Seq("identifier DESC NULLS LAST", "ct ASC NULLS FIRST").foreach { sort =>
      val sql =
        s"SELECT identifier, COUNT(identifier2) AS ct FROM Table GROUP BY identifier ORDER BY $sort"
      withClue(s"[$sql] ")(Parser(sql).toOption.map(_.sql).getOrElse("") should include(sort))
    }
    Parser(
      "SELECT identifier, SUM(n) OVER (PARTITION BY identifier) AS s FROM Table " +
      "ORDER BY identifier DESC NULLS LAST"
    ).isLeft shouldBe true
  }

  // ── ORDER BY qualifier preservation in SQL round-trip (Issue #158) ─────────

  it should "preserve the table-alias qualifier in ORDER BY on a JOIN round-trip" in {
    // REPL JOIN path re-renders the parsed statement via .sql before handing it
    // to the join planner — losing the qualifier manufactures an "Ambiguous
    // column" failure downstream.
    val result = Parser(joinWithOrderBy)
    result.isRight shouldBe true
    val rendered = result.toOption.get.sql
    rendered should include("ORDER BY e.salary DESC")
    Parser(rendered).isRight shouldBe true
  }

  it should "keep qualified sorts qualified and bare sorts bare on round-trip" in {
    val result = Parser(joinWithMixedOrderBy)
    result.isRight shouldBe true
    val rendered = result.toOption.get.sql
    rendered should include("ORDER BY e.salary DESC, dept_name ASC")
    Parser(rendered).isRight shouldBe true
  }

  it should "render an UNNEST sort with its unnest alias on round-trip" in {
    // The unnest alias is re-attached in place of the resolved nested path head
    // (oi.quantity, not items.quantity) — mirroring Identifier.sql nested
    // handling, so the rendered SQL matches what the user typed.
    val result = Parser(unnestWithOrderBy)
    result.isRight shouldBe true
    val rendered = result.toOption.get.sql
    rendered should include("ORDER BY oi.quantity DESC")
    Parser(rendered).isRight shouldBe true
  }

  it should "preserve DISTINCT in an ORDER BY aggregate on round-trip" in {
    // FieldSort.sql renders via Identifier.sql, which emits DISTINCT — the
    // re-rendered SQL keeps COUNT(DISTINCT x) semantics on re-parse.
    val result = Parser(groupByOrderByCountDistinct)
    result.isRight shouldBe true
    val rendered = result.toOption.get.sql
    rendered should include("ORDER BY COUNT(DISTINCT customer_id) DESC")
    Parser(rendered).isRight shouldBe true
  }

  it should "compose qualifier, direction and NULLS ordering on round-trip" in {
    val result = Parser(joinWithOrderByNulls)
    result.isRight shouldBe true
    val rendered = result.toOption.get.sql
    rendered should include("ORDER BY e.salary DESC NULLS LAST")
    Parser(rendered).isRight shouldBe true
  }

  it should "reject ORDER BY on a bare table alias (dangling qualifier, Issue #159)" in {
    Parser(orderByBareTableAlias) match {
      case Left(err) => err.msg should include("Column name expected after table alias 'e'")
      case Right(r)  => fail(s"expected rejection, got: ${r.sql}")
    }
  }

  it should "reject ORDER BY on a bare UNNEST alias (Issue #159)" in {
    Parser(orderByBareUnnestAlias) match {
      case Left(err) => err.msg should include("Column name expected after table alias 'oi'")
      case Right(r)  => fail(s"expected rejection, got: ${r.sql}")
    }
  }

  it should "derive a qualified column name for an unaliased ranking window" in {
    // Since #158 the OVER-sort renders qualifier-preserving, so the derived
    // name of an unaliased window column embeds the table alias.
    val result = Parser(rowNumberUnaliasedQualified)
    result.isRight shouldBe true
    result.toOption.get match {
      case ss: SingleSearch =>
        ss.select.fields.map(_.sourceField) should contain(
          "row_number_over_order_by_e_salary_desc"
        )
      case other => fail(s"Expected SingleSearch, got: $other")
    }
  }

  it should "parse LIMIT" in {
    val result = Parser(limit)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe limit
  }

  it should "parse GROUP BY with ORDER BY and LIMIT" in {
    val result = Parser(groupByWithOrderByAndLimit)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(groupByWithOrderByAndLimit) shouldBe true
  }

  it should "parse GROUP BY with HAVING" in {
    val result = Parser(groupByWithHaving)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(groupByWithHaving) shouldBe true
  }

  it should "parse date time fields" in {
    val result = Parser(dateTimeWithIntervalFields)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(dateTimeWithIntervalFields) shouldBe true
  }

  it should "parse fields with INTERVAL" in {
    val result = Parser(fieldsWithInterval)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(fieldsWithInterval) shouldBe true
  }

  it should "parse filter with date time and INTERVAL" in {
    val result = Parser(filterWithDateTimeAndInterval)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(filterWithDateTimeAndInterval) shouldBe true
  }

  it should "parse filter with date and interval" in {
    val result = Parser(filterWithDateAndInterval)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(filterWithDateAndInterval) shouldBe true
  }

  it should "parse filter with time and interval" in {
    val result = Parser(filterWithTimeAndInterval)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(filterWithTimeAndInterval) shouldBe true
  }

  it should "parse GROUP BY with HAVING and date time functions" in {
    val result = Parser(groupByWithHavingAndDateTimeFunctions)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe groupByWithHavingAndDateTimeFunctions
  }

  it should "parse date_parse function" in {
    val result = Parser(dateParse)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(dateParse) shouldBe true
  }

  it should "parse date_parse_time function" in {
    val result = Parser(dateTimeParse)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(dateTimeParse) shouldBe true
  }

  it should "parse date_diff function" in {
    val result = Parser(dateDiff)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(dateDiff) shouldBe true
  }

  it should "parse date_diff function with aggregation" in {
    val result = Parser(aggregationWithDateDiff)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(aggregationWithDateDiff) shouldBe true
  }

  it should "parse format_date function" in {
    val result = Parser(dateFormat)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(dateFormat) shouldBe true
  }

  it should "parse format_datetime function" in {
    val result = Parser(dateTimeFormat)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(dateTimeFormat) shouldBe true
  }

  it should "parse date_add function" in {
    val result = Parser(dateAdd)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(dateAdd) shouldBe true
  }

  it should "parse date_sub function" in {
    val result = Parser(dateSub)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(dateSub) shouldBe true
  }

  it should "parse datetime_add function" in {
    val result = Parser(dateTimeAdd)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(dateTimeAdd) shouldBe true
  }

  it should "parse datetime_sub function" in {
    val result = Parser(dateTimeSub)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(dateTimeSub) shouldBe true
  }

  it should "parse ISNULL function" in {
    val result = Parser(isnull)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(isnull) shouldBe true
  }

  it should "parse ISNOTNULL function" in {
    val result = Parser(isnotnull)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(isnotnull) shouldBe true
  }

  it should "parse ISNULL criteria" in {
    val result = Parser(isNullCriteria)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(isNullCriteria) shouldBe true
  }

  it should "parse ISNOTNULL criteria" in {
    val result = Parser(isNotNullCriteria)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(isNotNullCriteria) shouldBe true
  }

  it should "parse COALESCE function" in {
    val result = Parser(coalesce)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(coalesce) shouldBe true
  }

  it should "parse NULLIF function" in {
    val result = Parser(nullif)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(nullif) shouldBe true
  }

  it should "parse GREATEST 2-arg" in {
    val result = Parser(greatest2)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(greatest2) shouldBe true
  }

  it should "parse GREATEST 3-arg" in {
    val result = Parser(greatest3)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(greatest3) shouldBe true
  }

  it should "parse LEAST 2-arg" in {
    val result = Parser(least2)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(least2) shouldBe true
  }

  it should "parse LEAST 3-arg" in {
    val result = Parser(least3)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(least3) shouldBe true
  }

  it should "parse GREATEST with a literal arg" in {
    val result = Parser(greatestLiteral)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(greatestLiteral) shouldBe true
  }

  it should "parse ROW_NUMBER() window" in {
    val result = Parser(rowNumber)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(rowNumber) shouldBe true
  }

  it should "parse RANK() window" in {
    val result = Parser(rankSql)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(rankSql) shouldBe true
  }

  it should "parse DENSE_RANK() window" in {
    val result = Parser(denseRank)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(denseRank) shouldBe true
  }

  it should "parse ROW_NUMBER without PARTITION BY" in {
    val result = Parser(rowNumberNoPartition)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(rowNumberNoPartition) shouldBe true
  }

  it should "parse RANK with top-N LIMIT inside OVER (push-down)" in {
    val result = Parser(rankTopN)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(rankTopN) shouldBe true
  }

  it should "reject ROW_NUMBER() without ORDER BY (ANSI: ORDER BY REQUIRED)" in {
    val result = Parser(
      "SELECT ROW_NUMBER() OVER (PARTITION BY department) AS rn FROM emp"
    )
    result.isLeft shouldBe true
  }

  // === Story 14.4: STDDEV / VARIANCE family ===

  it should "parse STDDEV(expr) and round-trip the SQL token" in {
    val result = Parser(stddevSql)
    result.toOption.map(_.sql).getOrElse("").equalsIgnoreCase(stddevSql) shouldBe true
  }

  it should "parse STDDEV_SAMP(expr) and round-trip the SQL token" in {
    val result = Parser(stddevSampSql)
    result.toOption.map(_.sql).getOrElse("").equalsIgnoreCase(stddevSampSql) shouldBe true
  }

  it should "parse STDDEV_POP(expr) and round-trip the SQL token" in {
    val result = Parser(stddevPopSql)
    result.toOption.map(_.sql).getOrElse("").equalsIgnoreCase(stddevPopSql) shouldBe true
  }

  it should "parse VARIANCE(expr) and round-trip the SQL token" in {
    val result = Parser(varianceSql)
    result.toOption.map(_.sql).getOrElse("").equalsIgnoreCase(varianceSql) shouldBe true
  }

  it should "parse VAR_SAMP(expr) and round-trip the SQL token" in {
    val result = Parser(varSampSql)
    result.toOption.map(_.sql).getOrElse("").equalsIgnoreCase(varSampSql) shouldBe true
  }

  it should "parse VAR_POP(expr) and round-trip the SQL token" in {
    val result = Parser(varPopSql)
    result.toOption.map(_.sql).getOrElse("").equalsIgnoreCase(varPopSql) shouldBe true
  }

  it should "parse VARIANCE OVER (PARTITION BY ...) as a windowed aggregate" in {
    val result = Parser(varianceOverSql)
    result.toOption.map(_.sql).getOrElse("").equalsIgnoreCase(varianceOverSql) shouldBe true
  }

  it should "reject GREATEST with definitively non-numeric args" in {
    // once the column types are known -- never when the statement is parsed (the lead's ruling of
    // 2026-10-05: no TYPE refusal before the column types are known)
    val result = Parser("SELECT GREATEST('a', 'b') AS hi FROM products")
    result.isRight shouldBe true
    result match {
      case Right(single: SingleSearch) =>
        single
          .update(Some(Table("products", columns = Nil)))
          .validateResolved()
          .isLeft shouldBe true
      case other => fail(s"$other")
    }
  }

  // Story 14.6 — case-insensitivity of the Epic-14 keywords (AC 4): every new
  // reserved word resolves through the (?i) TokenRegex (and NULLS FIRST/LAST
  // through its own (?i) production), so a fully-lowercased query must parse.
  // percentile_cont is also covered in the 14.5 block; this test exercises all
  // 18 Epic-14 keywords lowercased, including the stddev_pop/stddev_samp/
  // percentile_disc and nulls-last forms the original 14.6 test omitted.
  it should "parse the Epic-14 window/stats/conditional keywords case-insensitively" in {
    Parser(
      "select name, rank() over (partition by department order by salary desc) as r from emp"
    ).isRight shouldBe true
    Parser(
      "select name, row_number() over (order by salary desc) as rn from emp"
    ).isRight shouldBe true
    Parser(
      "select name, dense_rank() over (partition by department order by salary desc) as dr from emp"
    ).isRight shouldBe true
    Parser(
      "select department, stddev(salary) as sd, variance(salary) as v from emp group by department"
    ).isRight shouldBe true
    Parser(
      "select department, var_pop(salary) as vp, var_samp(salary) as vs from emp group by department"
    ).isRight shouldBe true
    Parser(
      "select department, stddev_pop(salary) as sdp, stddev_samp(salary) as sds from emp group by department"
    ).isRight shouldBe true
    Parser(
      "select percentile_disc(0.5) within group (order by salary) as median from emp"
    ).isRight shouldBe true
    Parser(
      "select greatest(price_us, price_eu) as hi, least(price_us, price_eu) as lo from products"
    ).isRight shouldBe true
    Parser(
      "select * from emp order by salary asc nulls last"
    ).isRight shouldBe true
  }

  it should "parse conversion function" in {
    val result = Parser(conversion)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe conversion
  }

  it should "parse all casts function" in {
    val result = Parser(allCasts)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(allCasts) shouldBe true
  }

  it should "parse CASE WHEN expression" in {
    val result = Parser(caseWhen)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(caseWhen) shouldBe true
  }

  it should "parse CASE WHEN with expression" in {
    val result = Parser(caseWhenExpr)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(caseWhenExpr) shouldBe true
  }

  it should "parse EXTRACT function" in {
    val result = Parser(extract)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe extract
  }

  it should "parse arithmetic expressions" in {
    val result = Parser(arithmetic)
    result.toOption
      .map(_.sql)
      .getOrElse("")
      .equalsIgnoreCase(arithmetic) shouldBe true
  }

  it should "parse mathematical functions" in {
    val result = Parser(mathematical)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe mathematical
  }

  it should "parse string functions" in {
    val result = Parser(string)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe string
  }

  it should "parse top hits functions" in {
    val result = Parser(topHits)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe topHits
  }

  it should "parse last_day function" in {
    val result = Parser(lastDay)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe lastDay
  }

  it should "parse all date extractors" in {
    val result = Parser(extractors)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe extractors
  }

  it should "parse geo distance field" in {
    val result = Parser(geoDistance)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe geoDistance
  }

  it should "parse BETWEEN with temporal fields" in {
    val result = Parser(betweenTemporal)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe betweenTemporal
  }

  it should "parse nested of nested" in {
    val result = Parser(nestedOfNested)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe nestedOfNested
  }

  it should "parse predicate with distinct nested" in {
    val result = Parser(predicateWithDistinctNested)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe predicateWithDistinctNested
  }

  it should "parse nested without criteria" in {
    val result = Parser(nestedWithoutCriteria)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe nestedWithoutCriteria
  }

  it should "determine the aggregation context" in {
    val result = Parser(determinationOfTheAggregationContext)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe determinationOfTheAggregationContext
  }

  it should "parse aggregation with nested of nested context" in {
    val result = Parser(aggregationWithNestedOfNestedContext)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe aggregationWithNestedOfNestedContext
  }

  it should "parse where filters according to scope" in {
    val result = Parser(whereFiltersAccordingToScope)
    result.toOption
      .map(_.sql)
      .getOrElse("") shouldBe whereFiltersAccordingToScope
  }

  // ── Schema-qualified table names (Issue #57) ────────────────────────────────

  it should "parse schema-qualified table name with quoted schema" in {
    val sql = """SELECT * FROM "default".ecommerce"""
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ss: SingleSearch =>
        ss.from.mainTable.name shouldBe "ecommerce"
        ss.sources shouldBe Seq("ecommerce")
      case _ => fail("Expected SingleSearch")
    }
  }

  it should "preserve dots in unquoted table names (ES index names can contain dots)" in {
    val sql = "SELECT * FROM myschema.ecommerce"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ss: SingleSearch =>
        ss.from.mainTable.name shouldBe "myschema.ecommerce"
      case _ => fail("Expected SingleSearch")
    }
  }

  it should "parse schema-qualified table name with alias" in {
    val sql = """SELECT e.field FROM "default".ecommerce AS e"""
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ss: SingleSearch =>
        ss.from.mainTable.name shouldBe "ecommerce"
        ss.from.mainTable.tableAlias.map(_.alias) shouldBe Some("e")
      case _ => fail("Expected SingleSearch")
    }
  }

  it should "still parse table name without schema prefix" in {
    val sql = "SELECT * FROM ecommerce"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ss: SingleSearch =>
        ss.from.mainTable.name shouldBe "ecommerce"
      case _ => fail("Expected SingleSearch")
    }
  }

  // Story 21.2 EXTENDS the #57 block above; the four tests it carries stay exactly as they were,
  // because #57's rule — a QUOTED prefix is a schema qualifier and is not part of the index name,
  // an UNQUOTED dot is — is the shipped decision this story generalises rather than replaces.

  it should "preserve the previously-discarded schema prefix in Table.parts (#85)" in {
    Parser("""SELECT * FROM "default".ecommerce""").toOption.get match {
      case ss: SingleSearch =>
        ss.from.mainTable.name shouldBe "ecommerce"
        ss.from.mainTable.parts shouldBe Seq(
          NamePart("default", quoted = true),
          NamePart("ecommerce", quoted = false)
        )
        // The index read is UNCHANGED — that is the point of preserving rather than joining.
        ss.sources shouldBe Seq("ecommerce")
        // ... and the render no longer deletes the qualifier it matched.
        ss.sql shouldBe """SELECT * FROM "default".ecommerce"""
      case other => fail(s"Expected SingleSearch, got $other")
    }
  }

  it should "accept a backtick schema prefix identically to a double-quoted one (#252)" in {
    val dq = Parser("""SELECT * FROM "default".ecommerce""").toOption.get
    val bt = Parser("SELECT * FROM `default`.ecommerce").toOption.get
    // Style is not retained: the two spellings produce EQUAL ASTs (story 21.1 AD-1 rule 1).
    bt shouldBe dq
  }

  // --- DDL ---

  behavior of "Parser DDL with Table Statements"

  it should "parse CREATE TABLE if not exists" in {
    val sql =
      """CREATE TABLE IF NOT EXISTS users (
        |  id INT NOT NULL COMMENT 'user identifier',
        |  name VARCHAR FIELDS(raw Keyword COMMENT 'sortable') DEFAULT 'anonymous' OPTIONS (analyzer = 'french', search_analyzer = 'french'),
        |  birthdate DATE,
        |  age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)),
        |  ingested_at TIMESTAMP DEFAULT _ingest.timestamp,
        |  profile STRUCT FIELDS(
        |    bio VARCHAR,
        |    followers INT,
        |    join_date DATE,
        |    seniority INT SCRIPT AS (DATEDIFF(CURRENT_DATE, profile.join_date, DAY))
        |  ) COMMENT 'user profile',
        |  PRIMARY KEY (id)
        |) PARTITION BY birthdate (MONTH), OPTIONS (mappings = (dynamic = false))""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ct @ CreateTable(
            "users",
            Right(cols),
            true,
            false,
            List("id"),
            Some(PartitionDate("birthdate", TimeUnit.MONTHS)),
            _,
            _
          ) =>
        cols.map(_.name) should contain allOf ("id", "name")
        cols.find(_.name == "id").get.notNull shouldBe true
        cols.find(_.name == "name").get.defaultValue.map(_.value) shouldBe Some("anonymous")
        cols.find(_.name == "birthdate").get.dataType.typeId should include("DATE")
        cols.find(_.name == "age").get.script.nonEmpty shouldBe true
        cols
          .find(_.name == "age")
          .get
          .script
          .map(p => p.source)
          .getOrElse("") should include(
          // ⚠️ `cols` is the RAW parsed column list, not `ct.schema.columns`: the schema is
          // attached by `Table.update()` when the schema is built (story 21.8 Part G), so this
          // pin is the UNRESOLVED processor and its operand is still the raw `ctx.birthdate`.
          // The resolved form -- the one `CREATE TABLE` actually deploys -- is asserted below.
          //
          // What DID move here is the ingest clock. The old emission read the timestamp from
          // `ctx` under the `_ingest` key, and that is NULL on ES 6.8, 7.17, 8.18 AND 9.0 --
          // verified on real indices, not `_simulate` -- so `CURRENT_DATE` inside `SCRIPT AS` has
          // never worked on any supported version and this column was silently absent.
          // `System.currentTimeMillis()` is whitelisted on all four and is already the unit the
          // surrounding `Instant.ofEpochMilli(...)` expects. `CURRENT_DATE` also stops narrowing
          // to a `LocalDate` in a processor, so both sides of `between` are the same type.
          """def param1 = ctx.birthdate;
            |def param2 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(System.currentTimeMillis()), ZoneId.of('Z'));
            |def param3 = LocalDate.from(param2).atStartOfDay(ZoneId.of('Z'));
            |def param4 = Long.valueOf((((param3.getYear() * 12L + param3.getMonthValue()) * 4294967296L + (param3.getDayOfMonth() - 1) * 86400000L + param3.getLong(ChronoField.MILLI_OF_DAY)) - ((param1.getYear() * 12L + param1.getMonthValue()) * 4294967296L + (param1.getDayOfMonth() - 1) * 86400000L + param1.getLong(ChronoField.MILLI_OF_DAY))) / 4294967296L / 12);
            |ctx.age = (param1 == null) ? null : param4""".stripMargin.replaceAll("\n", " ")
        )
        // The RESOLVED processor, which is what `CREATE TABLE` deploys. The operand is parsed
        // first and its runtime shape decided by `instanceof`, because `ctx.birthdate` is the raw
        // JSON value of the document being indexed. The column is the whole years elapsed from
        // `birthdate` to the start of `CURRENT_DATE` (UTC), a positive age; `IngestTemporalSpec`
        // pins the same processor, which was run as a real ingest pipeline.
        ct.schema.columns
          .find(_.name == "age")
          .flatMap(_.script)
          .map(_.source)
          .getOrElse("") should include(
          """def param1 = ctx.birthdate;
            |def param2 = (param1 == null ? null : (param1 instanceof String ? (param1.length() > 10 ? ZonedDateTime.parse((param1).replace(" ", "T"), DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z')).truncatedTo(ChronoUnit.DAYS) : LocalDate.parse((param1).replace("/", "-"), DateTimeFormatter.ofPattern("yyyy-MM-dd")).atStartOfDay(ZoneId.of('Z'))) : Instant.ofEpochMilli(param1).atZone(ZoneId.of('Z'))));
            |def param3 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(System.currentTimeMillis()), ZoneId.of('Z'));
            |def param4 = LocalDate.from(param3).atStartOfDay(ZoneId.of('Z'));
            |def param5 = Long.valueOf((((param4.getYear() * 12L + param4.getMonthValue()) * 4294967296L + (param4.getDayOfMonth() - 1) * 86400000L + param4.getLong(ChronoField.MILLI_OF_DAY)) - ((param2.getYear() * 12L + param2.getMonthValue()) * 4294967296L + (param2.getDayOfMonth() - 1) * 86400000L + param2.getLong(ChronoField.MILLI_OF_DAY))) / 4294967296L / 12);
            |ctx.age = (param1 == null) ? null : param5""".stripMargin.replaceAll("\n", " ")
        )
        cols.find(_.name == "ingested_at").get.defaultValue.map(_.value) shouldBe Some(
          "_ingest.timestamp"
        )
        ct.mappings.get("dynamic").map(_.value) shouldBe Some(false)
        val schema = ct.schema
        val sql = schema.sql
        println(sql)
        println(schema.defaultPipeline.ddl)
        val json = schema.defaultPipeline.json
        println(json)
        json shouldBe """{"description":"CREATE OR REPLACE PIPELINE users_ddl_default_pipeline WITH PROCESSORS (name SET DEFAULT 'anonymous', age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)), ingested_at SET DEFAULT _ingest.timestamp, profile.seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY)), PARTITION BY birthdate (MONTH), PRIMARY KEY (id))","processors":[{"set":{"description":"name SET DEFAULT 'anonymous'","field":"name","ignore_failure":true,"value":"anonymous","if":"ctx.name == null"}},{"script":{"description":"age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE))","lang":"painless","source":"def param1 = ctx.birthdate; def param2 = (param1 == null ? null : (param1 instanceof String ? (param1.length() > 10 ? ZonedDateTime.parse((param1).replace(\" \", \"T\"), DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z')).truncatedTo(ChronoUnit.DAYS) : LocalDate.parse((param1).replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")).atStartOfDay(ZoneId.of('Z'))) : Instant.ofEpochMilli(param1).atZone(ZoneId.of('Z')))); def param3 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(System.currentTimeMillis()), ZoneId.of('Z')); def param4 = LocalDate.from(param3).atStartOfDay(ZoneId.of('Z')); def param5 = Long.valueOf((((param4.getYear() * 12L + param4.getMonthValue()) * 4294967296L + (param4.getDayOfMonth() - 1) * 86400000L + param4.getLong(ChronoField.MILLI_OF_DAY)) - ((param2.getYear() * 12L + param2.getMonthValue()) * 4294967296L + (param2.getDayOfMonth() - 1) * 86400000L + param2.getLong(ChronoField.MILLI_OF_DAY))) / 4294967296L / 12); ctx.age = (param1 == null) ? null : param5","ignore_failure":true}},{"set":{"description":"ingested_at SET DEFAULT _ingest.timestamp","field":"ingested_at","ignore_failure":true,"value":"{{_ingest.timestamp}}","if":"ctx.ingested_at == null"}},{"script":{"description":"profile.seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY))","lang":"painless","source":"def param1 = ctx.profile?.join_date; def param2 = (param1 == null ? null : (param1 instanceof String ? (param1.length() > 10 ? ZonedDateTime.parse((param1).replace(\" \", \"T\"), DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z')).truncatedTo(ChronoUnit.DAYS) : LocalDate.parse((param1).replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")).atStartOfDay(ZoneId.of('Z'))) : Instant.ofEpochMilli(param1).atZone(ZoneId.of('Z')))); def param3 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(System.currentTimeMillis()), ZoneId.of('Z')); def param4 = Long.valueOf(ChronoUnit.DAYS.between(LocalDate.from(param2), LocalDate.from(param3))); ctx.profile.seniority = (param1 == null) ? null : param4","ignore_failure":true}},{"date_index_name":{"description":"PARTITION BY birthdate (MONTH)","field":"birthdate","date_rounding":"M","date_formats":["yyyy-MM"],"index_name_prefix":"users-","ignore_failure":true}},{"set":{"description":"PRIMARY KEY (id)","field":"_id","value":"{{id}}","ignore_failure":false,"ignore_empty_value":false}}]}"""
        val indexMappings = schema.indexMappings
        println(indexMappings)
        indexMappings.toString shouldBe """{"properties":{"id":{"type":"integer","meta":{"sql_type":"INT"}},"name":{"type":"text","fields":{"raw":{"type":"keyword","meta":{"sql_type":"KEYWORD"}}},"analyzer":"french","search_analyzer":"french","meta":{"sql_type":"VARCHAR"}},"birthdate":{"type":"date","meta":{"sql_type":"DATE","sql_format":"strict_date_optional_time||epoch_millis"}},"age":{"type":"integer","meta":{"sql_type":"INT"}},"ingested_at":{"type":"date","meta":{"sql_type":"TIMESTAMP","sql_format":"strict_date_optional_time||epoch_millis"}},"profile":{"type":"object","properties":{"bio":{"type":"text","meta":{"sql_type":"VARCHAR"}},"followers":{"type":"integer","meta":{"sql_type":"INT"}},"join_date":{"type":"date","meta":{"sql_type":"DATE","sql_format":"strict_date_optional_time||epoch_millis"}},"seniority":{"type":"integer","meta":{"sql_type":"INT"}}}}},"dynamic":false,"_meta":{"primary_key":["id"],"partition_by":{"column":"birthdate","granularity":"M"},"columns":{"id":{"data_type":"INT","not_null":"true","comment":"user identifier"},"name":{"data_type":"VARCHAR","not_null":"false","default_value":"anonymous","multi_fields":{"raw":{"data_type":"KEYWORD","not_null":"false","comment":"sortable"}},"field_order":["raw"]},"birthdate":{"data_type":"DATE","not_null":"false"},"age":{"data_type":"INT","not_null":"false","script":{"sql":"TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)","column":"age","painless":"def param1 = ctx.birthdate; def param2 = (param1 == null ? null : (param1 instanceof String ? (param1.length() > 10 ? ZonedDateTime.parse((param1).replace(\" \", \"T\"), DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z')).truncatedTo(ChronoUnit.DAYS) : LocalDate.parse((param1).replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")).atStartOfDay(ZoneId.of('Z'))) : Instant.ofEpochMilli(param1).atZone(ZoneId.of('Z')))); def param3 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(System.currentTimeMillis()), ZoneId.of('Z')); def param4 = LocalDate.from(param3).atStartOfDay(ZoneId.of('Z')); def param5 = Long.valueOf((((param4.getYear() * 12L + param4.getMonthValue()) * 4294967296L + (param4.getDayOfMonth() - 1) * 86400000L + param4.getLong(ChronoField.MILLI_OF_DAY)) - ((param2.getYear() * 12L + param2.getMonthValue()) * 4294967296L + (param2.getDayOfMonth() - 1) * 86400000L + param2.getLong(ChronoField.MILLI_OF_DAY))) / 4294967296L / 12); ctx.age = (param1 == null) ? null : param5"}},"ingested_at":{"data_type":"TIMESTAMP","not_null":"false","default_value":"_ingest.timestamp"},"profile":{"data_type":"STRUCT","not_null":"false","comment":"user profile","multi_fields":{"bio":{"data_type":"VARCHAR","not_null":"false"},"followers":{"data_type":"INT","not_null":"false"},"join_date":{"data_type":"DATE","not_null":"false"},"seniority":{"data_type":"INT","not_null":"false","script":{"sql":"DATE_DIFF(CURRENT_DATE, profile.join_date, DAY)","column":"profile.seniority","painless":"def param1 = ctx.profile?.join_date; def param2 = (param1 == null ? null : (param1 instanceof String ? (param1.length() > 10 ? ZonedDateTime.parse((param1).replace(\" \", \"T\"), DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z')).truncatedTo(ChronoUnit.DAYS) : LocalDate.parse((param1).replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")).atStartOfDay(ZoneId.of('Z'))) : Instant.ofEpochMilli(param1).atZone(ZoneId.of('Z')))); def param3 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(System.currentTimeMillis()), ZoneId.of('Z')); def param4 = Long.valueOf(ChronoUnit.DAYS.between(LocalDate.from(param2), LocalDate.from(param3))); ctx.profile.seniority = (param1 == null) ? null : param4"}}},"field_order":["bio","followers","join_date","seniority"]}},"type":"regular"}}""".stripMargin
        val indexSettings = schema.indexSettings
        println(indexSettings)
        indexSettings.toString shouldBe """{"index":{}}"""
        val pipeline = schema.defaultPipelineNode
        println(pipeline)
        pipeline.toString shouldBe """{"description":"CREATE OR REPLACE PIPELINE users_ddl_default_pipeline WITH PROCESSORS (name SET DEFAULT 'anonymous', age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)), ingested_at SET DEFAULT _ingest.timestamp, profile.seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY)), PARTITION BY birthdate (MONTH), PRIMARY KEY (id))","processors":[{"set":{"description":"name SET DEFAULT 'anonymous'","field":"name","ignore_failure":true,"value":"anonymous","if":"ctx.name == null"}},{"script":{"description":"age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE))","lang":"painless","source":"def param1 = ctx.birthdate; def param2 = (param1 == null ? null : (param1 instanceof String ? (param1.length() > 10 ? ZonedDateTime.parse((param1).replace(\" \", \"T\"), DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z')).truncatedTo(ChronoUnit.DAYS) : LocalDate.parse((param1).replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")).atStartOfDay(ZoneId.of('Z'))) : Instant.ofEpochMilli(param1).atZone(ZoneId.of('Z')))); def param3 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(System.currentTimeMillis()), ZoneId.of('Z')); def param4 = LocalDate.from(param3).atStartOfDay(ZoneId.of('Z')); def param5 = Long.valueOf((((param4.getYear() * 12L + param4.getMonthValue()) * 4294967296L + (param4.getDayOfMonth() - 1) * 86400000L + param4.getLong(ChronoField.MILLI_OF_DAY)) - ((param2.getYear() * 12L + param2.getMonthValue()) * 4294967296L + (param2.getDayOfMonth() - 1) * 86400000L + param2.getLong(ChronoField.MILLI_OF_DAY))) / 4294967296L / 12); ctx.age = (param1 == null) ? null : param5","ignore_failure":true}},{"set":{"description":"ingested_at SET DEFAULT _ingest.timestamp","field":"ingested_at","ignore_failure":true,"value":"{{_ingest.timestamp}}","if":"ctx.ingested_at == null"}},{"script":{"description":"profile.seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY))","lang":"painless","source":"def param1 = ctx.profile?.join_date; def param2 = (param1 == null ? null : (param1 instanceof String ? (param1.length() > 10 ? ZonedDateTime.parse((param1).replace(\" \", \"T\"), DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z')).truncatedTo(ChronoUnit.DAYS) : LocalDate.parse((param1).replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")).atStartOfDay(ZoneId.of('Z'))) : Instant.ofEpochMilli(param1).atZone(ZoneId.of('Z')))); def param3 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(System.currentTimeMillis()), ZoneId.of('Z')); def param4 = Long.valueOf(ChronoUnit.DAYS.between(LocalDate.from(param2), LocalDate.from(param3))); ctx.profile.seniority = (param1 == null) ? null : param4","ignore_failure":true}},{"date_index_name":{"description":"PARTITION BY birthdate (MONTH)","field":"birthdate","date_rounding":"M","date_formats":["yyyy-MM"],"index_name_prefix":"users-","ignore_failure":true}},{"set":{"description":"PRIMARY KEY (id)","field":"_id","value":"{{id}}","ignore_failure":false,"ignore_empty_value":false}}]}"""
        // Reconstruct EsIndex
        val mappings = mapper.createObjectNode()
        mappings.set("mappings", indexMappings)
        val settings = mapper.createObjectNode()
        settings.set("settings", indexSettings)
        val esIndex = Index(
          name = "users",
          mappings = mappings,
          settings = settings,
          defaultPipeline = Some(pipeline)
        )
        val ddlTable = esIndex.schema
        println(s"""esIndex ddl -> ${ddlTable.sql}""")
        println(s"""esIndex mappings -> ${ddlTable.indexMappings.toString}""")
        println(s"""esIndex settings -> ${ddlTable.indexSettings.toString}""")
        println(s"""esIndex pipeline -> ${ddlTable.defaultPipelineNode.toString}""")
        println(s"""esIndex ddl pipeline -> ${ddlTable.defaultPipeline.ddl}""")
        val ddlTableDiff = ddlTable.diff(ct.schema)
        ddlTableDiff.columns.isEmpty shouldBe true
        ddlTableDiff.mappings.isEmpty shouldBe true
        ddlTableDiff.settings.isEmpty shouldBe true
        ddlTableDiff.pipeline.isEmpty shouldBe true
      case _ => fail("Expected CreateTable")
    }
  }

  it should "parse CREATE OR REPLACE TABLE as select" in {
    val sql = "CREATE OR REPLACE TABLE users AS SELECT id, name FROM accounts WHERE active = true"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case table: CreateTable =>
        println(table.sql)
        table.table shouldBe "users"
        table.ifNotExists shouldBe false
        table.orReplace shouldBe true
        table.columns.map(_.name) should contain allOf ("id", "name")
      case _ => fail("Expected CreateTable")
    }
  }

  it should "parse this ddl" in {
    val sql = """CREATE OR REPLACE TABLE orders_with_customers_mv_customers_changelog (
                |	id INT NOT NULL COMMENT 'JOIN key from customers',
                |	name VARCHAR FIELDS (
                |	keyword KEYWORD COMMENT 'Keyword multi-field for aggregations'
                |	) COMMENT 'Required for enrichment (aggregated from customers.name)',
                |	email VARCHAR FIELDS (
                |    keyword KEYWORD COMMENT 'Keyword multi-field for aggregations'
                |    ) COMMENT 'Required for enrichment (aggregated from customers.email)',
                |    department STRUCT FIELDS (
                |		zip_code KEYWORD COMMENT 'Required for enrichment (aggregated from customers.department.zip_code)'),
                |	_last_updated TIMESTAMP DEFAULT _ingest.timestamp NOT NULL COMMENT 'Last update timestamp',
                |	PRIMARY KEY (id)
                |) OPTIONS (mappings = (_meta = (created_by = "materialized_view_generator", join_keys = ["id"], source_table = "customers", purpose = "Captures field values for enrichment via Transform", required_fields = ["name","email","department.zip_code"])), settings = (number_of_shards = "1", refresh_interval = "30s"))""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ct: CreateTable =>
        println(ct.sql)
        ct.table shouldBe "orders_with_customers_mv_customers_changelog"
        ct.columns.map(_.name) should contain allOf (
          "id",
          "name",
          "email",
          "department",
          "_last_updated"
        )
      case _ => fail("Expected CreateTable")
    }
  }

  it should "preserve tableType through sql round-trip" in {
    val tableTypes = Seq(
      TableType.MaterializedView,
      TableType.Changelog,
      TableType.Enrichment,
      TableType.View,
      TableType.External
    )
    tableTypes.foreach { expectedType =>
      val table = Table(
        name = "test_table",
        columns = List(
          Column("id", SQLTypes.Int),
          Column("name", SQLTypes.Varchar)
        ),
        primaryKey = List("id"),
        tableType = expectedType
      ).update()

      // verify _meta contains the type
      table.mappings.get("_meta") match {
        case Some(ObjectValue(meta)) =>
          meta.get("type") match {
            case Some(StringValue(t)) => t shouldBe expectedType.name
            case other =>
              fail(s"Expected StringValue(${expectedType.name}) in _meta.type, got $other")
          }
        case other => fail(s"Expected ObjectValue for _meta, got $other")
      }

      // round-trip through Index (ES indexMappings JSON → schema reconstruction)
      val indexMappings = table.indexMappings
      val indexSettings = table.indexSettings
      val mappingsNode = mapper.createObjectNode()
      mappingsNode.set("mappings", indexMappings)
      val settingsNode = mapper.createObjectNode()
      settingsNode.set("settings", indexSettings)
      val esIndex = Index(
        name = "test_table",
        mappings = mappingsNode,
        settings = settingsNode
      )
      val reconstructed = esIndex.schema
      reconstructed.tableType shouldBe expectedType
    }
  }

  it should "parse tableType from _meta in DDL OPTIONS" in {
    val tableTypes = Seq(
      ("materialized_view", TableType.MaterializedView),
      ("changelog", TableType.Changelog),
      ("enrichment", TableType.Enrichment),
      ("view", TableType.View),
      ("external", TableType.External)
    )
    tableTypes.foreach { case (typeName, expectedType) =>
      val sql =
        s"""CREATE OR REPLACE TABLE test_table (
           |	id INT,
           |	name VARCHAR,
           |	PRIMARY KEY (id)
           |) OPTIONS (mappings = (_meta = (type = "$typeName", created_by = "test")))""".stripMargin
      val result = Parser(sql)
      result match {
        case Right(ct: CreateTable) =>
          ct.tableType shouldBe expectedType
          ct.schema.tableType shouldBe expectedType
        case Right(other) =>
          fail(s"Expected CreateTable for $typeName, got ${other.getClass.getSimpleName}")
        case Left(err) =>
          fail(s"Failed to parse SQL for $typeName: $err")
      }
    }
  }

  it should "default tableType to Regular when _meta has no type" in {
    val sql =
      """CREATE OR REPLACE TABLE test_table (
        |	id INT,
        |	name VARCHAR
        |) OPTIONS (mappings = (_meta = (created_by = "test")))""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case ct: CreateTable =>
        ct.tableType shouldBe TableType.Regular
        ct.schema.tableType shouldBe TableType.Regular
      case _ => fail("Expected CreateTable")
    }
  }

  it should "preserve tableType through full DDL round-trip" in {
    // painless script with double-quotes inside (reproduces the MV computed fields bug)
    val painlessWithQuotes =
      """def param1 = ctx.createdAt; def param2 = LocalDate.parse("2025-09-11", DateTimeFormatter.ofPattern("yyyy-MM-dd")); ctx.effective_date = param1"""
    val table = Table(
      name = "orders_with_customers_mv",
      columns = List(
        Column("id", SQLTypes.Int, notNull = true),
        Column("amount", SQLTypes.Double),
        Column("customer_name", SQLTypes.Varchar),
        Column("email", SQLTypes.Varchar),
        Column("customer_zip", SQLTypes.Keyword),
        Column(
          "effective_date",
          SQLTypes.Date,
          script = Some(
            ScriptProcessor(
              script =
                "COALESCE(NULLIF(createdAt, DATE_PARSE('2025-09-11', '%Y-%m-%d') - INTERVAL 2 DAY), CURRENT_DATE)",
              column = "effective_date",
              dataType = SQLTypes.Date,
              source = painlessWithQuotes
            )
          )
        ),
        Column("status", SQLTypes.Keyword)
      ),
      primaryKey = List("id"),
      tableType = TableType.MaterializedView
    ).update()

    table.tableType shouldBe TableType.MaterializedView

    val ddl = table.sql
    println(s"Generated DDL:\n$ddl")

    val result = Parser(ddl)
    result match {
      case Right(ct: CreateTable) =>
        println(s"Parsed tableType: ${ct.tableType}")
        println(s"Parsed mappings keys: ${ct.mappings.keys}")
        ct.tableType shouldBe TableType.MaterializedView
        // verify the script value round-trips correctly
        ct.mappings.get("_meta") match {
          case Some(meta: ObjectValue) =>
            meta.value.get("columns") match {
              case Some(cols: ObjectValue) =>
                cols.value.get("effective_date") match {
                  case Some(colMeta: ObjectValue) =>
                    colMeta.value.get("script") match {
                      case Some(scriptObj: ObjectValue) =>
                        val painless = scriptObj.value.get("painless")
                        painless match {
                          case Some(sv: StringValue) =>
                            sv.value shouldBe painlessWithQuotes
                          case other =>
                            fail(s"Expected StringValue for painless, got $other")
                        }
                      case other => fail(s"Expected script ObjectValue, got $other")
                    }
                  case other => fail(s"Expected effective_date column, got $other")
                }
              case other => fail(s"Expected columns ObjectValue, got $other")
            }
          case other => fail(s"Expected _meta ObjectValue, got $other")
        }
      case Right(other) =>
        fail(s"Expected CreateTable, got ${other.getClass.getSimpleName}")
      case Left(err) =>
        fail(s"Failed to parse generated DDL: $err")
    }
  }

  it should "parse OPTIONS with NULL values and empty arrays" in {
    val sql =
      """CREATE OR REPLACE TABLE orders_with_customers_mv (
        |	id INT,
        |	name VARCHAR,
        |	PRIMARY KEY (id)
        |) OPTIONS (mappings = (_meta = (group_by = NULL, aggregations = [], has_where = true, query = "SELECT * FROM orders", type = "materialized_view")))""".stripMargin
    val result = Parser(sql)
    result match {
      case Right(ct: CreateTable) =>
        ct.tableType shouldBe TableType.MaterializedView
        ct.mappings.get("_meta") match {
          case Some(meta: ObjectValue) =>
            meta.value.get("group_by") match {
              case Some(Null) => // expected
              case other      => fail(s"Expected Null for group_by, got $other")
            }
            meta.value.get("has_where") match {
              case Some(BooleanValue(true)) => // expected
              case other => fail(s"Expected BooleanValue(true) for has_where, got $other")
            }
          case other => fail(s"Expected _meta ObjectValue, got $other")
        }
      case Right(other) =>
        fail(s"Expected CreateTable, got ${other.getClass.getSimpleName}")
      case Left(err) =>
        fail(s"Failed to parse SQL: $err")
    }
  }

  it should "parse DROP TABLE if exists" in {
    val sql = "DROP TABLE IF EXISTS users"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case DropTable("users", ie, _, _) if ie =>
      case _                                  => fail("Expected DropTable")
    }
  }

  it should "parse TRUNCATE TABLE" in {
    val sql = "TRUNCATE TABLE users"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case TruncateTable("users", _) =>
      case _                         => fail("Expected TruncateTable")
    }
  }

  it should "parse ALTER TABLE add column if not exists" in {
    val sql =
      """ALTER TABLE users
        |  ADD COLUMN IF NOT EXISTS age INT DEFAULT 0
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case AlterTable("users", _, stmts, _) =>
        stmts match {
          case List(AddColumn(c, ine)) if ine =>
            c.name shouldBe "age"
            c.dataType.typeId should include("INT")
            c.defaultValue.map(_.value) shouldBe Some(0L)
          case _ => fail("Expected AddColumn")
        }
      case _ => fail("Expected AlterTable")
    }
  }

  it should "parse ALTER TABLE rename column" in {
    val sql =
      """ALTER TABLE users
        |  RENAME COLUMN name TO full_name
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case AlterTable("users", _, stmts, _) =>
        stmts match {
          case List(RenameColumn(o, n)) =>
            o shouldBe "name"
            n shouldBe "full_name"
          case _ => fail("Expected RenameColumn")
        }
      case _ => fail("Expected AlterTable")
    }
  }

  it should "parse ALTER TABLE set column options if exists" in {
    val sql =
      """ALTER TABLE users
        |  ALTER COLUMN IF EXISTS status SET OPTIONS (description = 'a description')
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case AlterTable("users", _, stmts, _) =>
        stmts match {
          case List(AlterColumnOptions(c, d, ie)) if ie =>
            c shouldBe "status"
            d.get("description").map(_.value) shouldBe Some("a description")
          case _ => fail("Expected AlterColumnDefault")
        }
      case _ => fail("Expected AlterTable")
    }
  }

  it should "parse ALTER TABLE set column default" in {
    val sql =
      """ALTER TABLE users
        |  ALTER COLUMN status SET DEFAULT 'active'
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case AlterTable("users", _, stmts, _) =>
        stmts match {
          case List(AlterColumnDefault(c, d, _)) =>
            c shouldBe "status"
            d.value shouldBe "active"
          case other => fail(s"Expected AlterColumnDefault, got $other")
        }
      case _ => fail("Expected AlterTable")
    }
  }

  it should "parse ALTER TABLE drop column default" in {
    val sql =
      """ALTER TABLE users
        |  ALTER COLUMN status DROP DEFAULT
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case AlterTable("users", _, stmts, _) =>
        stmts match {
          case List(DropColumnDefault(c, _)) =>
            c shouldBe "status"
          case other => fail(s"Expected DropColumnDefault, got $other")
        }
      case _ => fail("Expected AlterTable")
    }
  }

  it should "parse ALTER TABLE set column not null" in {
    val sql =
      """ALTER TABLE users
        |  ALTER COLUMN status SET NOT NULL
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case AlterTable("users", _, stmts, _) =>
        stmts match {
          case List(AlterColumnNotNull(c, _)) =>
            c shouldBe "status"
          case other => fail(s"Expected AlterColumnNotNull, got $other")
        }
      case _ => fail("Expected AlterTable")
    }
  }

  it should "parse ALTER TABLE drop column not null" in {
    val sql =
      """ALTER TABLE users
        |  ALTER COLUMN status DROP NOT NULL
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case AlterTable("users", _, stmts, _) =>
        stmts match {
          case List(DropColumnNotNull(c, _)) =>
            c shouldBe "status"
          case other => fail(s"Expected DropColumnNotNull, got $other")
        }
      case _ => fail("Expected AlterTable")
    }
  }

  it should "parse ALTER TABLE set column type" in {
    val sql =
      """ALTER TABLE users
        |  ALTER COLUMN status SET DATA TYPE BIGINT
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case AlterTable("users", _, stmts, _) =>
        stmts match {
          case List(AlterColumnType(c, d, _)) =>
            c shouldBe "status"
            d shouldBe SQLTypes.BigInt
          case other => fail(s"Expected AlterColumnType, got $other")
        }
      case _ => fail("Expected AlterTable")
    }
  }

  it should "parse ALTER TABLE if exists" in {
    val sql =
      """ALTER TABLE IF EXISTS users
        |  ALTER COLUMN status SET DEFAULT 'active'
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case AlterTable("users", ifExists, stmts, _) if ifExists =>
        stmts match {
          case List(AlterColumnDefault(c, d, _)) =>
            c shouldBe "status"
            d.value shouldBe "active"
          case other => fail(s"Expected AlterColumnDefault, got $other")
        }
      case _ => fail("Expected AlterTable")
    }
  }

  it should "parse ALTER TABLE with multiple statements" in {
    val sql =
      """ALTER TABLE users (
        |  ADD COLUMN IF NOT EXISTS age INT DEFAULT 0,
        |  RENAME COLUMN name TO full_name,
        |  ALTER COLUMN IF EXISTS status SET DEFAULT 'active',
        |  ALTER COLUMN IF EXISTS profile SET FIELDS (
        |    description VARCHAR DEFAULT 'N/A',
        |    visibility BOOLEAN DEFAULT true
        |  )
        |)""".stripMargin

    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    println(stmt.sql)
    stmt.sql.replaceAll("\t", "  ") shouldBe sql
    stmt match {
      case AlterTable("users", _, stmts, _) =>
        stmts.length shouldBe 4
        stmts.collect { case AddColumn(c, true) => c.name } should contain("age")
        stmts.collect { case RenameColumn(o, n) => (o, n) } should contain(("name", "full_name"))
        stmts.collect { case AlterColumnDefault(c, d, true) =>
          List(c, d.value)
        }.flatten should contain allOf ("status", "active")
        stmts.collect { case AlterColumnFields("profile", fields, true) =>
          fields.map(f => (f.name, f.dataType.typeId, f.defaultValue.map(_.value)))
        }.flatten should contain allOf (("description", "VARCHAR", Some("N/A")), (
          "visibility",
          "BOOLEAN",
          Some(true)
        ))
      case _ => fail("Expected AlterTable")
    }
  }

  // `ALTER COLUMN … SET|ADD FIELD` is documented, and only `ADD` ever worked: `multiFields`
  // carried its own empty fallback, so `alterColumnFields` (`ALTER COLUMN c SET <multiFields>`)
  // matched a bare `SET` with no fields and left `FIELD raw KEYWORD` unconsumed. Before #213 that
  // trailing input was discarded — the user's SET FIELD silently did nothing; afterwards it was a
  // parse error. `AlterColumnField.sql` renders `SET FIELD`, so the AST could not re-parse its own
  // rendering either.

  it should "parse ALTER COLUMN ... SET FIELD as well as ADD FIELD" in {
    val setField = Parser("ALTER TABLE users ALTER COLUMN profile SET FIELD followers INT")
    val addField = Parser("ALTER TABLE users ALTER COLUMN profile ADD FIELD followers INT")
    setField.isRight shouldBe true
    // SET and ADD are synonyms here — the grammar keeps neither, so both yield the same AST.
    setField shouldBe addField
    setField.toOption.get match {
      case AlterTable("users", _, Seq(AlterColumnField("profile", field, false)), _) =>
        field.name shouldBe "followers"
        field.dataType.typeId shouldBe "INT"
      case other => fail(s"Expected a single AlterColumnField, got $other")
    }
  }

  it should "re-parse the SQL an AlterColumnField renders" in {
    val stmt = Parser("ALTER TABLE users ALTER COLUMN profile ADD FIELD followers INT").toOption.get
    Parser(stmt.sql) shouldBe Right(stmt)
  }

  it should "reject an ALTER COLUMN whose SET says nothing" in {
    // Used to parse as AlterColumnFields(c, Nil) — a statement that silently did nothing.
    Parser("ALTER TABLE users ALTER COLUMN profile SET").isLeft shouldBe true
  }

  it should "still parse ALTER COLUMN ... SET FIELDS (...)" in {
    val result = Parser(
      "ALTER TABLE users ALTER COLUMN profile SET FIELDS (city VARCHAR, followers INT)"
    )
    result.isRight shouldBe true
    result.toOption.get match {
      case AlterTable("users", _, Seq(AlterColumnFields("profile", fields, false)), _) =>
        fields.map(_.name) should contain inOrder ("city", "followers")
      case other => fail(s"Expected a single AlterColumnFields, got $other")
    }
  }

  it should "still parse a column that declares neither FIELDS nor a script" in {
    // optionalMultiFields: the empty fallback the column definition depends on.
    Parser("CREATE TABLE t (id INT, name VARCHAR)").isRight shouldBe true
  }

  it should "parse ALTER TABLE MAPPINGS" in {
    val sql = """ALTER TABLE orders (
                |  ADD COLUMN _last_updated TIMESTAMP DEFAULT _ingest.timestamp,
                |  SET MAPPING _meta.materialized_views = ["orders_with_customers_mv"]
                |)""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    println(stmt.sql)
    stmt.sql.replaceAll("\t", "  ") shouldBe sql
    stmt match {
      case AlterTable("orders", _, stmts, _) =>
        stmts.length shouldBe 2
        stmts.collect { case AddColumn(c, false) => c.name } should contain("_last_updated")
        stmts.collect { case AlterTableMapping(k, v) => (k, v) } should contain(
          ("_meta.materialized_views", StringValues(Seq(StringValue("orders_with_customers_mv"))))
        )
      case _ => fail("Expected AlterTable")
    }
  }

  it should "parse ALTER TABLE SETTINGS" in {
    val sql = """ALTER TABLE orders (
                |  ADD COLUMN _last_updated TIMESTAMP DEFAULT _ingest.timestamp,
                |  SET SETTING index.refresh_interval = "1s"
                |)""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    println(stmt.sql)
    stmt.sql.replaceAll("\t", "  ") shouldBe sql
    stmt match {
      case AlterTable("orders", _, stmts, _) =>
        stmts.length shouldBe 2
        stmts.collect { case AddColumn(c, false) => c.name } should contain("_last_updated")
        stmts.collect { case AlterTableSetting(k, v) => (k, v) } should contain(
          ("index.refresh_interval", StringValue("1s"))
        )
      case _ => fail("Expected AlterTable")
    }
  }

  it should "parse DESC TABLE statement" in {
    val sql = "DESC TABLE users"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case DescribeTable("users", _) =>
      case _                         => fail("Expected DescTable")
    }
  }

  it should "parse DESC without TABLE keyword" in {
    val sql = "DESC ecommerce"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case DescribeTable("ecommerce", _) =>
      case _                             => fail("Expected DescribeTable")
    }
  }

  it should "parse DESCRIBE without TABLE keyword" in {
    val sql = "DESCRIBE ecommerce"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case DescribeTable("ecommerce", _) =>
      case _                             => fail("Expected DescribeTable")
    }
  }

  it should "still parse DESC PIPELINE correctly" in {
    val sql = "DESC PIPELINE mypipe"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case DescribePipeline("mypipe", _) =>
      case _                             => fail("Expected DescribePipeline")
    }
  }

  behavior of "Parser DDL with Materialized View Statements"

  // SoftClient4ES#185 — single-table materialized views are SUPPORTED; the parser must keep
  // accepting them. Do not "fix" #185 by adding a JOIN requirement here.
  it should "parse a single-table CREATE MATERIALIZED VIEW (no JOIN)" in {
    val sql =
      """CREATE MATERIALIZED VIEW active_orders_mv
        |REFRESH EVERY 30 SECONDS
        |AS SELECT id, amount, status FROM orders WHERE status = 'active'""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case create: CreateMaterializedView =>
        create.view shouldBe "active_orders_mv"
        create.frequency shouldBe Some(Frequency(TransformTimeUnit.Seconds, 30))
        create.search.from.joinedTables shouldBe empty
        create.search.from.enrichmentRequired shouldBe false
      case other => fail(s"Expected CreateMaterializedView, got $other")
    }
  }

  it should "parse a single-table CREATE MATERIALIZED VIEW with neither WHERE nor GROUP BY" in {
    val sql = "CREATE MATERIALIZED VIEW orders_copy_mv AS SELECT id, amount FROM orders"
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case create: CreateMaterializedView =>
        create.frequency shouldBe None
        create.search.from.enrichmentRequired shouldBe false
      case other => fail(s"Expected CreateMaterializedView, got $other")
    }
  }

  it should "parse CREATE OR REPLACE MATERIALIZED VIEW with a JOIN and options" in {
    // 16s / 2s keeps `delay` and `user_latency` distinct (so a parser that swapped them would be
    // caught) while remaining a statement the engine accepts: this view is 4 transforms, and
    // Delay.validate(2s, 16s, 4) requires 2 x 2 x 4 = 16 <= 16.
    val sql =
      """CREATE OR REPLACE MATERIALIZED VIEW orders_with_customers_mv
        |REFRESH EVERY 16 SECONDS
        |WITH (delay = '2s', user_latency = '1s')
        |AS SELECT o.id, c.name AS customer_name
        |FROM orders AS o JOIN customers AS c ON o.customer_id = c.id
        |WHERE o.status = 'completed'""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case create: CreateMaterializedView =>
        create.orReplace shouldBe true
        create.frequency shouldBe Some(Frequency(TransformTimeUnit.Seconds, 16))
        create.delay shouldBe Some(Delay(TransformTimeUnit.Seconds, 2))
        create.search.from.joinedTables should contain only "customers"
        create.search.from.enrichmentRequired shouldBe true
      case other => fail(s"Expected CreateMaterializedView, got $other")
    }
  }

  // Story HELP-1b. `CreateMaterializedView.sql` rendered the frequency with NO separating space
  // (`... VIEW orders_mvREFRESH EVERY 8 SECONDS ...`), so the statement `SHOW CREATE MATERIALIZED
  // VIEW` hands back re-parsed as a view literally named `orders_mvREFRESH` and then failed. The
  // pre-existing MV round-trip row in `QuotedTableRoundTripSpec` carries no `REFRESH EVERY` clause,
  // which is exactly why nothing saw it. The `WITH`-only row is the control that shows the
  // neighbouring clause was always spaced correctly.
  //
  // Measured while falsifying this block: restoring the defect reddens exactly the three rows whose
  // view name is BARE, and the QUOTED row stays green - a closing quote terminates the identifier,
  // so `"sch"."mv"REFRESH` still tokenises. A regression suite for a missing separator must
  // therefore carry a BARE-name row; a quoted-only matrix would have certified the bug. Both the
  // no-frequency row and the quoted row are controls, not falsifiers.
  private val materializedViewFixedPoints = Seq(
    "CREATE MATERIALIZED VIEW mv AS SELECT id FROM orders",
    "CREATE MATERIALIZED VIEW mv REFRESH EVERY 30 SECONDS AS SELECT id FROM orders",
    "CREATE MATERIALIZED VIEW IF NOT EXISTS mv REFRESH EVERY 1 MINUTE AS SELECT id FROM orders",
    "CREATE MATERIALIZED VIEW mv WITH (delay = '1s') AS SELECT id FROM orders",
    "CREATE OR REPLACE MATERIALIZED VIEW mv REFRESH EVERY 60 SECONDS WITH (delay = '1s') AS SELECT id FROM orders",
    """CREATE MATERIALIZED VIEW "sch"."mv" REFRESH EVERY 2 HOURS AS SELECT id FROM orders"""
  )

  materializedViewFixedPoints.foreach { sql =>
    it should s"render a materialized view the parser accepts back: [$sql]" in {
      val parsed = Parser(sql)
      withClue(s"[$sql] ") { parsed.isRight shouldBe true }
      val stmt = parsed.toOption.get
      // Equality against the ORIGINAL statement, never `isRight`. On the corrupt render the two
      // happen to coincide (`mvREFRESH EVERY 30 SECONDS AS ...` fails at the `AS` keyword, because
      // `REFRESH EVERY` has been eaten into the name) - but they need not: a render that loses a
      // qualifier or a clause re-parses perfectly well into a DIFFERENT statement, which is the
      // failure mode `QuotedTableRoundTripSpec` was written for.
      Parser(stmt.sql) shouldBe Right(stmt)
    }
  }

  behavior of "Parser DDL with Pipeline Statements"

  it should "parse CREATE OR REPLACE PIPELINE" in {
    val sql =
      """CREATE OR REPLACE PIPELINE user_pipeline WITH PROCESSORS (
        |    SET (
        |        field = "name",
        |        if = "ctx.name == null",
        |        description = "DEFAULT 'anonymous'",
        |        ignore_failure = true,
        |        value = "anonymous"
        |    ),
        |    SCRIPT (
        |        description = "age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE))",
        |        lang = "painless",
        |        source = "def param1 = ctx.birthdate; def param2 = ZonedDateTime.now(ZoneId.of('Z')).toLocalDate(); ctx.age = (param1 == null) ? null : Long.valueOf(ChronoUnit.YEARS.between(param1, param2))",
        |        ignore_failure = true
        |    ),
        |    SET (
        |        field = "ingested_at",
        |        if = "ctx.ingested_at == null",
        |        description = "DEFAULT _ingest.timestamp",
        |        ignore_failure = true,
        |        value = "_ingest.timestamp"
        |    ),
        |    SCRIPT (
        |        description = "profile.seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY))",
        |        lang = "painless",
        |        source = "def param1 = ctx.profile?.join_date; def param2 = ZonedDateTime.now(ZoneId.of('Z')).toLocalDate(); ctx.profile.seniority = (param1 == null) ? null : Long.valueOf(ChronoUnit.DAYS.between(param1, param2))",
        |        ignore_failure = true
        |    ),
        |    DATE_INDEX_NAME (
        |        field = "birthdate",
        |        index_name_prefix = "users-",
        |        date_formats = ["yyyy-MM"],
        |        ignore_failure = true,
        |        date_rounding = "M",
        |        description = "PARTITION BY birthdate (MONTH)",
        |        separator = "-"
        |    ),
        |    SET (
        |        field = "_id",
        |        description = "PRIMARY KEY (id)",
        |        ignore_failure = false,
        |        ignore_empty_value = false,
        |        value = "{{id}}"
        |    ),
        |    ENRICH (
        |        description = "ENRICH WITH customers ON id = customer_id",
        |        policy_name = "user_enrichment",
        |        field = "user_id",
        |        target_field = "user_info",
        |        max_matches = 1,
        |        ignore_missing = true,
        |        override = false,
        |        shape_relation = "INTERSECTS"
        |    )
        |)""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case CreatePipeline("user_pipeline", _, false, true, processors, _) =>
        processors.size shouldBe 7
        processors.find(_.column == "name") match {
          case Some(
                SetProcessor(
                  IngestPipelineType.Default,
                  Some("DEFAULT 'anonymous'"),
                  "name",
                  StringValue("anonymous"),
                  None,
                  None,
                  None,
                  Some("ctx.name == null"),
                  true
                )
              ) =>
          case other => fail(s"Expected SetProcessor for name, got $other")
        }
        processors.find(_.column == "age") match {
          case Some(
                ScriptProcessor(
                  IngestPipelineType.Default,
                  Some("age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE))"),
                  "TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)",
                  "age",
                  SQLTypes.Int,
                  source,
                  true,
                  false, // materialized: a DDL-declared script IS executed here
                  _ // expr: the parsed AST, carried for the story-21.8 schema re-derivation
                )
              ) =>
            source should include(
              "def param1 = ctx.birthdate; def param2 = ZonedDateTime.now(ZoneId.of('Z')).toLocalDate(); ctx.age = (param1 == null) ? null : Long.valueOf(ChronoUnit.YEARS.between(param1, param2))"
            )
          case other => fail(s"Expected DdlScriptProcessor for age, got $other")
        }
        processors.find(_.column == "ingested_at") match {
          case Some(
                SetProcessor(
                  IngestPipelineType.Default,
                  Some("DEFAULT _ingest.timestamp"),
                  "ingested_at",
                  IngestTimestampValue,
                  None,
                  None,
                  None,
                  _,
                  true
                )
              ) =>
          case other => fail(s"Expected DdlDefaultValueProcessor for ingested_at, got $other")
        }
        processors.find(_.column == "profile.seniority") match {
          case Some(
                ScriptProcessor(
                  IngestPipelineType.Default,
                  Some(
                    "profile.seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY))"
                  ),
                  "DATE_DIFF(CURRENT_DATE, profile.join_date, DAY)",
                  "profile.seniority",
                  SQLTypes.Int,
                  source,
                  true,
                  false, // materialized: a DDL-declared script IS executed here
                  _ // expr: the parsed AST, carried for the story-21.8 schema re-derivation
                )
              ) =>
            source should include(
              "def param1 = ctx.profile?.join_date; def param2 = ZonedDateTime.now(ZoneId.of('Z')).toLocalDate(); ctx.profile.seniority = (param1 == null) ? null : Long.valueOf(ChronoUnit.DAYS.between(param1, param2))"
            )
          case other => fail(s"Expected DdlScriptProcessor for profile.seniority, got $other")
        }
        processors.find(_.column == "birthdate") match {
          case Some(
                DateIndexNameProcessor(
                  IngestPipelineType.Default,
                  Some("PARTITION BY birthdate (MONTH)"),
                  "birthdate",
                  "M",
                  List("yyyy-MM"),
                  "users-",
                  true
                )
              ) =>
          case other => fail(s"Expected DdlDateIndexNameProcessor for birthdate, got $other")
        }
        processors.find(_.column == "_id") match {
          case Some(
                PrimaryKeyProcessor(
                  IngestPipelineType.Default,
                  Some("PRIMARY KEY (id)"),
                  "_id",
                  cols,
                  false,
                  Some(false),
                  "\\|\\|",
                  false
                )
              ) =>
            cols should contain("id")
          case other => fail(s"Expected DdlPrimaryKeyProcessor for _id, got $other")
        }
        processors.find(_.column == "user_info") match {
          case Some(
                EnrichProcessor(
                  IngestPipelineType.Default,
                  Some("ENRICH WITH customers ON id = customer_id"),
                  "user_info",
                  "user_enrichment",
                  "user_id",
                  1,
                  false,
                  Some(true),
                  Some(false),
                  Some(EnrichShapeRelation.Intersects)
                )
              ) =>
          case other =>
            fail(s"Expected DdlEnrichProcessor for user_info, got $other")
        }

      case _ => fail("Expected CreatePipeline")
    }
  }

  it should "parse ALTER PIPELINE IF EXISTS" in {
    val sql =
      """ALTER PIPELINE IF EXISTS user_pipeline (
        |    ADD PROCESSOR SET (
        |        field = "status",
        |        if = "ctx.status == null",
        |        description = "status DEFAULT 'active'",
        |        ignore_failure = true,
        |        value = "active"
        |    ),
        |    DROP PROCESSOR SET (_id)
        |)""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case AlterPipeline("user_pipeline", ie, statements, _) if ie =>
        statements.size shouldBe 2
        statements.collect { case AddPipelineProcessor(p) => p } match {
          case SetProcessor(
                IngestPipelineType.Default,
                Some("status DEFAULT 'active'"),
                "status",
                StringValue("active"),
                None,
                None,
                None,
                Some("ctx.status == null"),
                true
              ) :: Nil =>
          case other => fail(s"Expected AddPipelineProcessor with SetProcessor, got $other")
        }
        statements.collect { case DropPipelineProcessor(IngestProcessorType.Set, f) =>
          f
        } should contain("_id")
      case _ => fail("Expected AlterPipeline")
    }
  }

  it should "parse DROP PIPELINE if exists" in {
    val sql = "DROP PIPELINE IF EXISTS user_pipeline"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case DropPipeline("user_pipeline", ie, _) if ie =>
      case _                                          => fail("Expected DropPipeline")
    }
  }

  behavior of "Parser DDL with Watcher Statements"

  val intervalTrigger: WatcherTrigger = IntervalWatcherTrigger(Delay(TransformTimeUnit.Minutes, 5))

  val cronTrigger: WatcherTrigger = CronWatcherTrigger("0 */5 * * * ?")

  val compareConditionWithValue: WatcherCondition = CompareWatcherCondition(
    left = "ctx.payload.hits.total",
    operator = GT,
    right = Left(IntValue(10))
  )

  val dateMathScript: DateTimeFunction with FunctionWithIdentifier with DateMathScript =
    DateSub(
      identifier = Identifier(CurrentDate()),
      interval = CalendarInterval(5, DAYS)
    )

  val compareConditionWithDateMathScript: WatcherCondition = CompareWatcherCondition(
    left = "ctx.execution_time",
    operator = GT,
    right = Right(
      dateMathScript.identifier.withFunctions(dateMathScript +: dateMathScript.identifier.functions)
    )
  )

  val scriptCondition: WatcherCondition = ScriptWatcherCondition(
    script = "ctx.payload.hits.total > params.threshold",
    params = ListMap("threshold" -> IntValue(10))
  )

  val searchInput: WatcherInput = SearchWatcherInput(
    index = Seq("my_index"),
    query = None,
    timeout = Some(Delay(TransformTimeUnit.Minutes, 2))
  )

  val simpleInput: WatcherInput = SimpleWatcherInput(
    payload = ObjectValue(
      ListMap("keys" -> StringValues(Seq(StringValue("value1"), StringValue("value2"))))
    )
  )

  val httpInput: WatcherInput = HttpInput(
    request = HttpRequest(
      url = Url("https://www.example.com/api/data"),
      method = Method.Get,
      headers = Some(Headers(ListMap("Authorization" -> StringValue("Bearer token")))),
      timeout = Some(Timeout(connection = Some(Delay(TransformTimeUnit.Seconds, 5)), read = None))
    )
  )

  val chainInput: WatcherInput = ChainInput(
    ListMap("search_data" -> searchInput, "http_data" -> httpInput)
  )

  val loggingAction: WatcherAction = LoggingAction(
    LoggingActionConfig(
      text = "Watcher triggered with {{ctx.payload.hits.total}} hits"
    ),
    foreach = Some("ctx.payload.hits.hits"),
    limit = Some(500)
  )

  val webhookScriptCondition: WatcherCondition = ScriptWatcherCondition(
    script = "ctx.payload.keys.size > params.threshold",
    params = ListMap("threshold" -> IntValue(1))
  )

  val url: Url =
    Url("https://example.com/webhook?watch_id=%7B%7Bctx.watch_id%7D%7D")

  val timeout: Timeout =
    Timeout(
      connection = Some(Delay(TransformTimeUnit.Seconds, 10)),
      read = Some(Delay(TransformTimeUnit.Seconds, 30))
    )

  val webhookAction: WatcherAction = WebhookAction(
    HttpRequest(
      url = url,
      method = Method.Post,
      headers = Some(Headers(ListMap("Content-Type" -> StringValue("application/json")))),
      body =
        Some(Body(StringValue("""{"message": "Watcher triggered with {{ctx.payload._value}}"}"""))),
      timeout = Some(timeout)
    ),
    foreach = Some("ctx.payload.keys"),
    limit = Some(2)
  )

  // Tests for CreateWatcher with different combinations of conditions, actions, triggers, and inputs

  it should "parses never condition with logging action, interval trigger and search input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM my_index WITHIN 2 MINUTES
        | NEVER DO
        | log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition shouldBe NeverWatcherCondition
        create.trigger shouldBe intervalTrigger
        create.actions.get("log_action") shouldBe Some(loggingAction)
        create.input shouldBe searchInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"interval":"5m"}},"input":{"search":{"request":{"indices":["my_index"],"body":{"query":{"match_all":{}}}},"timeout":"2m"}},"condition":{"never":{}},"actions":{"log_action":{"foreach":"ctx.payload.hits.hits","max_iterations":500,"logging":{"text":"Watcher triggered with {{ctx.payload.hits.total}} hits","level":"info"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses never condition with webhook action, interval trigger and simple input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | WITH INPUT (keys = ["value1","value2"])
        | NEVER DO
        | webhook_action AS WEBHOOK POST "https://example.com:443/webhook?watch_id=%7B%7Bctx.watch_id%7D%7D" HEADERS ("Content-Type" = "application/json") BODY "{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}" TIMEOUT (connection = "10s", read = "30s") FOREACH "ctx.payload.keys" LIMIT 2
        |END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition shouldBe NeverWatcherCondition
        create.trigger shouldBe intervalTrigger
        create.input shouldBe simpleInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"interval":"5m"}},"input":{"simple":{"keys":["value1","value2"]}},"condition":{"never":{}},"actions":{"webhook_action":{"foreach":"ctx.payload.keys","max_iterations":2,"webhook":{"scheme":"https","host":"example.com","port":443,"method":"post","path":"/webhook","headers":{"Content-Type":"application/json"},"params":{"watch_id":"{{ctx.watch_id}}"},"body":"{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}","connection_timeout":"10s","read_timeout":"30s"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses always condition with logging action, interval trigger and search input" in {
    val sql = """CREATE OR REPLACE WATCHER my_watcher AS
                | EVERY 5 MINUTES
                | FROM my_index WITHIN 2 MINUTES
                | ALWAYS DO
                | log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500
                | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition shouldBe AlwaysWatcherCondition
        create.trigger shouldBe intervalTrigger
        create.actions.get("log_action") shouldBe Some(loggingAction)
        create.input shouldBe searchInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"interval":"5m"}},"input":{"search":{"request":{"indices":["my_index"],"body":{"query":{"match_all":{}}}},"timeout":"2m"}},"condition":{"always":{}},"actions":{"log_action":{"foreach":"ctx.payload.hits.hits","max_iterations":500,"logging":{"text":"Watcher triggered with {{ctx.payload.hits.total}} hits","level":"info"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses always condition with webhook action, interval trigger and simple input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | WITH INPUT (keys = ["value1","value2"])
        | ALWAYS DO
        | webhook_action AS WEBHOOK POST "https://example.com:443/webhook?watch_id=%7B%7Bctx.watch_id%7D%7D" HEADERS ("Content-Type" = "application/json") BODY "{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}" TIMEOUT (connection = "10s", read = "30s") FOREACH "ctx.payload.keys" LIMIT 2
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition shouldBe AlwaysWatcherCondition
        create.trigger shouldBe intervalTrigger
        create.input shouldBe simpleInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"interval":"5m"}},"input":{"simple":{"keys":["value1","value2"]}},"condition":{"always":{}},"actions":{"webhook_action":{"foreach":"ctx.payload.keys","max_iterations":2,"webhook":{"scheme":"https","host":"example.com","port":443,"method":"post","path":"/webhook","headers":{"Content-Type":"application/json"},"params":{"watch_id":"{{ctx.watch_id}}"},"body":"{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}","connection_timeout":"10s","read_timeout":"30s"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses compare condition with value, logging action, interval trigger and search input" in {
    val sql = """CREATE OR REPLACE WATCHER my_watcher AS
                | EVERY 5 MINUTES
                | FROM my_index WITHIN 2 MINUTES
                | WHEN ctx.payload.hits.total > 10
                | DO
                | log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500
                | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition.sql shouldBe compareConditionWithValue.sql
        create.trigger shouldBe intervalTrigger
        create.actions.get("log_action") shouldBe Some(loggingAction)
        create.input shouldBe searchInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"interval":"5m"}},"input":{"search":{"request":{"indices":["my_index"],"body":{"query":{"match_all":{}}}},"timeout":"2m"}},"condition":{"compare":{"ctx.payload.hits.total":{"gt":10}}},"actions":{"log_action":{"foreach":"ctx.payload.hits.hits","max_iterations":500,"logging":{"text":"Watcher triggered with {{ctx.payload.hits.total}} hits","level":"info"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses compare condition with value, webhook action, interval trigger and simple input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | WITH INPUT (keys = ["value1","value2"])
        | WHEN ctx.payload.hits.total > 10
        | DO
        | webhook_action AS WEBHOOK POST "https://example.com:443/webhook?watch_id=%7B%7Bctx.watch_id%7D%7D" HEADERS ("Content-Type" = "application/json") BODY "{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}" TIMEOUT (connection = "10s", read = "30s") FOREACH "ctx.payload.keys" LIMIT 2
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition.sql shouldBe compareConditionWithValue.sql
        create.trigger shouldBe intervalTrigger
        create.input shouldBe simpleInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"interval":"5m"}},"input":{"simple":{"keys":["value1","value2"]}},"condition":{"compare":{"ctx.payload.hits.total":{"gt":10}}},"actions":{"webhook_action":{"foreach":"ctx.payload.keys","max_iterations":2,"webhook":{"scheme":"https","host":"example.com","port":443,"method":"post","path":"/webhook","headers":{"Content-Type":"application/json"},"params":{"watch_id":"{{ctx.watch_id}}"},"body":"{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}","connection_timeout":"10s","read_timeout":"30s"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses compare condition with date math script, logging action, interval trigger and search input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM my_index WITHIN 2 MINUTES
        | WHEN ctx.execution_time > DATE_SUB(CURRENT_DATE, INTERVAL 5 DAY)
        | DO
        | log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition.sql shouldBe compareConditionWithDateMathScript.sql
        create.trigger shouldBe intervalTrigger
        create.actions.get("log_action") shouldBe Some(loggingAction)
        create.input shouldBe searchInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"interval":"5m"}},"input":{"search":{"request":{"indices":["my_index"],"body":{"query":{"match_all":{}}}},"timeout":"2m"}},"condition":{"compare":{"ctx.execution_time":{"gt":"now-5d/d"}}},"actions":{"log_action":{"foreach":"ctx.payload.hits.hits","max_iterations":500,"logging":{"text":"Watcher triggered with {{ctx.payload.hits.total}} hits","level":"info"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses compare condition with date math script, webhook action, interval trigger and simple input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | WITH INPUT (keys = ["value1","value2"])
        | WHEN ctx.execution_time > DATE_SUB(CURRENT_DATE, INTERVAL 5 DAY)
        | DO
        | webhook_action AS WEBHOOK POST "https://example.com:443/webhook?watch_id=%7B%7Bctx.watch_id%7D%7D" HEADERS ("Content-Type" = "application/json") BODY "{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}" TIMEOUT (connection = "10s", read = "30s") FOREACH "ctx.payload.keys" LIMIT 2
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition.sql shouldBe compareConditionWithDateMathScript.sql
        create.trigger shouldBe intervalTrigger
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"interval":"5m"}},"input":{"simple":{"keys":["value1","value2"]}},"condition":{"compare":{"ctx.execution_time":{"gt":"now-5d/d"}}},"actions":{"webhook_action":{"foreach":"ctx.payload.keys","max_iterations":2,"webhook":{"scheme":"https","host":"example.com","port":443,"method":"post","path":"/webhook","headers":{"Content-Type":"application/json"},"params":{"watch_id":"{{ctx.watch_id}}"},"body":"{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}","connection_timeout":"10s","read_timeout":"30s"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses script condition with logging action, interval trigger and search input" in {
    val sql = """CREATE OR REPLACE WATCHER my_watcher AS
                | EVERY 5 MINUTES
                | FROM my_index WITHIN 2 MINUTES
                | WHEN SCRIPT 'ctx.payload.hits.total > params.threshold' USING LANG 'painless' WITH PARAMS (threshold = 10) RETURNS TRUE
                | DO
                | log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500
                | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition.sql shouldBe scriptCondition.sql
        create.trigger shouldBe intervalTrigger
        create.actions.get("log_action") shouldBe Some(loggingAction)
        create.input shouldBe searchInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"interval":"5m"}},"input":{"search":{"request":{"indices":["my_index"],"body":{"query":{"match_all":{}}}},"timeout":"2m"}},"condition":{"script":{"source":"ctx.payload.hits.total > params.threshold","lang":"painless","params":{"threshold":10}}},"actions":{"log_action":{"foreach":"ctx.payload.hits.hits","max_iterations":500,"logging":{"text":"Watcher triggered with {{ctx.payload.hits.total}} hits","level":"info"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses script condition with webhook action, interval trigger and simple input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | WITH INPUT (keys = ["value1","value2"])
        | WHEN SCRIPT 'ctx.payload.keys.size > params.threshold' USING LANG 'painless' WITH PARAMS (threshold = 1) RETURNS TRUE
        | DO
        | webhook_action AS WEBHOOK POST "https://example.com:443/webhook?watch_id=%7B%7Bctx.watch_id%7D%7D" HEADERS ("Content-Type" = "application/json") BODY "{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}" TIMEOUT (connection = "10s", read = "30s") FOREACH "ctx.payload.keys" LIMIT 2
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition.sql shouldBe webhookScriptCondition.sql
        create.trigger shouldBe intervalTrigger
        create.input shouldBe simpleInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"interval":"5m"}},"input":{"simple":{"keys":["value1","value2"]}},"condition":{"script":{"source":"ctx.payload.keys.size > params.threshold","lang":"painless","params":{"threshold":1}}},"actions":{"webhook_action":{"foreach":"ctx.payload.keys","max_iterations":2,"webhook":{"scheme":"https","host":"example.com","port":443,"method":"post","path":"/webhook","headers":{"Content-Type":"application/json"},"params":{"watch_id":"{{ctx.watch_id}}"},"body":"{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}","connection_timeout":"10s","read_timeout":"30s"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses script condition with logging action, cron trigger and search input" in {
    val sql = """CREATE OR REPLACE WATCHER my_watcher AS
                | AT SCHEDULE '0 */5 * * * ?'
                | FROM my_index WITHIN 2 MINUTES
                | WHEN SCRIPT 'ctx.payload.hits.total > params.threshold' USING LANG 'painless' WITH PARAMS (threshold = 10) RETURNS TRUE
                | DO
                | log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500
                | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition.sql shouldBe scriptCondition.sql
        create.trigger.sql shouldBe cronTrigger.sql
        create.actions.get("log_action") shouldBe Some(loggingAction)
        create.input shouldBe searchInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"cron":"0 */5 * * * ?"}},"input":{"search":{"request":{"indices":["my_index"],"body":{"query":{"match_all":{}}}},"timeout":"2m"}},"condition":{"script":{"source":"ctx.payload.hits.total > params.threshold","lang":"painless","params":{"threshold":10}}},"actions":{"log_action":{"foreach":"ctx.payload.hits.hits","max_iterations":500,"logging":{"text":"Watcher triggered with {{ctx.payload.hits.total}} hits","level":"info"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses script condition with webhook action, cron trigger and simple input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | AT SCHEDULE '0 */5 * * * ?'
        | WITH INPUT (keys = ["value1","value2"])
        | WHEN SCRIPT 'ctx.payload.keys.size > params.threshold' USING LANG 'painless' WITH PARAMS (threshold = 1) RETURNS TRUE
        | DO
        | webhook_action AS WEBHOOK POST "https://example.com:443/webhook?watch_id=%7B%7Bctx.watch_id%7D%7D" HEADERS ("Content-Type" = "application/json") BODY "{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}" TIMEOUT (connection = "10s", read = "30s") FOREACH "ctx.payload.keys" LIMIT 2
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition.sql shouldBe webhookScriptCondition.sql
        create.trigger.sql shouldBe cronTrigger.sql
        create.input shouldBe simpleInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"cron":"0 */5 * * * ?"}},"input":{"simple":{"keys":["value1","value2"]}},"condition":{"script":{"source":"ctx.payload.keys.size > params.threshold","lang":"painless","params":{"threshold":1}}},"actions":{"webhook_action":{"foreach":"ctx.payload.keys","max_iterations":2,"webhook":{"scheme":"https","host":"example.com","port":443,"method":"post","path":"/webhook","headers":{"Content-Type":"application/json"},"params":{"watch_id":"{{ctx.watch_id}}"},"body":"{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}","connection_timeout":"10s","read_timeout":"30s"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses script condition with multiple actions, cron trigger and simple input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | AT SCHEDULE '0 */5 * * * ?'
        | WITH INPUT (keys = ["value1","value2"])
        | WHEN SCRIPT 'ctx.payload.keys.size > params.threshold' USING LANG 'painless' WITH PARAMS (threshold = 1) RETURNS TRUE
        | DO
        | log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500,
        | webhook_action AS WEBHOOK POST "https://example.com:443/webhook?watch_id=%7B%7Bctx.watch_id%7D%7D" HEADERS ("Content-Type" = "application/json") BODY "{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}" TIMEOUT (connection = "10s", read = "30s") FOREACH "ctx.payload.keys" LIMIT 2
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition.sql shouldBe webhookScriptCondition.sql
        create.trigger.sql shouldBe cronTrigger.sql
        create.actions.get("log_action") shouldBe Some(loggingAction)
        create.input shouldBe simpleInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"cron":"0 */5 * * * ?"}},"input":{"simple":{"keys":["value1","value2"]}},"condition":{"script":{"source":"ctx.payload.keys.size > params.threshold","lang":"painless","params":{"threshold":1}}},"actions":{"log_action":{"foreach":"ctx.payload.hits.hits","max_iterations":500,"logging":{"text":"Watcher triggered with {{ctx.payload.hits.total}} hits","level":"info"}},"webhook_action":{"foreach":"ctx.payload.keys","max_iterations":2,"webhook":{"scheme":"https","host":"example.com","port":443,"method":"post","path":"/webhook","headers":{"Content-Type":"application/json"},"params":{"watch_id":"{{ctx.watch_id}}"},"body":"{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}","connection_timeout":"10s","read_timeout":"30s"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses script condition with multiple actions, cron trigger and http input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | AT SCHEDULE '0 */5 * * * ?'
        | WITH INPUT GET PROTOCOL https HOST "www.example.com" PATH "/api/data" HEADERS ("Authorization" = "Bearer token") TIMEOUT (connection = "5s")
        | WHEN SCRIPT 'ctx.payload.keys.size > params.threshold' USING LANG 'painless' WITH PARAMS (threshold = 1) RETURNS TRUE
        | DO
        | log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500,
        | webhook_action AS WEBHOOK POST "https://example.com:443/webhook?watch_id=%7B%7Bctx.watch_id%7D%7D" HEADERS ("Content-Type" = "application/json") BODY "{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}" TIMEOUT (connection = "10s", read = "30s") FOREACH "ctx.payload.keys" LIMIT 2
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition.sql shouldBe webhookScriptCondition.sql
        create.trigger.sql shouldBe cronTrigger.sql
        create.actions.get("log_action") shouldBe Some(loggingAction)
        create.input shouldBe httpInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"cron":"0 */5 * * * ?"}},"input":{"http":{"request":{"scheme":"https","host":"www.example.com","port":443,"method":"get","path":"/api/data","headers":{"Authorization":"Bearer token"},"connection_timeout":"5s"}}},"condition":{"script":{"source":"ctx.payload.keys.size > params.threshold","lang":"painless","params":{"threshold":1}}},"actions":{"log_action":{"foreach":"ctx.payload.hits.hits","max_iterations":500,"logging":{"text":"Watcher triggered with {{ctx.payload.hits.total}} hits","level":"info"}},"webhook_action":{"foreach":"ctx.payload.keys","max_iterations":2,"webhook":{"scheme":"https","host":"example.com","port":443,"method":"post","path":"/webhook","headers":{"Content-Type":"application/json"},"params":{"watch_id":"{{ctx.watch_id}}"},"body":"{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}","connection_timeout":"10s","read_timeout":"30s"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  it should "parses script condition with multiple actions, cron trigger and chain input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | AT SCHEDULE '0 */5 * * * ?'
        | WITH INPUTS search_data AS FROM my_index WITHIN 2 MINUTES, http_data AS GET PROTOCOL https HOST "www.example.com" PATH "/api/data" HEADERS ("Authorization" = "Bearer token") TIMEOUT (connection = "5s")
        | WHEN SCRIPT 'ctx.payload.keys.size > params.threshold' USING LANG 'painless' WITH PARAMS (threshold = 1) RETURNS TRUE
        | DO
        | log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500,
        | webhook_action AS WEBHOOK POST "https://example.com:443/webhook?watch_id=%7B%7Bctx.watch_id%7D%7D" HEADERS ("Content-Type" = "application/json") BODY "{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}" TIMEOUT (connection = "10s", read = "30s") FOREACH "ctx.payload.keys" LIMIT 2
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case create: CreateWatcher =>
        create.name shouldBe "my_watcher"
        create.condition.sql shouldBe webhookScriptCondition.sql
        create.trigger.sql shouldBe cronTrigger.sql
        create.actions.get("log_action") shouldBe Some(loggingAction)
        create.input shouldBe chainInput
        val json = create.watcher.node
        println(json.toPrettyString)
        json.toString shouldBe """{"trigger":{"schedule":{"cron":"0 */5 * * * ?"}},"input":{"chain":{"inputs":[{"search_data":{"search":{"request":{"indices":["my_index"],"body":{"query":{"match_all":{}}}},"timeout":"2m"}}},{"http_data":{"http":{"request":{"scheme":"https","host":"www.example.com","port":443,"method":"get","path":"/api/data","headers":{"Authorization":"Bearer token"},"connection_timeout":"5s"}}}}]}},"condition":{"script":{"source":"ctx.payload.keys.size > params.threshold","lang":"painless","params":{"threshold":1}}},"actions":{"log_action":{"foreach":"ctx.payload.hits.hits","max_iterations":500,"logging":{"text":"Watcher triggered with {{ctx.payload.hits.total}} hits","level":"info"}},"webhook_action":{"foreach":"ctx.payload.keys","max_iterations":2,"webhook":{"scheme":"https","host":"example.com","port":443,"method":"post","path":"/webhook","headers":{"Content-Type":"application/json"},"params":{"watch_id":"{{ctx.watch_id}}"},"body":"{\"message\": \"Watcher triggered with {{ctx.payload._value}}\"}","connection_timeout":"10s","read_timeout":"30s"}}}}"""
      case _ => fail("Expected CreateWatcher")
    }
  }

  // --- #191: a watcher search input has no join engine behind it ---

  it should "parse a search input over several indices" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM logs-2025, logs-2024 WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case create: CreateWatcher =>
        create.input shouldBe SearchWatcherInput(
          index = Seq("logs-2025", "logs-2024"),
          query = None,
          timeout = Some(Delay(TransformTimeUnit.Minutes, 2))
        )
      case other => fail(s"Expected CreateWatcher, got $other")
    }
  }

  // The join guard runs in the continuation of `from ~ opt(where) ~ withinTimeout`, so the WHERE
  // has to keep flowing into the input on the accepted path.
  /** The second instance of #211's value-discard trap, found sweeping the other node builders:
    * `indexAliases.foreach { alias => aliasesNode.set(…) }` left both `foreach`'s `U` and
    * `ObjectNode.set`'s `T` free, so they inferred `Nothing` together and the call site got a cast
    * that threw. Every partitioned CREATE TABLE declaring an alias died with a ClassCastException
    * before its template was sent — `GatewayApi.createIndexOrTemplate` is the production caller.
    */
  it should "build the index template of a partitioned table declaring an alias" in {
    val sql =
      """CREATE TABLE events (id KEYWORD, ts TIMESTAMP)
        | PARTITION BY ts (DAY),
        | OPTIONS (aliases = (events_all = (routing = "r")))""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case create: CreateTable =>
        val template = create.schema.indexTemplate.toString
        template should include("\"index_patterns\":[\"events-*\"]")
        template should include("\"aliases\":{\"events_all\":")
      case other => fail(s"Expected CreateTable, got $other")
    }
  }

  /** #211 — `ObjectNode.set` is `<T extends JsonNode> T set(…)`, and the `query` assignment sits in
    * a `match` in statement position. The other branch's `Unit` used to force `T` to unify with
    * `Unit`, so scalac inferred `Nothing` and emitted a cast to `BoxedUnit`: **every** watcher
    * carrying a WHERE died with a `ClassCastException` before its JSON reached Elasticsearch. No
    * previous watcher test used a WHERE, so `query` was always `None` and only the safe branch ran.
    */
  it should "build the watcher JSON for a search input with a WHERE clause" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM logs-2025 WHERE level = 'ERROR' WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case create: CreateWatcher =>
        // `criteriaToNode` is stubbed to an empty object in this spec — the bridge specs assert
        // the real query body. What matters here is that building it does not throw.
        create.watcher.node.toString shouldBe
          """{"trigger":{"schedule":{"interval":"5m"}},"input":{"search":{"request":{"indices":["logs-2025"],"body":{"query":{}}},"timeout":"2m"}},"condition":{"always":{}},"actions":{"log_action":{"logging":{"text":"Watcher triggered","level":"info"}}}}"""
      case other => fail(s"Expected CreateWatcher, got $other")
    }
  }

  it should "parse a search input with a WHERE clause" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM logs-2025 WHERE level = 'ERROR' WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case create: CreateWatcher =>
        create.input match {
          case input: SearchWatcherInput =>
            input.index shouldBe Seq("logs-2025")
            input.query.map(_.sql) shouldBe Some("level = 'ERROR'")
            input.timeout shouldBe Some(Delay(TransformTimeUnit.Minutes, 2))
          case other => fail(s"Expected SearchWatcherInput, got $other")
        }
      case other => fail(s"Expected CreateWatcher, got $other")
    }
  }

  /** The `FROM` of a watcher input parses through the same `from` production as a `SELECT`, so a
    * `JOIN` used to parse and then be silently dropped — the watcher watched the first table only,
    * with no error and no warning. Rejecting it is the contract until (if ever) it is implemented.
    */
  private val watcherJoinRejection = "JOIN is not supported in a watcher input"

  it should "reject a JOIN in a watcher search input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders o JOIN customers c ON o.customer_id = c.id WHERE o.status = 'FAILED' WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    val result = Parser(sql)
    result.isLeft shouldBe true
    val msg = result.swap.toOption.get.msg
    msg should include(watcherJoinRejection)
    msg should include("JOIN customers")
    msg should include("MATERIALIZED VIEW")
  }

  it should "reject an outer JOIN in a CREATE WATCHER search input" in {
    val sql =
      """CREATE WATCHER IF NOT EXISTS my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders o LEFT JOIN customers c ON o.customer_id = c.id WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    val result = Parser(sql)
    result.isLeft shouldBe true
    result.swap.toOption.get.msg should include(watcherJoinRejection)
  }

  // The guard sits in the continuation of `from ~ opt(where) ~ withinTimeout`, so it must not
  // depend on the two optional clauses being present — this is the barest shape that can carry a
  // JOIN.
  it should "reject a JOIN in a watcher search input with neither WHERE nor WITHIN" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders JOIN customers ON orders.customer_id = customers.id
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    val result = Parser(sql)
    result.isLeft shouldBe true
    result.swap.toOption.get.msg should include(watcherJoinRejection)
  }

  // CROSS JOIN is the one join type `Join.validate` accepts without an ON clause — the rejection
  // must not be an accident of the missing ON.
  it should "reject a CROSS JOIN in a watcher search input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders CROSS JOIN customers WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    val result = Parser(sql)
    result.isLeft shouldBe true
    result.swap.toOption.get.msg should include("CROSS JOIN customers")
  }

  it should "report every join of a chain in a watcher search input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM a JOIN b ON a.id = b.id JOIN c ON b.id = c.id WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    val result = Parser(sql)
    result.isLeft shouldBe true
    val msg = result.swap.toOption.get.msg
    msg should include("JOIN b ON a.id = b.id")
    msg should include("JOIN c ON b.id = c.id")
  }

  it should "reject an UNNEST in a watcher search input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders JOIN UNNEST(orders.items) AS item WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    val result = Parser(sql)
    result.isLeft shouldBe true
    result.swap.toOption.get.msg should include(watcherJoinRejection)
  }

  it should "reject a JOIN in a chained watcher search input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | WITH INPUTS search_data AS FROM orders o JOIN customers c ON o.customer_id = c.id WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    val result = Parser(sql)
    result.isLeft shouldBe true
    result.swap.toOption.get.msg should include(watcherJoinRejection)
  }

  // --- #212: the FROM aliases are flattened away, so the WHERE must not keep them ---

  /** `f.tables.map(_.name)` drops the alias from the index list. If the criteria keeps the
    * qualifier, the watcher queries `o.status` — a field that exists in no index — and silently
    * never matches. `.sql` still renders the qualified form (it is the re-parseable round trip);
    * `Identifier.name` is what the bridge turns into the ES field, so that is what these assert.
    */
  private def watcherCriteriaIdentifiers(sql: String): Seq[Identifier] = {
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case create: CreateWatcher =>
        create.input match {
          case input: SearchWatcherInput =>
            input.query.map(_.referencedIdentifiers).getOrElse(Nil)
          case other => fail(s"Expected SearchWatcherInput, got $other")
        }
      case other => fail(s"Expected CreateWatcher, got $other")
    }
  }

  it should "resolve an alias-qualified WHERE in a watcher search input" in {
    val identifiers = watcherCriteriaIdentifiers(
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders o WHERE o.status = 'FAILED' WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    )
    identifiers.map(_.name) shouldBe Seq("status")
    identifiers.map(_.table) shouldBe Seq(Some("orders"))
  }

  it should "resolve a table-qualified WHERE in a watcher search input" in {
    val identifiers = watcherCriteriaIdentifiers(
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders WHERE orders.status = 'FAILED' WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    )
    identifiers.map(_.name) shouldBe Seq("status")
  }

  // A dotted name whose head matches no table is a nested field, not a qualifier — it must
  // survive untouched.
  it should "leave a nested field path alone in a watcher search input" in {
    val identifiers = watcherCriteriaIdentifiers(
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders WHERE items.price > 10 WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    )
    identifiers.map(_.name) shouldBe Seq("items.price")
    identifiers.map(_.table) shouldBe Seq(None)
  }

  /** One Elasticsearch search applies one query to every index it names, so any table-qualified
    * predicate over a multi-index FROM is unserviceable — whether it correlates the indices (an
    * ANSI-89 join, #191's defect in comma form) or merely scopes to one of them. Each of these
    * shapes defeats a narrower "identifiers from two different tables" test.
    */
  private val multiIndexQualifierRejection =
    "cannot qualify a column by table when it searches several indices"

  it should "reject a WHERE that correlates two indices in a watcher search input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders o, customers c WHERE o.customer_id = c.id WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    val result = Parser(sql)
    result.isLeft shouldBe true
    val msg = result.swap.toOption.get.msg
    msg should include(multiIndexQualifierRejection)
    msg should include("orders, customers")
    msg should include("MATERIALIZED VIEW")
  }

  // Scoping a predicate to one of several indices is equally unserviceable: the predicate would
  // silently be applied to the other index too.
  it should "reject a WHERE qualified with a single index in a multi-index watcher input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders, refunds WHERE orders.status = 'FAILED' WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    Parser(sql).swap.toOption.get.msg should include(multiIndexQualifierRejection)
  }

  // A correlation hidden in a function argument: only one operand resolves to a table, so a
  // "two distinct tables" test would wave this through.
  it should "reject a correlation wrapped in a function in a watcher search input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders o, customers c WHERE o.id = LOWER(c.id) WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    Parser(sql).swap.toOption.get.msg should include(multiIndexQualifierRejection)
  }

  // A self-join through duplicate table names. Before story BIDC-8 the alias map kept only the
  // last alias, so `o.id` never resolved and only `p.parent_id` carried a table; since BIDC-8 both
  // resolve through `From.aliasesToTable`. Either way the guard fires — it tests "any qualifier",
  // not "two distinct tables", which a one-sided resolution would have defeated.
  it should "reject a self-correlation through duplicate table names in a watcher input" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders o, orders p WHERE o.id = p.parent_id WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    Parser(sql).swap.toOption.get.msg should include(multiIndexQualifierRejection)
  }

  /** The arity guard added to `Identifier.update` for this: a bare name matching a table used to be
    * rewritten to the empty string, so a column sharing its index's name queried a nameless field.
    * Unqualified names must survive resolution untouched.
    */
  it should "not mistake a column sharing its table's name for a qualifier" in {
    val identifiers = watcherCriteriaIdentifiers(
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM status WHERE status = 'done' WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    )
    identifiers.map(_.name) shouldBe Seq("status")
  }

  it should "not mistake a column sharing its table's alias for a qualifier" in {
    val identifiers = watcherCriteriaIdentifiers(
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders o WHERE o = 1 WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    )
    identifiers.map(_.name) shouldBe Seq("o")
  }

  // `FROM a, b` remains a legitimate multi-index search — only a WHERE spanning both is a join.
  it should "accept a multi-index watcher search input whose WHERE spans neither table" in {
    val identifiers = watcherCriteriaIdentifiers(
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM logs-2025, logs-2024 WHERE level = 'ERROR' WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    )
    identifiers.map(_.name) shouldBe Seq("level")
  }

  it should "accept several predicates qualified with the same alias" in {
    val identifiers = watcherCriteriaIdentifiers(
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM orders o WHERE o.status = 'FAILED' AND o.total > 100 WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered" AT INFO
        | END""".stripMargin
    )
    identifiers.map(_.name) shouldBe Seq("status", "total")
  }

  behavior of "Parser DDL with Enrich Statements"

  it should "parse CREATE ENRICH POLICY without WHERE clause" in {
    val sql =
      """CREATE ENRICH POLICY simple_policy
        |FROM users
        |ON user_id
        |ENRICH name, email
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case CreateEnrichPolicy(
            "simple_policy",
            EnrichPolicyType.Match,
            Seq("users"),
            "user_id",
            List("name", "email"),
            None, // ✅ Pas de WHERE
            false, // ✅ Pas de OR REPLACE
            false,
            _
          ) => // success
      case _ => fail("Expected CreateEnrichPolicy without WHERE")
    }
  }

  it should "parse CREATE ENRICH POLICY without OR REPLACE" in {
    val sql =
      """CREATE ENRICH POLICY new_policy
        |FROM users
        |ON user_id
        |ENRICH name
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case CreateEnrichPolicy(_, _, _, _, _, _, orReplace, _, _) =>
        orReplace shouldBe false
      case _ => fail("Expected CreateEnrichPolicy")
    }
  }

  it should "parse CREATE MATCH ENRICH POLICY" in {
    val sql =
      """CREATE OR REPLACE ENRICH POLICY my_policy
            |FROM source_index
            |ON id
            |ENRICH user_id, user_email
            |WHERE active = true
            |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case CreateEnrichPolicy(
            "my_policy",
            EnrichPolicyType.Match,
            Seq("source_index"),
            "id",
            List("user_id", "user_email"),
            Some(whereClause),
            true,
            false,
            _
          ) => // success
        whereClause.sql should include("active = true")
      case _ => fail("Expected CreateEnrichPolicy")
    }
  }

  it should "parse CREATE GEO_MATCH ENRICH POLICY" in {
    val sql =
      """CREATE OR REPLACE ENRICH POLICY my_policy
        |TYPE GEO_MATCH
        |FROM source_index
        |ON id
        |ENRICH user_id, user_email
        |WHERE active = true
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case CreateEnrichPolicy(
            "my_policy",
            EnrichPolicyType.GeoMatch,
            Seq("source_index"),
            "id",
            List("user_id", "user_email"),
            Some(whereClause),
            true,
            false,
            _
          ) => // success
        whereClause.sql should include("active = true")
      case _ => fail("Expected CreateEnrichPolicy")
    }
  }

  it should "parse CREATE RANGE ENRICH POLICY" in {
    val sql =
      """CREATE OR REPLACE ENRICH POLICY my_policy
        |TYPE RANGE
        |FROM source_index
        |ON id
        |ENRICH user_id, user_email
        |WHERE active = true
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case CreateEnrichPolicy(
            "my_policy",
            EnrichPolicyType.Range,
            Seq("source_index"),
            "id",
            List("user_id", "user_email"),
            Some(whereClause),
            true,
            false,
            _
          ) => // success
        whereClause.sql should include("active = true")
      case _ => fail("Expected CreateEnrichPolicy")
    }
  }

  it should "parse CREATE ENRICH POLICY with multiple source indices" in {
    val sql =
      """CREATE ENRICH POLICY multi_source_policy
        |FROM users, customers, partners
        |ON contact_id
        |ENRICH name, email, company
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case CreateEnrichPolicy(
            "multi_source_policy",
            _,
            Seq("users", "customers", "partners"), // ✅ 3 indices
            "contact_id",
            List("name", "email", "company"),
            _,
            _,
            _,
            _
          ) => // success
      case _ => fail("Expected CreateEnrichPolicy with multiple indices")
    }
  }

  it should "parse ENRICH without parentheses" in {
    val sql =
      """CREATE ENRICH POLICY policy_no_parens
        |FROM users
        |ON user_id
        |ENRICH name, email, country
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case CreateEnrichPolicy(_, _, _, _, List("name", "email", "country"), _, _, _, _) =>
      // success
      case _ => fail("Expected CreateEnrichPolicy")
    }
  }

  it should "generate correct SQL for CREATE ENRICH POLICY" in {
    val policy = CreateEnrichPolicy(
      name = "test_policy",
      policyType = EnrichPolicyType.Match,
      from = Seq("users"),
      on = "user_id",
      enrichFields = List("name", "email"),
      where = None,
      orReplace = true,
      ifNotExists = false
    )

    val expectedSql =
      """CREATE OR REPLACE ENRICH POLICY test_policy
        |TYPE MATCH
        |FROM users
        |ON user_id
        |ENRICH name, email""".stripMargin.replaceAll("\n", " ").trim

    policy.sql.replaceAll("\\s+", " ").trim should include(
      "CREATE OR REPLACE ENRICH POLICY test_policy"
    )
    policy.sql should include("FROM users")
    policy.sql should include("ON user_id")
    policy.sql should include("ENRICH name, email")
  }

  it should "round-trip parse and generate SQL" in {
    val originalSql =
      """CREATE ENRICH POLICY round_trip_test
        |FROM users
        |ON user_id
        |ENRICH name, email
        |WHERE active = true
        |""".stripMargin

    val parsed = Parser(originalSql).toOption.get
    val regeneratedSql = parsed.sql
    val reparsed = Parser(regeneratedSql)

    reparsed.isRight shouldBe true
    reparsed.toOption.get shouldBe parsed
  }

  it should "parse DROP ENRICH POLICY" in {
    val sql = "DROP ENRICH POLICY IF EXISTS my_policy"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case DropEnrichPolicy("my_policy", true, _) => // success
      case _                                      => fail("Expected DropEnrichPolicy")
    }
  }

  it should "parse DROP ENRICH POLICY without IF EXISTS" in {
    val sql = "DROP ENRICH POLICY my_policy"
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case DropEnrichPolicy("my_policy", false, _) => // success
      case _                                       => fail("Expected DropEnrichPolicy")
    }
  }

  it should "parse EXECUTE ENRICH POLICY" in {
    val sql = "EXECUTE ENRICH POLICY my_policy"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ExecuteEnrichPolicy("my_policy", _) => // success
      case _                                   => fail("Expected ExecuteEnrichPolicy")
    }
  }

  it should "parse CREATE ENRICH POLICY with complex WHERE clause" in {
    val sql =
      """CREATE ENRICH POLICY complex_filter
        |FROM users
        |ON user_id
        |ENRICH name, email
        |WHERE status = 'active'
        |  AND tier IN ('premium', 'enterprise')
        |  AND created_at > '2023-01-01'
        |  AND (country = 'US' OR country = 'CA')
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case CreateEnrichPolicy(_, _, _, _, _, Some(whereClause), _, _, _) =>
        whereClause.sql should include("status = 'active'")
        whereClause.sql should include("tier IN")
        whereClause.sql should include("created_at >")
      case _ => fail("Expected CreateEnrichPolicy with complex WHERE")
    }
  }

  it should "parse real-world user enrichment policy" in {
    val sql =
      """CREATE OR REPLACE ENRICH POLICY enrich_orders_with_user_data
        |FROM users_index
        |ON user_id
        |ENRICH user_name, user_email, user_country, user_tier, subscription_end_date
        |WHERE account_status = 'active' AND email_verified = true
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
  }

  it should "parse geo enrichment policy (future)" in {
    val sql =
      """CREATE ENRICH POLICY enrich_with_location
        |TYPE GEO_MATCH
        |FROM locations
        |ON location_field
        |ENRICH city, region, country, timezone
        |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    result.toOption.get match {
      case CreateEnrichPolicy(_, EnrichPolicyType.GeoMatch, _, _, _, _, _, _, _) =>
      // success
      case _ => fail("Expected GEO_MATCH policy")
    }
  }

  behavior of "Parser DDL with Enrich Statements - Error Cases"

  it should "fail on CREATE ENRICH POLICY without FROM" in {
    val sql =
      """CREATE ENRICH POLICY invalid_policy
        |ON user_id
        |ENRICH name
        |""".stripMargin
    val result = Parser(sql)
    result.isLeft shouldBe true
  }

  it should "fail on CREATE ENRICH POLICY without ON" in {
    val sql =
      """CREATE ENRICH POLICY invalid_policy
        |FROM users
        |ENRICH name
        |""".stripMargin
    val result = Parser(sql)
    result.isLeft shouldBe true
  }

  it should "fail on CREATE ENRICH POLICY without ENRICH fields" in {
    val sql =
      """CREATE ENRICH POLICY invalid_policy
        |FROM users
        |ON user_id
        |""".stripMargin
    val result = Parser(sql)
    result.isLeft shouldBe true
  }

  it should "fail on CREATE ENRICH POLICY with empty ENRICH list" in {
    val sql =
      """CREATE ENRICH POLICY invalid_policy
        |FROM users
        |ON user_id
        |ENRICH
        |""".stripMargin
    val result = Parser(sql)
    result.isLeft shouldBe true
  }

  it should "fail on DROP ENRICH POLICY without policy name" in {
    val sql = "DROP ENRICH POLICY"
    val result = Parser(sql)
    result.isLeft shouldBe true
  }

  it should "fail on EXECUTE ENRICH POLICY without policy name" in {
    val sql = "EXECUTE ENRICH POLICY"
    val result = Parser(sql)
    result.isLeft shouldBe true
  }

  // --- DML ---

  behavior of "Parser DML"

  it should "parse INSERT INTO ... VALUES" in {
    val sql = "INSERT INTO users (id, name) VALUES (1, 'Alice') ON CONFLICT DO NOTHING"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case Insert("users", cols, Right(values), Some(OnConflict(None, false)), _) =>
        cols should contain inOrder ("id", "name")
        values.head.map(_.value) should contain inOrder (1, "Alice")
      case _ => fail("Expected Insert with values")
    }
  }

  it should "parse INSERT INTO ... VALUES with DO UPDATE" in {
    val sql = "INSERT INTO users (id, name) VALUES (1, 'Alice'), (2, 'BOB') ON CONFLICT DO UPDATE"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case Insert("users", cols, Right(values), Some(OnConflict(None, true)), _) =>
        cols should contain inOrder ("id", "name")
        values.head.map(_.value) should contain inOrder (1, "Alice")
        values.last.map(_.value) should contain inOrder (2, "BOB")
      case _ => fail("Expected Insert with values")
    }
  }

  it should "parse INSERT INTO ... SELECT" in {
    val sql = "INSERT INTO users AS SELECT id, name FROM old_users ON CONFLICT DO NOTHING"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case Insert("users", Nil, Left(sel: DqlStatement), Some(OnConflict(None, false)), _) =>
        sel.sql should include("SELECT id, name FROM old_users ON CONFLICT DO NOTHING")
      case _ => fail("Expected Insert with select")
    }
  }

  it should "parse INSERT INTO ... SELECT with alias" in {
    val sql = """INSERT INTO orders_with_customers_mv_customers_changelog AS
                |SELECT
                |  id,
                |  name,
                |  email,
                |  department.zipcode AS department.zip_code
                |FROM customers;
                |""".stripMargin
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case Insert(
            "orders_with_customers_mv_customers_changelog",
            Nil,
            Left(sel: DqlStatement),
            None,
            _
          ) =>
        sel.sql should include(
          "SELECT id, name, email, department.zipcode AS department.zip_code FROM customers"
        )
      case _ => fail("Expected Insert with select")
    }
  }

  it should "parse INSERT INTO ... SELECT with ON CONFLICT" in {
    val sql = "INSERT INTO users SELECT id, name FROM old_users ON CONFLICT (id) DO UPDATE"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case Insert(
            "users",
            Nil,
            Left(sel: DqlStatement),
            Some(OnConflict(Some(Seq("id")), true)),
            _
          ) =>
        sel.sql should include("SELECT id, name FROM old_users ON CONFLICT (id) DO UPDATE")
      case _ => fail("Expected Insert with select")
    }
  }

  it should "let DO NOTHING name a key column the INSERT does not list, and not DO UPDATE" in {
    // the table may give it: a DEFAULT, or the rows of a SELECT *
    Seq(
      "INSERT INTO users (name) VALUES ('Alice') ON CONFLICT (id)",
      "INSERT INTO users SELECT * FROM old_users ON CONFLICT (id)"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        Parser(s"$sql DO NOTHING") match {
          case Right(insert: Insert) =>
            insert.onConflict shouldBe Some(OnConflict(Some(Seq("id")), doUpdate = false))
          case other => fail(s"Expected an Insert, got $other")
        }
        Parser(s"$sql DO UPDATE").left.map(_.msg) match {
          case Left(message) =>
            message should include(
              "Conflict target columns (id) must be part of the inserted columns"
            )
          case Right(other) => fail(s"Expected a refusal, got $other")
        }
      }
    }
  }

  // COPY INTO had ZERO parser-level coverage before these tests: the production was only ever
  // exercised through the Docker integration suites, so nothing caught that `FILE_FORMAT = X` —
  // the form used by every documented example and every integration test — never parsed. Under
  // the pre-#213 prefix parse, `opt(fileFormat)` backtracked on the `=` and silently dropped the
  // clause AND any ON CONFLICT after it (format auto-detection masked the loss); `phrase` turned
  // that into a hard failure in CI, which is how this was found.

  it should "parse COPY INTO with FILE_FORMAT = and ON CONFLICT DO UPDATE" in {
    // The exact shape used by GatewayApiIntegrationSpec / ReplGatewayIntegrationSpec.
    val sql =
      """COPY INTO copy_into_test FROM "/tmp/data.json" FILE_FORMAT = JSON_ARRAY ON CONFLICT DO UPDATE"""
    Parser(sql) shouldBe Right(
      CopyInto("/tmp/data.json", "copy_into_test", Some(JsonArray), Some(OnConflict(None, true)))
    )
  }

  it should "parse COPY INTO with a quoted FILE_FORMAT value" in {
    // documentation/sql/dml_statements.md documents the quoted form: FILE_FORMAT = 'JSON'
    val sql = "COPY INTO users FROM 's3://bucket/users.json' FILE_FORMAT = 'JSON'"
    Parser(sql) shouldBe Right(
      CopyInto("s3://bucket/users.json", "users", Some(Json), None)
    )
  }

  it should "parse COPY INTO with FILE_FORMAT without the equals sign" in {
    // The only form the old grammar accepted — must keep working.
    val sql = "COPY INTO users FROM '/data/users.parquet' FILE_FORMAT PARQUET"
    Parser(sql) shouldBe Right(
      CopyInto("/data/users.parquet", "users", Some(Parquet), None)
    )
  }

  it should "parse COPY INTO with a lowercase quoted FILE_FORMAT value" in {
    val sql = "COPY INTO events FROM '/data/events' FILE_FORMAT = 'delta_lake'"
    Parser(sql) shouldBe Right(
      CopyInto("/data/events", "events", Some(Delta), None)
    )
  }

  it should "parse COPY INTO with FILE_FORMAT and a conflict target" in {
    // The CopyIntoS3IntegrationSpec shape.
    val sql =
      "COPY INTO scores FROM 's3://bucket/scores.json' FILE_FORMAT = JSON_ARRAY ON CONFLICT (uuid) DO UPDATE"
    Parser(sql) shouldBe Right(
      CopyInto(
        "s3://bucket/scores.json",
        "scores",
        Some(JsonArray),
        Some(OnConflict(Some(List("uuid")), true))
      )
    )
  }

  it should "parse COPY INTO without any optional clause" in {
    val sql = """COPY INTO copy_into_test FROM "/tmp/data.jsonl""""
    Parser(sql) shouldBe Right(CopyInto("/tmp/data.jsonl", "copy_into_test", None, None))
  }

  it should "reject an unsupported FILE_FORMAT loudly" in {
    val result = Parser("COPY INTO users FROM '/data/users.csv' FILE_FORMAT = CSV")
    result.isLeft shouldBe true
    result.swap.toOption.get.msg should include("Unsupported FILE_FORMAT 'CSV'")
  }

  it should "re-parse the SQL a CopyInto renders" in {
    // FileFormat.sql renders `FILE_FORMAT = NAME`; before the `=` was accepted the AST's own
    // rendering did not survive a round-trip through the parser.
    val stmt =
      CopyInto("/tmp/data.json", "copy_into_test", Some(JsonArray), Some(OnConflict(None, true)))
    Parser(stmt.sql) shouldBe Right(stmt)
  }

  it should "round-trip CopyInto sources that probe the normalizer and the literal parser" in {
    // `--` in the path: the old line-based comment stripper cut the literal at the `--`.
    // Leading whitespace: the old two-token literal parser silently skipped it after the
    // opening quote, although LocalPath contractually preserves whitespace in COPY INTO paths.
    Seq(
      CopyInto("/data/export--2026.json", "t", Some(Json), None),
      CopyInto(" /tmp/leading-space.json", "t", None, None),
      CopyInto("\t/tmp/leading-tab.json", "t", None, None),
      CopyInto("C:\\data\\x.json", "t", None, None)
    ).foreach { stmt =>
      Parser(stmt.sql) shouldBe Right(stmt)
    }
  }

  // --- Normalization: comments and literals ---

  behavior of "Parser normalization"

  it should "not cut a string literal containing --" in {
    val result = Parser("SELECT * FROM products WHERE code = 'AB--12'")
    result.isRight shouldBe true
    result.toOption.get.sql should include("'AB--12'")
  }

  it should "strip comments outside literals across multiple lines" in {
    val sql =
      """-- leading comment
        |SELECT * FROM users -- trailing comment with an apostrophe: don't split
        |WHERE id = 1
        |""".stripMargin
    Parser(sql) shouldBe Parser("SELECT * FROM users WHERE id = 1")
  }

  it should "preserve leading whitespace inside a string literal" in {
    val result = Parser("SELECT * FROM users WHERE name = ' Bob'")
    result.isRight shouldBe true
    result.toOption.get.sql should include("' Bob'")
  }

  it should "parse UPDATE" in {
    val sql = "UPDATE users SET name = 'Bob', age = 42 WHERE id = 1"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case Update("users", values, Some(where), _) =>
        values("name").asInstanceOf[Value[_]].value shouldBe "Bob"
        values("age").asInstanceOf[Value[_]].value shouldBe 42
        where.sql should include("id = 1")
      case _ => fail("Expected Update")
    }
  }

  it should "round-trip Update.sql with string literals so re-parsing yields the same AST" in {
    // Regression for #92: Update.sql previously rendered string literals as bare tokens
    // (`country = USA` instead of `country = 'USA'`), which made re-parsing turn the literal
    // into an Identifier. Downstream paths that re-parse the emitted SQL (e.g. updateByQuery)
    // would then build a broken painless script that silently nulled the column.
    val sql = "UPDATE customers SET country = 'USA' WHERE id = 1"
    val first = Parser(sql).toOption.get.asInstanceOf[Update]
    first.values("country").asInstanceOf[Value[_]].value shouldBe "USA"
    val reEmitted = first.sql
    reEmitted should include("country = 'USA'")
    val second = Parser(reEmitted).toOption.get.asInstanceOf[Update]
    second.values("country").asInstanceOf[Value[_]].value shouldBe "USA"
    // Pipeline must take the SET branch (not SCRIPT) for string literals, otherwise the
    // generated painless source references ctx.<literal> instead of assigning the literal.
    val pipeline = second.customPipeline
    pipeline.processors should have size 1
    pipeline.processors.head shouldBe a[SetProcessor]
  }

  it should "parse UPDATE with scripts" in {
    val sql =
      "UPDATE products SET price = price * 1.1, updated_at = CURRENT_TIMESTAMP WHERE category = 'Electronics'"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case u @ Update("products", values, Some(where), _) =>
        // CURRENT_TIMESTAMP must not be captured as a plain Value[_]
        values("price") should not be a[Value[_]]
        values("updated_at") should not be a[Value[_]]
        // SQL representation
        values("price").sql shouldBe "price * 1.1"
        values("updated_at").sql shouldBe "CURRENT_TIMESTAMP"
        where.sql should include("category = 'Electronics'")
        // SQL round-trip
        u.sql shouldBe sql
        // Painless pipeline
        val pipeline = u.customPipeline
        pipeline.name should startWith("update-products-")
        pipeline.processors should have size 2
        pipeline.processors.foreach(_ shouldBe a[ScriptProcessor])
        pipeline.processors.find(_.column == "price") match {
          case Some(priceProc) =>
            priceProc
              .asInstanceOf[ScriptProcessor]
              .source shouldBe "def param1 = ctx.price; ctx.price = (param1 == null) ? null : (param1 * 1.1)"
          case None => fail("Expected processor for price")
        }
        pipeline.processors.find(_.column == "updated_at") match {
          case Some(updatedAtProc) =>
            updatedAtProc
              .asInstanceOf[ScriptProcessor]
              .source shouldBe "def param1 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(System.currentTimeMillis()), ZoneId.of('Z')); ctx.updated_at = param1"
          case None => fail("Expected processor for updated_at")
        }
      case _ => fail("Expected Update")
    }
  }

  it should "parse DELETE" in {
    val sql = "DELETE FROM users WHERE age > 30"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case Delete(table, Some(where)) =>
        table.name shouldBe "users"
        where.sql should include("age > 30")
      case _ => fail("Expected Delete")
    }
  }

  it should "parse UNION ALL" in {
    val sql =
      "SELECT id, name FROM dql_users WHERE age > 30 UNION ALL SELECT id, name FROM dql_users WHERE age <= 30"
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case MultiSearch(Seq(left: DqlStatement, right: DqlStatement), _, _) =>
        left.sql should include("SELECT id, name FROM dql_users WHERE age > 30")
        right.sql should include("SELECT id, name FROM dql_users WHERE age <= 30")
      case _ => fail("Expected Union")
    }
  }

  // ── Double-quoted identifiers (ANSI SQL-92) ──────────────────────────────

  it should "parse Superset query with double-quoted alias and ORDER BY" in {
    val sql =
      """SELECT country AS country, sum(total_price) AS "Revenue" FROM ecommerce GROUP BY country ORDER BY "Revenue" DESC LIMIT 10"""
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ss: SingleSearch =>
        val fields = ss.select.fields
        fields should have size 2
        fields(1).fieldAlias.map(_.alias) shouldBe Some("Revenue")
        ss.orderBy.get.sorts.head.field.aliasOrName shouldBe "Revenue"
      case _ => fail("Expected SingleSearch")
    }
  }

  it should "parse Superset query with double-quoted alias containing spaces" in {
    val sql =
      """SELECT customer_name AS customer_name, sum(total_price) AS "Total Spend", COUNT(*) AS "Orders" FROM ecommerce GROUP BY customer_name ORDER BY "Total Spend" DESC LIMIT 10"""
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ss: SingleSearch =>
        val fields = ss.select.fields
        fields(1).fieldAlias.map(_.alias) shouldBe Some("Total Spend")
        fields(2).fieldAlias.map(_.alias) shouldBe Some("Orders")
        ss.orderBy.get.sorts.head.field.aliasOrName shouldBe "Total Spend"
      case _ => fail("Expected SingleSearch")
    }
  }

  it should "parse double-quoted identifier in SELECT" in {
    val sql = """SELECT "col" FROM t"""
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ss: SingleSearch =>
        ss.select.fields.head.identifier.name shouldBe "col"
      case _ => fail("Expected SingleSearch")
    }
  }

  it should "parse double-quoted identifier in WHERE" in {
    val sql = """SELECT * FROM t WHERE "col" > 10"""
    val result = Parser(sql)
    result.isRight shouldBe true
  }

  it should "parse double-quoted identifier in GROUP BY" in {
    val sql = """SELECT "col", count(*) AS cnt FROM t GROUP BY "col""""
    val result = Parser(sql)
    result.isRight shouldBe true
  }

  it should "parse reserved word as double-quoted identifier" in {
    val sql = """SELECT "select" FROM t"""
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ss: SingleSearch =>
        ss.select.fields.head.identifier.name shouldBe "select"
      case _ => fail("Expected SingleSearch")
    }
  }

  // ── Computed aliases for unnamed expression columns (Issue #41) ────────────

  it should "generate computed aliases for aggregate functions without explicit alias" in {
    val sql = """SELECT COUNT(*), SUM(quantity) FROM t"""
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ss: SingleSearch =>
        // SQL round-trip: no AS __cN injected
        stmt.sql shouldBe sql
        // computed aliases via fieldsWithComputedAliases
        val computed = ss.select.fieldsWithComputedAliases
        computed(0).fieldAlias.map(_.alias) shouldBe Some("__c1")
        computed(1).fieldAlias.map(_.alias) shouldBe Some("__c2")
        // original fields unchanged
        ss.select.fields(0).fieldAlias shouldBe None
        ss.select.fields(1).fieldAlias shouldBe None
      case _ => fail("Expected SingleSearch")
    }
  }

  it should "preserve explicit aliases and only compute for unnamed expressions" in {
    val sql = """SELECT name, COUNT(*) AS total FROM t GROUP BY name"""
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ss: SingleSearch =>
        stmt.sql shouldBe sql
        val computed = ss.select.fieldsWithComputedAliases
        // name: simple column, no computed alias
        computed(0).fieldAlias shouldBe None
        // COUNT(*) AS total: explicit alias preserved
        computed(1).fieldAlias.map(_.alias) shouldBe Some("total")
      case _ => fail("Expected SingleSearch")
    }
  }

  it should "generate computed alias for unnamed expression but not for named columns" in {
    val sql = """SELECT name, COUNT(*) FROM t GROUP BY name"""
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ss: SingleSearch =>
        stmt.sql shouldBe sql
        val computed = ss.select.fieldsWithComputedAliases
        // name: simple column, no alias
        computed(0).fieldAlias shouldBe None
        // COUNT(*): expression, gets __c2
        computed(1).fieldAlias.map(_.alias) shouldBe Some("__c2")
      case _ => fail("Expected SingleSearch")
    }
  }

  it should "generate computed alias for arithmetic expression" in {
    val sql = """SELECT unit_price * quantity FROM t"""
    val result = Parser(sql)
    result.isRight shouldBe true
    val stmt = result.toOption.get
    stmt match {
      case ss: SingleSearch =>
        stmt.sql shouldBe sql
        val computed = ss.select.fieldsWithComputedAliases
        computed(0).fieldAlias.map(_.alias) shouldBe Some("__c1")
        // original unchanged
        ss.select.fields(0).fieldAlias shouldBe None
      case _ => fail("Expected SingleSearch")
    }
  }

  // ── Optional OUTER keyword in LEFT/RIGHT/FULL OUTER JOIN (Issue #94) ───────

  private def firstStandardJoinType(sql: String): Option[JoinType] = {
    Parser(sql).toOption.get
      .asInstanceOf[SingleSearch]
      .from
      .mainTable
      .joins
      .head
      .asInstanceOf[StandardJoin]
      .joinType
  }

  it should "parse LEFT JOIN and LEFT OUTER JOIN identically" in {
    val short = "SELECT * FROM orders o LEFT JOIN customers c ON o.customer_id = c.id"
    val long = "SELECT * FROM orders o LEFT OUTER JOIN customers c ON o.customer_id = c.id"
    firstStandardJoinType(short) shouldBe Some(LeftJoin)
    firstStandardJoinType(long) shouldBe Some(LeftJoin)
  }

  it should "parse RIGHT JOIN and RIGHT OUTER JOIN identically" in {
    val short = "SELECT * FROM orders o RIGHT JOIN customers c ON o.customer_id = c.id"
    val long = "SELECT * FROM orders o RIGHT OUTER JOIN customers c ON o.customer_id = c.id"
    firstStandardJoinType(short) shouldBe Some(RightJoin)
    firstStandardJoinType(long) shouldBe Some(RightJoin)
  }

  it should "parse FULL JOIN and FULL OUTER JOIN identically" in {
    val short = "SELECT * FROM orders o FULL JOIN customers c ON o.customer_id = c.id"
    val long = "SELECT * FROM orders o FULL OUTER JOIN customers c ON o.customer_id = c.id"
    firstStandardJoinType(short) shouldBe Some(FullJoin)
    firstStandardJoinType(long) shouldBe Some(FullJoin)
  }

  // ── Alias-less JOIN (Issue #95) ─────────────────────────────────────────────

  it should "parse a JOIN without an alias on the joined table" in {
    val sql =
      "SELECT * FROM orders LEFT JOIN customers ON orders.customer_id = customers.id"
    val result = Parser(sql)
    result.isRight shouldBe true
    val ss = result.toOption.get.asInstanceOf[SingleSearch]
    val join = ss.from.mainTable.joins.head.asInstanceOf[StandardJoin]
    join.alias shouldBe None
    join.source.name shouldBe "customers"
  }

  it should "expose an alias-less joined table by its bare name in From.tableAliases" in {
    val sql =
      "SELECT * FROM orders LEFT JOIN customers ON orders.customer_id = customers.id"
    val ss = Parser(sql).toOption.get.asInstanceOf[SingleSearch]
    ss.from.tableAliases should contain("customers" -> "customers")
    ss.from.joinAliases.keySet should contain("customers")
  }

  it should "still reject a JOIN with no ON clause when joinType is set" in {
    // INNER/LEFT/RIGHT/FULL JOIN still require ON — only the alias rule is relaxed.
    val sql = "SELECT * FROM orders LEFT JOIN customers"
    Parser(sql).isLeft shouldBe true
  }

  // --- #213: everything past the first table name used to be discarded in silence ---

  /** The dangerous one. `DELETE FROM a, b WHERE …` parsed as `DELETE FROM a` with **no** WHERE,
    * because `Parser.apply` runs `parse` rather than `phrase` and `delete` took a bare `ident`.
    * `IndicesApi` then reads the missing WHERE as "delete everything" and issues `match_all` — the
    * whole index, instead of the one matching row.
    */
  it should "reject a multi-table DELETE instead of silently dropping the WHERE" in {
    val result = Parser("DELETE FROM orders, customers WHERE orders.id = 1")
    result.isLeft shouldBe true
    val msg = result.swap.toOption.get.msg
    msg should include("DELETE targets a single table")
    msg should include("orders, customers")
  }

  it should "reject a JOIN in a DELETE" in {
    val result = Parser("DELETE FROM orders JOIN customers ON orders.id = customers.id")
    result.isLeft shouldBe true
    result.swap.toOption.get.msg should include("JOIN is not supported in DELETE")
  }

  it should "parse a DELETE with a table alias and resolve the alias in the WHERE" in {
    // Previously the alias was left unconsumed, `where.?` matched nothing, and the statement
    // deleted every document in the index.
    val result = Parser("DELETE FROM orders o WHERE o.status = 'FAILED'")
    result.isRight shouldBe true
    result.toOption.get match {
      case d: Delete =>
        d.table.name shouldBe "orders"
        d.where.flatMap(_.criteria).map(_.referencedIdentifiers.map(_.name)) shouldBe Some(
          Seq("status")
        )
      case other => fail(s"Expected Delete, got $other")
    }
  }

  it should "parse a plain DELETE unchanged" in {
    val result = Parser("DELETE FROM orders WHERE status = 'FAILED'")
    result.isRight shouldBe true
    result.toOption.get match {
      case d: Delete =>
        d.table.name shouldBe "orders"
        d.where.flatMap(_.criteria).map(_.sql) shouldBe Some("status = 'FAILED'")
      case other => fail(s"Expected Delete, got $other")
    }
  }

  it should "parse a DELETE without a WHERE unchanged" in {
    val result = Parser("DELETE FROM orders")
    result.isRight shouldBe true
    result.toOption.get match {
      case d: Delete =>
        d.table.name shouldBe "orders"
        d.where shouldBe None
      case other => fail(s"Expected Delete, got $other")
    }
  }

  // UPDATE has no FROM clause; one written anyway used to be discarded with everything after it.
  it should "reject a FROM clause in an UPDATE" in {
    val result = Parser("UPDATE orders SET a = 1 FROM customers JOIN x ON a.b = c.d")
    result.isLeft shouldBe true
    result.swap.toOption.get.msg should include("UPDATE does not support a FROM clause")
  }

  // Postgres puts FROM before WHERE — `where.?` yields None there, so the guard still fires.
  it should "reject a FROM clause written before the WHERE in an UPDATE" in {
    val result = Parser("UPDATE orders SET a = 1 FROM customers WHERE b = 2")
    result.isLeft shouldBe true
    result.swap.toOption.get.msg should include("UPDATE does not support a FROM clause")
  }

  it should "parse a plain UPDATE unchanged" in {
    val result = Parser("UPDATE orders SET a = 1 WHERE b = 2")
    result.isRight shouldBe true
    result.toOption.get.sql shouldBe "UPDATE orders SET a = 1 WHERE b = 2"
  }

  // UPDATE keeps only the bare table name, so its WHERE needs the same qualifier resolution
  // DELETE and watcher inputs get — otherwise it filters on `orders.id` and matches nothing.
  it should "resolve a table-qualified WHERE in an UPDATE" in {
    val result = Parser("UPDATE orders SET a = 1 WHERE orders.id = 2")
    result.isRight shouldBe true
    result.toOption.get match {
      case u: Update =>
        u.where.flatMap(_.criteria).map(_.referencedIdentifiers.map(_.name)) shouldBe Some(
          Seq("id")
        )
      case other => fail(s"Expected Update, got $other")
    }
  }

  // A column sharing its table's name is a column, not a dangling qualifier — the SELECT path
  // used to rewrite it to the empty string too.
  it should "not mistake a column sharing its table's name for a qualifier in a SELECT" in {
    val result = Parser("SELECT * FROM status WHERE status = 'done'")
    result.isRight shouldBe true
    result.toOption.get match {
      case s: SingleSearch =>
        s.where.flatMap(_.criteria).map(_.referencedIdentifiers.map(_.name)) shouldBe Some(
          Seq("status")
        )
      case other => fail(s"Expected SingleSearch, got $other")
    }
  }

  /** The other half of #213. The per-statement guards above only reject shapes someone enumerated;
    * `Parser.apply` now requires the whole input to be consumed, which covers the rest. Each of
    * these previously parsed as a prefix and ran with everything after it discarded — and on a
    * DELETE, a discarded WHERE means `match_all`, i.e. the whole index.
    */
  it should "reject trailing input rather than silently discarding it" in {
    val discarded = Seq(
      // one letter off `WHERE`, so the alias regex's keyword lookahead misses it: `WHEREE` is
      // taken as the table alias and `id = 1` used to be dropped, deleting every document
      "DELETE FROM orders WHEREE id = 1",
      "DELETE FROM orders LIMIT 10",
      "DELETE FROM orders,",
      "UPDATE orders SET a = 1 LIMIT 10",
      "SELECT * FROM orders GARBAGE HERE"
    )
    discarded.foreach { sql =>
      withClue(s"[$sql] ") {
        Parser(sql).isLeft shouldBe true
      }
    }
  }

  /** `DELETE FROM orders customers` is NOT trailing junk and `phrase` rightly does not reject it:
    * an alias without `AS` is standard SQL, so this is `DELETE FROM orders AS customers`. A missed
    * comma therefore still reads as an alias — pinned here so the limit of the #213 fix is explicit
    * rather than assumed.
    */
  it should "read a bare second word after a DELETE table as an alias, not a second table" in {
    Parser("DELETE FROM orders customers").toOption.get match {
      case d: Delete =>
        d.table.name shouldBe "orders"
        d.table.tableAlias.map(_.alias) shouldBe Some("customers")
      case other => fail(s"Expected Delete, got $other")
    }
  }

  it should "reject a trailing clause after the end of a watcher" in {
    val sql =
      """CREATE OR REPLACE WATCHER my_watcher AS
        | EVERY 5 MINUTES
        | FROM a WITHIN 2 MINUTES
        | ALWAYS DO
        | log_action AS LOG "x" AT INFO
        | END JOIN b ON a.x = b.x""".stripMargin
    Parser(sql).isLeft shouldBe true
  }

  /** Found by the `phrase` change. The union token is `Expr("UNION ALL")`, so a bare `UNION` never
    * matched the separator: `rep1sep` stopped after the first leg and the rest was discarded, and
    * the query silently returned **only the first leg's rows**.
    *
    * RETARGETED by story 22.6, never deleted: this pins a CONTRACT — no leg is ever dropped — and
    * the contract is unchanged. Since 22.6 the bare spelling PARSES as the de-duplicating operator
    * `UNION_DISTINCT` and executes only through the relational engine; what must never happen is
    * that the second leg silently disappears, which is what the branch count asserts.
    */
  it should "never silently return only the first leg of a bare UNION" in {
    Parser("SELECT a FROM x UNION SELECT b FROM y") match {
      case Right(m: MultiSearch) =>
        m.requests should have size 2
        m.operators shouldBe Seq(app.softnetwork.elastic.sql.operator.UNION_DISTINCT)
        m.resolvedOperators shouldBe Seq(app.softnetwork.elastic.sql.operator.UNION_DISTINCT)
        m.isUnionAllOnly shouldBe false
      case other => fail(s"expected a two-branch MultiSearch, got $other")
    }
    // the ES-native spelling still works — see "parse UNION ALL" above for the full assertion
    Parser("SELECT a FROM x UNION ALL SELECT b FROM y").isRight shouldBe true
  }

  /** Multi-word tokens (`GROUP BY`, `IS NOT NULL`, `UNION ALL`, …) used to match exactly one space,
    * so keyword-aligned SQL missed the token and — under the old lenient parse — the rest of the
    * statement was silently dropped: `WHERE a IS NOT NULL` ran as a bare `SELECT * FROM t`, every
    * row. `TokenRegex` now accepts any whitespace run between the words; with `phrase`, a future
    * regression here fails loudly instead of dropping clauses.
    */
  it should "match multi-word tokens across any whitespace" in {
    Parser("SELECT * FROM t WHERE a IS  NOT  NULL").isRight shouldBe true
    Parser("SELECT COUNT(*) FROM t GROUP  BY a").isRight shouldBe true
    Parser("SELECT a FROM x UNION  ALL SELECT b FROM y").isRight shouldBe true
  }

  // A single statement terminator stays idiomatic — the REPL already strips it, but JDBC/ADBC
  // callers pass statements verbatim.
  it should "still accept a single trailing semicolon" in {
    Parser("SELECT * FROM orders WHERE status = 'FAILED';").isRight shouldBe true
    Parser("DELETE FROM orders WHERE status = 'FAILED' ;").isRight shouldBe true
    Parser("UPDATE orders SET a = 1 WHERE b = 2;").isRight shouldBe true
  }

  behavior of "Parser Cluster"

  it should "parse SHOW CLUSTER NAME" in {
    val result = Parser("SHOW CLUSTER NAME")
    result.isRight shouldBe true
    result.toOption.get shouldBe ShowClusterName
    result.toOption.get.sql shouldBe "SHOW CLUSTER NAME"
  }

  it should "parse show cluster name (lowercase)" in {
    val result = Parser("show cluster name")
    result.isRight shouldBe true
    result.toOption.get shouldBe ShowClusterName
  }

  it should "parse Show Cluster Name (mixed case)" in {
    val result = Parser("Show Cluster Name")
    result.isRight shouldBe true
    result.toOption.get shouldBe ShowClusterName
  }

  it should "fail to parse SHOW CLUSTER alone" in {
    val result = Parser("SHOW CLUSTER")
    result.isLeft shouldBe true
  }

  behavior of "Parser License"

  it should "parse SHOW LICENSE" in {
    val result = Parser("SHOW LICENSE")
    result.isRight shouldBe true
    result.toOption.get shouldBe ShowLicense
    result.toOption.get.sql shouldBe "SHOW LICENSE"
  }

  it should "parse show license (lowercase)" in {
    val result = Parser("show license")
    result.isRight shouldBe true
    result.toOption.get shouldBe ShowLicense
  }

  it should "parse Show License (mixed case)" in {
    val result = Parser("Show License")
    result.isRight shouldBe true
    result.toOption.get shouldBe ShowLicense
  }

  it should "parse REFRESH LICENSE" in {
    val result = Parser("REFRESH LICENSE")
    result.isRight shouldBe true
    result.toOption.get shouldBe RefreshLicense
    result.toOption.get.sql shouldBe "REFRESH LICENSE"
  }

  it should "parse refresh license (lowercase)" in {
    val result = Parser("refresh license")
    result.isRight shouldBe true
    result.toOption.get shouldBe RefreshLicense
  }

  it should "parse Refresh License (mixed case)" in {
    val result = Parser("Refresh License")
    result.isRight shouldBe true
    result.toOption.get shouldBe RefreshLicense
  }

  // === Story 14.5: PERCENTILE_CONT / PERCENTILE_DISC ===

  private val percentileForms = Seq(
    "SELECT department, PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY salary) AS p99 FROM emp GROUP BY department",
    "SELECT name, PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY salary) OVER (PARTITION BY department) AS p99 FROM emp",
    "SELECT name, PERCENTILE_CONT(0.99) OVER (PARTITION BY department ORDER BY salary) AS p99 FROM emp",
    "SELECT department, PERCENTILE_CONT(salary, 0.99) AS p99 FROM emp GROUP BY department",
    "SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY salary) AS median FROM emp"
  )

  percentileForms.zipWithIndex.foreach { case (sql, i) =>
    it should s"parse percentile form #${i + 1}" in {
      Parser(sql).isRight shouldBe true
    }
  }

  it should "parse percentiles case-insensitively" in {
    Parser(
      "select department, percentile_cont(0.99) within group (order by salary) as p99 from emp group by department"
    ).isRight shouldBe true
  }

  it should "canonicalize a percentile to a stable re-parseable form" in {
    val canon = Parser(percentileForms.head).toOption.map(_.sql).getOrElse("")
    canon should not be empty
    Parser(canon).toOption.map(_.sql).getOrElse("") shouldBe canon
  }

  it should "reject a percentile literal outside [0,1]" in {
    Parser(
      "SELECT PERCENTILE_CONT(1.5) WITHIN GROUP (ORDER BY salary) AS x FROM emp"
    ).isLeft shouldBe true
  }

  it should "reject a percentile with no value column" in {
    Parser("SELECT PERCENTILE_CONT(0.5) AS x FROM emp").isLeft shouldBe true
  }

  it should "reject a multi-column WITHIN GROUP value source" in {
    Parser(
      "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY salary, bonus) AS x FROM emp"
    ).isLeft shouldBe true
  }

  it should "reject a multi-column OVER ORDER BY value source" in {
    Parser(
      "SELECT name, PERCENTILE_CONT(0.5) OVER (PARTITION BY department ORDER BY salary, bonus) AS x FROM emp"
    ).isLeft shouldBe true
  }

  // ---- issue #253: ordinal positions normalise to the resolved item on render ----

  it should "normalise an ordinal GROUP BY to the resolved column on render" in {
    // Established house behaviour (SQLQuerySpec "handle group by index" already relies on it): the
    // ordinal spelling is not preserved in the AST, so `.sql` re-emits the column. Pin it, so the
    // normalisation is a decision and not an accident, and prove the render RE-PARSES equal.
    val ordinalForm = "SELECT country, category FROM t GROUP BY 2, 1"
    val rendered = Parser(ordinalForm).map(_.sql).getOrElse(fail("did not parse"))
    rendered should include("GROUP BY category, country")
    Parser(rendered).map(_.sql).getOrElse("") shouldBe rendered
  }

  it should "normalise an ordinal ORDER BY to the resolved column on render" in {
    val ordinalForm = "SELECT country, category FROM t GROUP BY country, category ORDER BY 1 ASC"
    val rendered = Parser(ordinalForm).map(_.sql).getOrElse(fail("did not parse"))
    rendered should include("ORDER BY country ASC")
    Parser(rendered).map(_.sql).getOrElse("") shouldBe rendered
  }

}
