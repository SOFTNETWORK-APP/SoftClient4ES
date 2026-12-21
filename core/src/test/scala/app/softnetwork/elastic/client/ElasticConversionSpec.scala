package app.softnetwork.elastic.client

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.{LocalDate, LocalDateTime, LocalTime, ZoneId, ZoneOffset, ZonedDateTime}
import java.time.format.DateTimeFormatter
import scala.collection.immutable.ListMap
import scala.util.{Failure, Success, Try}

class ElasticConversionSpec extends AnyFlatSpec with Matchers with ElasticConversion {

  implicit val context: ConversionContext = NativeContext

  "elastic conversion" should "parse simple hits" in {
    val results =
      """{
        |  "took": 5,
        |  "timed_out": false,
        |  "hits": {
        |    "total": { "value": 2, "relation": "eq" },
        |    "max_score": 1.0,
        |    "hits": [
        |      {
        |        "_index": "products",
        |        "_id": "1",
        |        "_score": 1.0,
        |        "_source": {
        |          "name": "Laptop",
        |          "price": 999.99,
        |          "category": "Electronics",
        |          "tags": ["computer", "portable"]
        |        }
        |      },
        |      {
        |        "_index": "products",
        |        "_id": "2",
        |        "_score": 0.8,
        |        "_source": {
        |          "name": "Mouse",
        |          "price": 29.99,
        |          "category": "Electronics"
        |        }
        |      }
        |    ]
        |  }
        |}""".stripMargin

    parseResponse(results, ListMap.empty, ListMap.empty) match {
      case Success(rows) =>
        rows.foreach(println)
      // Map(name -> Laptop, price -> 999.99, category -> Electronics, tags -> List(computer, portable))
      // Map(name -> Mouse, price -> 29.99, category -> Electronics)
      case Failure(error) =>
        throw error
    }
  }
  it should "parse hits with field object" in {
    val results =
      """{
        |  "took": 8,
        |  "hits": {
        |    "total": { "value": 1, "relation": "eq" },
        |    "max_score": 1.0,
        |    "hits": [
        |      {
        |        "_index": "users",
        |        "_id": "u1",
        |        "_score": 1.0,
        |        "_source": {
        |          "id": "u1",
        |          "name": "Alice",
        |          "address": {
        |            "street": "123 Main St",
        |            "city": "Wonderland",
        |            "country": "Fictionland"
        |          }
        |        }
        |      }
        |    ]
        |  }
        |}""".stripMargin
    parseResponse(
      results,
      ListMap.empty,
      ListMap.empty
    ) match {
      case Success(rows) =>
        rows.foreach(println)
        // Map(name -> Alice, address -> Map(street -> 123 Main St, city -> Wonderland, country -> Fictionland))
        val users = rows.map(row => convertTo[User](row))
        users.foreach(println)
        // User(u1,Alice,Address(123 Main St,Wonderland,Fictionland))
        users.size shouldBe 1
        users.head.id shouldBe "u1"
        users.head.name shouldBe "Alice"
        users.head.address.street shouldBe "123 Main St"
        users.head.address.city shouldBe "Wonderland"
        users.head.address.country shouldBe "Fictionland"
      case Failure(error) =>
        throw error
    }
  }
  it should "parse aggregations with top hits" in {
    val results = """{
                    |  "took": 10,
                    |  "hits": { "total": { "value": 100 }, "hits": [] },
                    |  "aggregations": {
                    |    "category": {
                    |      "doc_count_error_upper_bound": 0,
                    |      "sum_other_doc_count": 0,
                    |      "buckets": [
                    |        {
                    |          "key": "Electronics",
                    |          "doc_count": 50,
                    |          "avg_price": {
                    |            "value": 450.5
                    |          },
                    |          "max_price": {
                    |            "value": 999.99
                    |          },
                    |          "top_products": {
                    |            "hits": {
                    |              "total": { "value": 50 },
                    |              "max_score": 1.0,
                    |              "hits": [
                    |                {
                    |                  "_id": "1",
                    |                  "_score": 1.0,
                    |                  "_source": {
                    |                    "name": "Laptop",
                    |                    "price": 999.99,
                    |                    "stock": 15
                    |                  }
                    |                },
                    |                {
                    |                  "_id": "2",
                    |                  "_score": 0.95,
                    |                  "_source": {
                    |                    "name": "Phone",
                    |                    "price": 699.99,
                    |                    "stock": 25
                    |                  }
                    |                }
                    |              ]
                    |            }
                    |          }
                    |        },
                    |        {
                    |          "key": "Books",
                    |          "doc_count": 30,
                    |          "avg_price": {
                    |            "value": 25.0
                    |          },
                    |          "max_price": {
                    |            "value": 45.0
                    |          },
                    |          "top_products": {
                    |            "hits": {
                    |              "hits": [
                    |                {
                    |                  "_id": "3",
                    |                  "_score": null,
                    |                  "_source": {
                    |                    "name": "Programming Book",
                    |                    "price": 45.0,
                    |                    "stock": 50
                    |                  }
                    |                }
                    |              ]
                    |            }
                    |          }
                    |        }
                    |      ]
                    |    }
                    |  }
                    |}""".stripMargin

    parseResponse(
      results,
      ListMap.empty,
      ListMap(
        "top_products" -> ClientAggregation(
          "top_products",
          aggType = AggregationType.ArrayAgg,
          distinct = false,
          "name",
          windowing = true,
          "",
          ""
        )
      )
    ) match {
      case Success(rows) =>
        rows.foreach(println)
        //HashMap(top_products -> List(HashMap(_score -> 1.0, stock -> 15, name -> Laptop, _id -> 1, price -> 999.99), HashMap(_score -> 0.95, stock -> 25, name -> Phone, _id -> 2, price -> 699.99)), max_price -> 999.99, category -> Electronics, avg_price -> 450.5, category_doc_count -> 50)
        //HashMap(top_products -> List(HashMap(_score -> 0.0, stock -> 50, name -> Programming Book, _id -> 3, price -> 45.0)), max_price -> 45.0, category -> Books, avg_price -> 25.0, category_doc_count -> 30)
        val products = rows.map(row => convertTo[Products](row))
        products.foreach(println)
        // Products(Electronics,List(Product(Laptop,999.99,15,None), Product(Phone,699.99,25,None)),450.5)
        // Products(Books,List(Product(Programming Book,45.0,50,None)),25.0)
        products.size shouldBe 2
        products.count(_.category == "Electronics") shouldBe 1
        products.count(_.category == "Books") shouldBe 1
        products.minBy(_.avg_price).avg_price shouldBe 25.0
        products.maxBy(_.avg_price).avg_price shouldBe 450.5
        products.flatMap(
          _.top_products.map(_.name)
        ) should contain allOf ("Laptop", "Phone", "Programming Book")
      case Failure(error) =>
        throw error
    }
  }

  it should "parse nested aggregations" in {
    val results = """{
                    |  "aggregations": {
                    |    "country": {
                    |      "buckets": [
                    |        {
                    |          "key": "France",
                    |          "doc_count": 100,
                    |          "city": {
                    |            "buckets": [
                    |              {
                    |                "key": "Paris",
                    |                "doc_count": 60,
                    |                "product": {
                    |                  "buckets": [
                    |                    {
                    |                      "key": "Laptop",
                    |                      "doc_count": 30,
                    |                      "total_sales": { "value": 29997.0 },
                    |                      "avg_price": { "value": 999.9 }
                    |                    },
                    |                    {
                    |                      "key": "Phone",
                    |                      "doc_count": 30,
                    |                      "total_sales": { "value": 20997.0 },
                    |                      "avg_price": { "value": 699.9 }
                    |                    }
                    |                  ]
                    |                }
                    |              },
                    |              {
                    |                "key": "Lyon",
                    |                "doc_count": 40,
                    |                "product": {
                    |                  "buckets": [
                    |                    {
                    |                      "key": "Tablet",
                    |                      "doc_count": 40,
                    |                      "total_sales": { "value": 15996.0 },
                    |                      "avg_price": { "value": 399.9 }
                    |                    }
                    |                  ]
                    |                }
                    |              }
                    |            ]
                    |          }
                    |        },
                    |        {
                    |          "key": "Germany",
                    |          "doc_count": 80,
                    |          "city": {
                    |            "buckets": [
                    |              {
                    |                "key": "Berlin",
                    |                "doc_count": 80,
                    |                "product": {
                    |                  "buckets": [
                    |                    {
                    |                      "key": "Mouse",
                    |                      "doc_count": 80,
                    |                      "total_sales": { "value": 2399.2 },
                    |                      "avg_price": { "value": 29.99 }
                    |                    }
                    |                  ]
                    |                }
                    |              }
                    |            ]
                    |          }
                    |        }
                    |      ]
                    |    }
                    |  }
                    |}""".stripMargin
    parseResponse(results, ListMap.empty, ListMap.empty) match {
      case Success(rows) =>
        rows.foreach(println)
        // Map(country -> France, country_doc_count -> 100, city -> Paris, city_doc_count -> 60, product -> Laptop, product_doc_count -> 30, total_sales -> 29997.0, avg_price -> 999.9)
        // Map(country -> France, country_doc_count -> 100, city -> Paris, city_doc_count -> 60, product -> Phone, product_doc_count -> 30, total_sales -> 20997.0, avg_price -> 699.9)
        // Map(country -> France, country_doc_count -> 100, city -> Lyon, city_doc_count -> 40, product -> Tablet, product_doc_count -> 40, total_sales -> 15996.0, avg_price -> 399.9)
        // Map(country -> Germany, country_doc_count -> 80, city -> Berlin, city_doc_count -> 80, product -> Mouse, product_doc_count -> 80, total_sales -> 2399.2, avg_price -> 29.99)
        val sales = rows.map(row => convertTo[Sales](row))
        sales.foreach(println)
        // Sales(France,Paris,Laptop,29997.0,999.9)
        // Sales(France,Paris,Phone,20997.0,699.9)
        // Sales(France,Lyon,Tablet,15996.0,399.9)
        // Sales(Germany,Berlin,Mouse,2399.2,29.99)
        sales.size shouldBe 4
        sales.count(_.country == "France") shouldBe 3
        sales.count(_.country == "Germany") shouldBe 1
        sales.map(_.city) should contain allOf ("Paris", "Lyon", "Berlin")
        sales
          .filter(_.country == "France")
          .map(_.product) should contain allOf ("Laptop", "Phone", "Tablet")
        sales.filter(_.country == "Germany").map(_.product) should contain only "Mouse"
      case Failure(error) =>
        throw error
    }
  }

  it should "parse date histogram aggregations" in {
    val results = """{
                    |  "aggregations": {
                    |    "sales_over_time": {
                    |      "buckets": [
                    |        {
                    |          "key_as_string": "2024-01-01T00:00:00.000Z",
                    |          "key": 1704067200000,
                    |          "doc_count": 100,
                    |          "total_revenue": { "value": 50000.0 }
                    |        },
                    |        {
                    |          "key_as_string": "2024-02-01T00:00:00.000Z",
                    |          "key": 1706745600000,
                    |          "doc_count": 150,
                    |          "total_revenue": { "value": 75000.0 }
                    |        }
                    |      ]
                    |    }
                    |  }
                    |}""".stripMargin
    parseResponse(results, ListMap.empty, ListMap.empty) match {
      case Success(rows) =>
        rows.foreach(println)
        // Map(date -> 2024-01-01T00:00:00.000Z, doc_count -> 100, total_sales -> 50000.0)
        // Map(date -> 2024-02-01T00:00:00.000Z, doc_count -> 150, total_sales -> 75000.0)
        val history = rows.map(row => convertTo[SalesHistory](row))
        history.foreach(println)
        // SalesHistory(2024-01-01T00:00,50000.0)
        // SalesHistory(2024-02-01T00:00,75000.0)
        history.size shouldBe 2
        history.map(_.sales_over_time.getMonthValue) should contain allOf (1, 2)
        history.find(_.sales_over_time.getMonthValue == 1).get.total_revenue shouldBe 50000.0
        history.find(_.sales_over_time.getMonthValue == 2).get.total_revenue shouldBe 75000.0
      case Failure(error) =>
        throw error
    }
  }

  it should "parse aggregations with FIRST, LAST and ARRAY_AGG" in {
    val results = """{
                    |  "took": 45,
                    |  "timed_out": false,
                    |  "_shards": {
                    |    "total": 5,
                    |    "successful": 5,
                    |    "skipped": 0,
                    |    "failed": 0
                    |  },
                    |  "hits": {
                    |    "total": {
                    |      "value": 150,
                    |      "relation": "eq"
                    |    },
                    |    "max_score": null,
                    |    "hits": []
                    |  },
                    |  "aggregations": {
                    |    "dept": {
                    |      "doc_count_error_upper_bound": 0,
                    |      "sum_other_doc_count": 0,
                    |      "buckets": [
                    |        {
                    |          "key": "Engineering",
                    |          "doc_count": 45,
                    |          "cnt": {
                    |            "value": 38
                    |          },
                    |          "first_salary": {
                    |            "hits": {
                    |              "total": {
                    |                "value": 45,
                    |                "relation": "eq"
                    |              },
                    |              "max_score": null,
                    |              "hits": [
                    |                {
                    |                  "_index": "employees",
                    |                  "_type": "_doc",
                    |                  "_id": "1",
                    |                  "_score": null,
                    |                  "_source": {
                    |                    "salary": 55000,
                    |                    "firstName": "John"
                    |                  },
                    |                  "sort": [
                    |                    1420070400000
                    |                  ]
                    |                }
                    |              ]
                    |            }
                    |          },
                    |          "last_salary": {
                    |            "hits": {
                    |              "total": {
                    |                "value": 45,
                    |                "relation": "eq"
                    |              },
                    |              "max_score": null,
                    |              "hits": [
                    |                {
                    |                  "_index": "employees",
                    |                  "_type": "_doc",
                    |                  "_id": "45",
                    |                  "_score": null,
                    |                  "_source": {
                    |                    "salary": 95000,
                    |                    "firstName": "Sarah"
                    |                  },
                    |                  "sort": [
                    |                    1672531200000
                    |                  ]
                    |                }
                    |              ]
                    |            }
                    |          },
                    |          "employees": {
                    |            "hits": {
                    |              "total": {
                    |                "value": 45,
                    |                "relation": "eq"
                    |              },
                    |              "max_score": null,
                    |              "hits": [
                    |                {
                    |                  "_index": "employees",
                    |                  "_type": "_doc",
                    |                  "_id": "1",
                    |                  "_score": null,
                    |                  "_source": {
                    |                    "name": "John Doe"
                    |                  },
                    |                  "sort": [
                    |                    1420070400000,
                    |                    95000
                    |                  ]
                    |                },
                    |                {
                    |                  "_index": "employees",
                    |                  "_type": "_doc",
                    |                  "_id": "2",
                    |                  "_score": null,
                    |                  "_source": {
                    |                    "name": "Jane Smith"
                    |                  },
                    |                  "sort": [
                    |                    1425254400000,
                    |                    88000
                    |                  ]
                    |                }
                    |              ]
                    |            }
                    |          }
                    |        },
                    |        {
                    |          "key": "Sales",
                    |          "doc_count": 32,
                    |          "cnt": {
                    |            "value": 28
                    |          },
                    |          "first_salary": {
                    |            "hits": {
                    |              "total": {
                    |                "value": 32,
                    |                "relation": "eq"
                    |              },
                    |              "max_score": null,
                    |              "hits": [
                    |                {
                    |                  "_index": "employees",
                    |                  "_type": "_doc",
                    |                  "_id": "50",
                    |                  "_score": null,
                    |                  "_source": {
                    |                    "salary": 48000,
                    |                    "firstName": "Michael"
                    |                  },
                    |                  "sort": [
                    |                    1388534400000
                    |                  ]
                    |                }
                    |              ]
                    |            }
                    |          },
                    |          "last_salary": {
                    |            "hits": {
                    |              "total": {
                    |                "value": 32,
                    |                "relation": "eq"
                    |              },
                    |              "max_score": null,
                    |              "hits": [
                    |                {
                    |                  "_index": "employees",
                    |                  "_type": "_doc",
                    |                  "_id": "82",
                    |                  "_score": null,
                    |                  "_source": {
                    |                    "salary": 72000,
                    |                    "firstName": "Emily"
                    |                  },
                    |                  "sort": [
                    |                    1667260800000
                    |                  ]
                    |                }
                    |              ]
                    |            }
                    |          },
                    |          "employees": {
                    |            "hits": {
                    |              "total": {
                    |                "value": 32,
                    |                "relation": "eq"
                    |              },
                    |              "max_score": null,
                    |              "hits": [
                    |                {
                    |                  "_index": "employees",
                    |                  "_type": "_doc",
                    |                  "_id": "50",
                    |                  "_score": null,
                    |                  "_source": {
                    |                    "name": "Michael Brown"
                    |                  },
                    |                  "sort": [
                    |                    1388534400000,
                    |                    72000
                    |                  ]
                    |                }
                    |              ]
                    |            }
                    |          }
                    |        },
                    |        {
                    |          "key": "Marketing",
                    |          "doc_count": 28,
                    |          "cnt": {
                    |            "value": 25
                    |          },
                    |          "first_salary": {
                    |            "hits": {
                    |              "total": {
                    |                "value": 28,
                    |                "relation": "eq"
                    |              },
                    |              "max_score": null,
                    |              "hits": [
                    |                {
                    |                  "_index": "employees",
                    |                  "_type": "_doc",
                    |                  "_id": "100",
                    |                  "_score": null,
                    |                  "_source": {
                    |                    "salary": 52000,
                    |                    "firstName": "David"
                    |                  },
                    |                  "sort": [
                    |                    1404172800000
                    |                  ]
                    |                }
                    |              ]
                    |            }
                    |          },
                    |          "last_salary": {
                    |            "hits": {
                    |              "total": {
                    |                "value": 28,
                    |                "relation": "eq"
                    |              },
                    |              "max_score": null,
                    |              "hits": [
                    |                {
                    |                  "_index": "employees",
                    |                  "_type": "_doc",
                    |                  "_id": "128",
                    |                  "_score": null,
                    |                  "_source": {
                    |                    "salary": 78000,
                    |                    "firstName": "Lisa"
                    |                  },
                    |                  "sort": [
                    |                    1672531200000
                    |                  ]
                    |                }
                    |              ]
                    |            }
                    |          },
                    |          "employees": {
                    |            "hits": {
                    |              "total": {
                    |                "value": 28,
                    |                "relation": "eq"
                    |              },
                    |              "max_score": null,
                    |              "hits": [
                    |                {
                    |                  "_index": "employees",
                    |                  "_type": "_doc",
                    |                  "_id": "100",
                    |                  "_score": null,
                    |                  "_source": {
                    |                    "name": "David Wilson"
                    |                  },
                    |                  "sort": [
                    |                    1404172800000,
                    |                    78000
                    |                  ]
                    |                }
                    |              ]
                    |            }
                    |          }
                    |        }
                    |      ]
                    |    }
                    |  },
                    |  "fields": {
                    |    "hire_date": []
                    |  }
                    |}""".stripMargin

    parseResponse(
      results,
      ListMap.empty,
      ListMap(
        "employees" -> ClientAggregation(
          aggName = "employees",
          aggType = AggregationType.ArrayAgg,
          distinct = false,
          "name",
          windowing = true,
          "",
          ""
        )
      )
    ) match {
      case Success(rows) =>
        rows.foreach(println)
      //HashMap(dept_doc_count -> 45, last_salary -> HashMap(_score -> 0.0, salary -> 95000, firstName -> Sarah, _id -> 45, _index -> employees), first_salary -> HashMap(_score -> 0.0, salary -> 55000, firstName -> John, _id -> 1, _index -> employees), cnt -> 38, employees -> List(Map(name -> John Doe, _id -> 1, _index -> employees, _score -> 0.0), Map(name -> Jane Smith, _id -> 2, _index -> employees, _score -> 0.0)), dept -> Engineering)
      //HashMap(dept_doc_count -> 32, last_salary -> HashMap(_score -> 0.0, salary -> 72000, firstName -> Emily, _id -> 82, _index -> employees), first_salary -> HashMap(_score -> 0.0, salary -> 48000, firstName -> Michael, _id -> 50, _index -> employees), cnt -> 28, employees -> Map(name -> Michael Brown, _id -> 50, _index -> employees, _score -> 0.0), dept -> Sales)
      //HashMap(dept_doc_count -> 28, last_salary -> HashMap(_score -> 0.0, salary -> 78000, firstName -> Lisa, _id -> 128, _index -> employees), first_salary -> HashMap(_score -> 0.0, salary -> 52000, firstName -> David, _id -> 100, _index -> employees), cnt -> 25, employees -> Map(name -> David Wilson, _id -> 100, _index -> employees, _score -> 0.0), dept -> Marketing)
      case Failure(error) =>
        throw error
    }
  }

  it should "parse global aggregation COUNT(*) without GROUP BY" in {
    // Simulates: SELECT COUNT(*) FROM ecommerce
    // ES response for a global value_count aggregation (no buckets, no GROUP BY)
    val results =
      """{
        |  "took": 3,
        |  "timed_out": false,
        |  "hits": { "total": { "value": 20, "relation": "eq" }, "hits": [] },
        |  "aggregations": {
        |    "COUNT(*)" : {
        |      "value": 20
        |    }
        |  }
        |}""".stripMargin

    val aggregations = ListMap(
      "COUNT(*)" -> ClientAggregation(
        aggName = "COUNT(*)",
        aggType = AggregationType.Count,
        distinct = false,
        sourceField = "*",
        windowing = false,
        bucketPath = "",
        bucketRoot = ""
      )
    )

    // fields as produced by the SQL parser: "*" (artifact) + "COUNT(*)" (actual column)
    val fields = Seq("*", "COUNT(*)")

    parseResponse(results, ListMap.empty, aggregations, fields) match {
      case Success(rows) =>
        rows.foreach(println)
        rows.size shouldBe 1
        val row = rows.head
        // Issue #42: bucket_root must not leak into the output
        row.keys should not contain "bucket_root"
        // Issue #43: "*" must not appear as a column
        row.keys should not contain "*"
        // Only the aggregation column should be present
        row.keys should contain("COUNT(*)")
        row("COUNT(*)") shouldBe 20L
        row.size shouldBe 1
      case Failure(error) =>
        throw error
    }
  }

  it should "project a percentile column via numeric-proximity when ES drifts the values key" in {
    // Story 14.5 review: p=0.333 → requested percent 33.300000000000004 (IEEE-754
    // noise). ES echoes the key as "33.3", so the exact-key lookup misses; the
    // numeric-proximity fallback must still populate the column.
    val results =
      """{
        |  "took": 2,
        |  "timed_out": false,
        |  "hits": { "total": { "value": 5, "relation": "eq" }, "hits": [] },
        |  "aggregations": {
        |    "p33": { "values": { "33.3": 4200.0 } }
        |  }
        |}""".stripMargin

    val aggregations = ListMap(
      "p33" -> ClientAggregation(
        aggName = "p33",
        aggType = AggregationType.PercentileCont,
        distinct = false,
        sourceField = "salary",
        windowing = false,
        bucketPath = "",
        bucketRoot = "",
        aggResultField = Some("33.300000000000004")
      )
    )

    parseResponse(results, ListMap.empty, aggregations) match {
      case Success(rows) =>
        rows.size shouldBe 1
        rows.head("p33") shouldBe 4200.0
      case Failure(error) =>
        throw error
    }
  }

  it should "parse window results with distinct partitions" in {
    val results =
      """
      {
        "took" : 71,
        "timed_out" : false,
        "_shards" : {
          "failed" : 0.0,
          "successful" : 1.0,
          "total" : 1.0,
          "skipped" : 0.0
        },
        "hits" : {
          "total" : {
            "relation" : "eq",
            "value" : 13
          },
          "hits" : [ ],
          "max_score" : null
        },
        "aggregations" : {
          "sterms#department" : {
            "buckets" : [ {
              "top_hits#last_in_dept" : {
                "hits" : {
                  "total" : {
                    "relation" : "eq",
                    "value" : 7
                  },
                  "hits" : [ {
                    "_index" : "emp",
                    "_id" : "emp_5",
                    "_score" : null,
                    "_source" : {
                      "salary" : 75000
                    },
                    "sort" : [ 1613088000000 ]
                  } ],
                  "max_score" : null
                }
              },
              "top_hits#first_in_dept" : {
                "hits" : {
                  "total" : {
                    "relation" : "eq",
                    "value" : 7
                  },
                  "hits" : [ {
                    "_index" : "emp",
                    "_id" : "emp_19",
                    "_score" : null,
                    "_source" : {
                      "salary" : 130000
                    },
                    "sort" : [ 1433116800000 ]
                  } ],
                  "max_score" : null
                }
              },
              "sterms#location" : {
                "buckets" : [ {
                  "top_hits#last_in_dept_loc" : {
                    "hits" : {
                      "total" : {
                        "relation" : "eq",
                        "value" : 3
                      },
                      "hits" : [ {
                        "_index" : "emp",
                        "_id" : "emp_5",
                        "_score" : null,
                        "_source" : {
                          "salary" : 75000
                        },
                        "sort" : [ 1613088000000 ]
                      } ],
                      "max_score" : null
                    }
                  },
                  "top_hits#first_in_dept_loc" : {
                    "hits" : {
                      "total" : {
                        "relation" : "eq",
                        "value" : 3
                      },
                      "hits" : [ {
                        "_index" : "emp",
                        "_id" : "emp_2",
                        "_score" : null,
                        "_source" : {
                          "salary" : 120000
                        },
                        "sort" : [ 1515542400000 ]
                      } ],
                      "max_score" : null
                    }
                  },
                  "doc_count" : 3,
                  "key" : "New York"
                }, {
                  "top_hits#last_in_dept_loc" : {
                    "hits" : {
                      "total" : {
                        "relation" : "eq",
                        "value" : 3
                      },
                      "hits" : [ {
                        "_index" : "emp",
                        "_id" : "emp_3",
                        "_score" : null,
                        "_source" : {
                          "salary" : 85000
                        },
                        "sort" : [ 1592611200000 ]
                      } ],
                      "max_score" : null
                    }
                  },
                  "top_hits#first_in_dept_loc" : {
                    "hits" : {
                      "total" : {
                        "relation" : "eq",
                        "value" : 3
                      },
                      "hits" : [ {
                        "_index" : "emp",
                        "_id" : "emp_19",
                        "_score" : null,
                        "_source" : {
                          "salary" : 130000
                        },
                        "sort" : [ 1433116800000 ]
                      } ],
                      "max_score" : null
                    }
                  },
                  "doc_count" : 3,
                  "key" : "San Francisco"
                }, {
                  "top_hits#last_in_dept_loc" : {
                    "hits" : {
                      "total" : {
                        "relation" : "eq",
                        "value" : 1
                      },
                      "hits" : [ {
                        "_index" : "emp",
                        "_id" : "emp_16",
                        "_score" : null,
                        "_source" : {
                          "salary" : 105000
                        },
                        "sort" : [ 1460246400000 ]
                      } ],
                      "max_score" : null
                    }
                  },
                  "top_hits#first_in_dept_loc" : {
                    "hits" : {
                      "total" : {
                        "relation" : "eq",
                        "value" : 1
                      },
                      "hits" : [ {
                        "_index" : "emp",
                        "_id" : "emp_16",
                        "_score" : null,
                        "_source" : {
                          "salary" : 105000
                        },
                        "sort" : [ 1460246400000 ]
                      } ],
                      "max_score" : null
                    }
                  },
                  "doc_count" : 1,
                  "key" : "Remote"
                } ],
                "doc_count_error_upper_bound" : 0,
                "sum_other_doc_count" : 0
              },
              "doc_count" : 7,
              "key" : "Engineering"
            }, {
              "top_hits#last_in_dept" : {
                "hits" : {
                  "total" : {
                    "relation" : "eq",
                    "value" : 6
                  },
                  "hits" : [ {
                    "_index" : "emp",
                    "_id" : "emp_20",
                    "_score" : null,
                    "_source" : {
                      "salary" : 75000
                    },
                    "sort" : [ 1615766400000 ]
                  } ],
                  "max_score" : null
                }
              },
              "top_hits#first_in_dept" : {
                "hits" : {
                  "total" : {
                    "relation" : "eq",
                    "value" : 6
                  },
                  "hits" : [ {
                    "_index" : "emp",
                    "_id" : "emp_9",
                    "_score" : null,
                    "_source" : {
                      "salary" : 95000
                    },
                    "sort" : [ 1488931200000 ]
                  } ],
                  "max_score" : null
                }
              },
              "sterms#location" : {
                "buckets" : [ {
                  "top_hits#last_in_dept_loc" : {
                    "hits" : {
                      "total" : {
                        "relation" : "eq",
                        "value" : 3
                      },
                      "hits" : [ {
                        "_index" : "emp",
                        "_id" : "emp_20",
                        "_score" : null,
                        "_source" : {
                          "salary" : 75000
                        },
                        "sort" : [ 1615766400000 ]
                      } ],
                      "max_score" : null
                    }
                  },
                  "top_hits#first_in_dept_loc" : {
                    "hits" : {
                      "total" : {
                        "relation" : "eq",
                        "value" : 3
                      },
                      "hits" : [ {
                        "_index" : "emp",
                        "_id" : "emp_7",
                        "_score" : null,
                        "_source" : {
                          "salary" : 90000
                        },
                        "sort" : [ 1543536000000 ]
                      } ],
                      "max_score" : null
                    }
                  },
                  "doc_count" : 3,
                  "key" : "Chicago"
                }, {
                  "top_hits#last_in_dept_loc" : {
                    "hits" : {
                      "total" : {
                        "relation" : "eq",
                        "value" : 2
                      },
                      "hits" : [ {
                        "_index" : "emp",
                        "_id" : "emp_6",
                        "_score" : null,
                        "_source" : {
                          "salary" : 80000
                        },
                        "sort" : [ 1563753600000 ]
                      } ],
                      "max_score" : null
                    }
                  },
                  "top_hits#first_in_dept_loc" : {
                    "hits" : {
                      "total" : {
                        "relation" : "eq",
                        "value" : 2
                      },
                      "hits" : [ {
                        "_index" : "emp",
                        "_id" : "emp_9",
                        "_score" : null,
                        "_source" : {
                          "salary" : 95000
                        },
                        "sort" : [ 1488931200000 ]
                      } ],
                      "max_score" : null
                    }
                  },
                  "doc_count" : 2,
                  "key" : "New York"
                }, {
                  "top_hits#last_in_dept_loc" : {
                    "hits" : {
                      "total" : {
                        "relation" : "eq",
                        "value" : 1
                      },
                      "hits" : [ {
                        "_index" : "emp",
                        "_id" : "emp_17",
                        "_score" : null,
                        "_source" : {
                          "salary" : 92000
                        },
                        "sort" : [ 1551312000000 ]
                      } ],
                      "max_score" : null
                    }
                  },
                  "top_hits#first_in_dept_loc" : {
                    "hits" : {
                      "total" : {
                        "relation" : "eq",
                        "value" : 1
                      },
                      "hits" : [ {
                        "_index" : "emp",
                        "_id" : "emp_17",
                        "_score" : null,
                        "_source" : {
                          "salary" : 92000
                        },
                        "sort" : [ 1551312000000 ]
                      } ],
                      "max_score" : null
                    }
                  },
                  "doc_count" : 1,
                  "key" : "Remote"
                } ],
                "doc_count_error_upper_bound" : 0,
                "sum_other_doc_count" : 0
              },
              "doc_count" : 6,
              "key" : "Sales"
            } ],
            "doc_count_error_upper_bound" : 0,
            "sum_other_doc_count" : 0
          }
        }
      }"""
    val aggregations =
      ListMap(
        "first_in_dept_loc" -> ClientAggregation(
          aggName = "first_in_dept_loc",
          aggType = AggregationType.FirstValue,
          distinct = false,
          "salary",
          windowing = true,
          bucketPath = "department>location",
          bucketRoot = "department"
        ),
        "last_in_dept_loc" -> ClientAggregation(
          aggName = "last_in_dept_loc",
          aggType = AggregationType.LastValue,
          distinct = false,
          "salary",
          windowing = true,
          bucketPath = "department>location",
          bucketRoot = "department"
        ),
        "first_in_dept" -> ClientAggregation(
          aggName = "first_in_dept",
          aggType = AggregationType.FirstValue,
          distinct = false,
          "salary",
          windowing = true,
          bucketPath = "department",
          bucketRoot = "department"
        ),
        "last_in_dept" -> ClientAggregation(
          aggName = "last_in_dept",
          aggType = AggregationType.LastValue,
          distinct = false,
          "salary",
          windowing = true,
          bucketPath = "department",
          bucketRoot = "department"
        )
      )
    parseResponse(
      results,
      ListMap.empty,
      aggregations
    ) match {
      case Success(results) =>
        val rows = results.map(row => extractAggregationValues(row, aggregations))
        rows.foreach(println)
        val windows = rows.map(row => convertTo[EmployeeDistinctPartitions](row))
        windows.foreach(println)
        windows.size shouldBe 6
      case Failure(error) =>
        throw error
    }
  }

  it should "parse window results with metrics" in {
    val results =
      """
        {
          "took" : 60,
          "timed_out" : false,
          "_shards" : {
            "failed" : 0.0,
            "successful" : 1.0,
            "total" : 1.0,
            "skipped" : 0.0
          },
          "hits" : {
            "total" : {
              "relation" : "eq",
              "value" : 20
            },
            "hits" : [ ],
            "max_score" : null
          },
          "aggregations" : {
            "sterms#level" : {
              "buckets" : [ {
                "avg#avg_salary_level" : {
                  "value" : 95000.0
                },
                "doc_count" : 7,
                "key" : "Senior"
              }, {
                "avg#avg_salary_level" : {
                  "value" : 70600.0
                },
                "doc_count" : 5,
                "key" : "Junior"
              }, {
                "avg#avg_salary_level" : {
                  "value" : 79200.0
                },
                "doc_count" : 5,
                "key" : "Mid"
              }, {
                "avg#avg_salary_level" : {
                  "value" : 107500.0
                },
                "doc_count" : 2,
                "key" : "Lead"
              }, {
                "avg#avg_salary_level" : {
                  "value" : 130000.0
                },
                "doc_count" : 1,
                "key" : "Principal"
              } ],
              "doc_count_error_upper_bound" : 0,
              "sum_other_doc_count" : 0
            },
            "sterms#department" : {
              "buckets" : [ {
                "sterms#location" : {
                  "buckets" : [ {
                    "top_hits#first_salary_dept_loc" : {
                      "hits" : {
                        "total" : {
                          "relation" : "eq",
                          "value" : 3
                        },
                        "hits" : [ {
                          "_index" : "emp",
                          "_id" : "emp_2",
                          "_score" : null,
                          "_source" : {
                            "salary" : 120000
                          },
                          "sort" : [ 1515542400000 ]
                        } ],
                        "max_score" : null
                      }
                    },
                    "doc_count" : 3,
                    "key" : "New York"
                  }, {
                    "top_hits#first_salary_dept_loc" : {
                      "hits" : {
                        "total" : {
                          "relation" : "eq",
                          "value" : 3
                        },
                        "hits" : [ {
                          "_index" : "emp",
                          "_id" : "emp_19",
                          "_score" : null,
                          "_source" : {
                            "salary" : 130000
                          },
                          "sort" : [ 1433116800000 ]
                        } ],
                        "max_score" : null
                      }
                    },
                    "doc_count" : 3,
                    "key" : "San Francisco"
                  }, {
                    "top_hits#first_salary_dept_loc" : {
                      "hits" : {
                        "total" : {
                          "relation" : "eq",
                          "value" : 1
                        },
                        "hits" : [ {
                          "_index" : "emp",
                          "_id" : "emp_16",
                          "_score" : null,
                          "_source" : {
                            "salary" : 105000
                          },
                          "sort" : [ 1460246400000 ]
                        } ],
                        "max_score" : null
                      }
                    },
                    "doc_count" : 1,
                    "key" : "Remote"
                  } ],
                  "doc_count_error_upper_bound" : 0,
                  "sum_other_doc_count" : 0
                },
                "top_hits#first_salary_dept" : {
                  "hits" : {
                    "total" : {
                      "relation" : "eq",
                      "value" : 7
                    },
                    "hits" : [ {
                      "_index" : "emp",
                      "_id" : "emp_19",
                      "_score" : null,
                      "_source" : {
                        "salary" : 130000
                      },
                      "sort" : [ 1433116800000 ]
                    } ],
                    "max_score" : null
                  }
                },
                "doc_count" : 7,
                "key" : "Engineering"
              }, {
                "sterms#location" : {
                  "buckets" : [ {
                    "top_hits#first_salary_dept_loc" : {
                      "hits" : {
                        "total" : {
                          "relation" : "eq",
                          "value" : 3
                        },
                        "hits" : [ {
                          "_index" : "emp",
                          "_id" : "emp_7",
                          "_score" : null,
                          "_source" : {
                            "salary" : 90000
                          },
                          "sort" : [ 1543536000000 ]
                        } ],
                        "max_score" : null
                      }
                    },
                    "doc_count" : 3,
                    "key" : "Chicago"
                  }, {
                    "top_hits#first_salary_dept_loc" : {
                      "hits" : {
                        "total" : {
                          "relation" : "eq",
                          "value" : 2
                        },
                        "hits" : [ {
                          "_index" : "emp",
                          "_id" : "emp_9",
                          "_score" : null,
                          "_source" : {
                            "salary" : 95000
                          },
                          "sort" : [ 1488931200000 ]
                        } ],
                        "max_score" : null
                      }
                    },
                    "doc_count" : 2,
                    "key" : "New York"
                  }, {
                    "top_hits#first_salary_dept_loc" : {
                      "hits" : {
                        "total" : {
                          "relation" : "eq",
                          "value" : 1
                        },
                        "hits" : [ {
                          "_index" : "emp",
                          "_id" : "emp_17",
                          "_score" : null,
                          "_source" : {
                            "salary" : 92000
                          },
                          "sort" : [ 1551312000000 ]
                        } ],
                        "max_score" : null
                      }
                    },
                    "doc_count" : 1,
                    "key" : "Remote"
                  } ],
                  "doc_count_error_upper_bound" : 0,
                  "sum_other_doc_count" : 0
                },
                "top_hits#first_salary_dept" : {
                  "hits" : {
                    "total" : {
                      "relation" : "eq",
                      "value" : 6
                    },
                    "hits" : [ {
                      "_index" : "emp",
                      "_id" : "emp_9",
                      "_score" : null,
                      "_source" : {
                        "salary" : 95000
                      },
                      "sort" : [ 1488931200000 ]
                    } ],
                    "max_score" : null
                  }
                },
                "doc_count" : 6,
                "key" : "Sales"
              }, {
                "sterms#location" : {
                  "buckets" : [ {
                    "top_hits#first_salary_dept_loc" : {
                      "hits" : {
                        "total" : {
                          "relation" : "eq",
                          "value" : 2
                        },
                        "hits" : [ {
                          "_index" : "emp",
                          "_id" : "emp_11",
                          "_score" : null,
                          "_source" : {
                            "salary" : 88000
                          },
                          "sort" : [ 1526342400000 ]
                        } ],
                        "max_score" : null
                      }
                    },
                    "doc_count" : 2,
                    "key" : "San Francisco"
                  }, {
                    "top_hits#first_salary_dept_loc" : {
                      "hits" : {
                        "total" : {
                          "relation" : "eq",
                          "value" : 1
                        },
                        "hits" : [ {
                          "_index" : "emp",
                          "_id" : "emp_12",
                          "_score" : null,
                          "_source" : {
                            "salary" : 65000
                          },
                          "sort" : [ 1611100800000 ]
                        } ],
                        "max_score" : null
                      }
                    },
                    "doc_count" : 1,
                    "key" : "Chicago"
                  }, {
                    "top_hits#first_salary_dept_loc" : {
                      "hits" : {
                        "total" : {
                          "relation" : "eq",
                          "value" : 1
                        },
                        "hits" : [ {
                          "_index" : "emp",
                          "_id" : "emp_18",
                          "_score" : null,
                          "_source" : {
                            "salary" : 81000
                          },
                          "sort" : [ 1599696000000 ]
                        } ],
                        "max_score" : null
                      }
                    },
                    "doc_count" : 1,
                    "key" : "Remote"
                  } ],
                  "doc_count_error_upper_bound" : 0,
                  "sum_other_doc_count" : 0
                },
                "top_hits#first_salary_dept" : {
                  "hits" : {
                    "total" : {
                      "relation" : "eq",
                      "value" : 4
                    },
                    "hits" : [ {
                      "_index" : "emp",
                      "_id" : "emp_11",
                      "_score" : null,
                      "_source" : {
                        "salary" : 88000
                      },
                      "sort" : [ 1526342400000 ]
                    } ],
                    "max_score" : null
                  }
                },
                "doc_count" : 4,
                "key" : "Marketing"
              }, {
                "sterms#location" : {
                  "buckets" : [ {
                    "top_hits#first_salary_dept_loc" : {
                      "hits" : {
                        "total" : {
                          "relation" : "eq",
                          "value" : 2
                        },
                        "hits" : [ {
                          "_index" : "emp",
                          "_id" : "emp_15",
                          "_score" : null,
                          "_source" : {
                            "salary" : 85000
                          },
                          "sort" : [ 1512086400000 ]
                        } ],
                        "max_score" : null
                      }
                    },
                    "doc_count" : 2,
                    "key" : "New York"
                  }, {
                    "top_hits#first_salary_dept_loc" : {
                      "hits" : {
                        "total" : {
                          "relation" : "eq",
                          "value" : 1
                        },
                        "hits" : [ {
                          "_index" : "emp",
                          "_id" : "emp_14",
                          "_score" : null,
                          "_source" : {
                            "salary" : 68000
                          },
                          "sort" : [ 1604534400000 ]
                        } ],
                        "max_score" : null
                      }
                    },
                    "doc_count" : 1,
                    "key" : "Chicago"
                  } ],
                  "doc_count_error_upper_bound" : 0,
                  "sum_other_doc_count" : 0
                },
                "top_hits#first_salary_dept" : {
                  "hits" : {
                    "total" : {
                      "relation" : "eq",
                      "value" : 3
                    },
                    "hits" : [ {
                      "_index" : "emp",
                      "_id" : "emp_15",
                      "_score" : null,
                      "_source" : {
                        "salary" : 85000
                      },
                      "sort" : [ 1512086400000 ]
                    } ],
                    "max_score" : null
                  }
                },
                "doc_count" : 3,
                "key" : "HR"
              } ],
              "doc_count_error_upper_bound" : 0,
              "sum_other_doc_count" : 0
            }
          }
        }
        """
    val aggregations =
      ListMap(
        "first_salary_dept_loc" -> ClientAggregation(
          aggName = "first_salary_dept_loc",
          aggType = AggregationType.FirstValue,
          distinct = false,
          "salary",
          windowing = true,
          bucketPath = "department>location",
          bucketRoot = "department"
        ),
        "first_salary_dept" -> ClientAggregation(
          aggName = "first_salary_dept",
          aggType = AggregationType.FirstValue,
          distinct = false,
          "salary",
          windowing = true,
          bucketPath = "department",
          bucketRoot = "department"
        ),
        "avg_salary_level" -> ClientAggregation(
          aggName = "avg_salary_level",
          aggType = AggregationType.Avg,
          distinct = false,
          "salary",
          windowing = true,
          bucketPath = "level",
          bucketRoot = "level"
        )
      )
    parseResponse(
      results,
      ListMap.empty,
      aggregations
    ) match {
      case Success(results) =>
        val rows = results.map(row => extractAggregationValues(row, aggregations))
        rows.foreach(println)
        val windows = rows.map(row => convertTo[EmployeeMultiWindowPartitions](row)).distinct
        windows.foreach(println)
        windows.size shouldBe 55
      case Failure(error) =>
        throw error
    }
  }

  // The cheap shape guard added for arrow#139 must not change what parses: every ISO form the
  // formatters accept still parses, and non-temporal strings return None (now without paying
  // four DateTimeParseException constructions per value).
  it should "still parse every supported ISO temporal shape through the fast-path guard" in {
    tryParseAsDateTime("2026-08-06T10:15:30Z") shouldBe defined
    tryParseAsDateTime("2026-08-06T10:15:30+02:00") shouldBe defined
    tryParseAsDateTime("2026-08-06T10:15:30") shouldBe defined
    tryParseAsDateTime("2026-08-06") shouldBe defined
    tryParseAsDateTime("0001-01-01") shouldBe defined
    tryParseAsDateTime("10:15") shouldBe defined
    tryParseAsDateTime("10:15:30") shouldBe defined
    tryParseAsDateTime("10:15:30.123") shouldBe defined
    // Extended and negative ISO years carry an explicit sign — the guard lets the parser decide
    tryParseAsDateTime("+10000-01-01") shouldBe defined
    tryParseAsDateTime("-0001-01-01") shouldBe defined
  }

  it should "return None for non-temporal strings without attempting a parse" in {
    tryParseAsDateTime(null) shouldBe None
    tryParseAsDateTime("") shouldBe None
    tryParseAsDateTime("FR") shouldBe None
    tryParseAsDateTime("completed") shouldBe None
    tryParseAsDateTime("Electronics") shouldBe None
    tryParseAsDateTime("550e8400-e29b-41d4-a716-446655440000") shouldBe None
    tryParseAsDateTime("1723456789000") shouldBe None
    tryParseAsDateTime("2026/08/06") shouldBe None
    tryParseAsDateTime("v1:2026") shouldBe None
  }

  // `tryParseAsDateTime` runs its two date-time attempts only on a text holding the separator
  // `ISO_DATE_TIME` parses as a case-insensitive literal 'T': a date-only text costs one parse, not
  // three. Pinned: each value of a corpus on both sides of that guard, equal to the unguarded chain
  // of four attempts; and the premise, through the JDK's own parser: of every char, only 'T' and
  // 't' separate a date from a time.
  it should "skip the date-time attempts on a text without a T, with the same values" in {
    val dt = DateTimeFormatter.ISO_DATE_TIME
    def unguarded(text: String): Option[Any] =
      if (text eq null) None
      else
        Try(ZonedDateTime.parse(text, dt)).toOption
          .orElse(Try(LocalDateTime.parse(text, dt)).toOption)
          .orElse(Try(LocalDate.parse(text, DateTimeFormatter.ISO_DATE)).toOption)
          .orElse(Try(LocalTime.parse(text, DateTimeFormatter.ISO_TIME)).toOption)

    val at = LocalDateTime.of(2026, 8, 6, 10, 15, 30)
    val nanos = at.withNano(123456789)
    val utc = ZoneOffset.UTC
    val paris = ZoneId.of("Europe/Paris")
    val corpus: Seq[(String, Option[Any])] = Seq(
      // date-only: no separator, straight to the date attempt
      ("2026-08-06", Some(LocalDate.of(2026, 8, 6))),
      ("2024-02-29", Some(LocalDate.of(2024, 2, 29))),
      ("0001-01-01", Some(LocalDate.of(1, 1, 1))),
      ("+10000-01-01", Some(LocalDate.of(10000, 1, 1))),
      ("-0001-01-01", Some(LocalDate.of(-1, 1, 1))),
      ("2026-08-06Z", Some(LocalDate.of(2026, 8, 6))),
      ("2026-08-06+02:00", Some(LocalDate.of(2026, 8, 6))),
      // date-time, with or without an offset, a zone, a fraction
      ("2026-08-06T10:15:30", Some(at)),
      ("2026-08-06T10:15", Some(LocalDateTime.of(2026, 8, 6, 10, 15))),
      ("2026-08-06T10:15:30.123", Some(at.withNano(123000000))),
      ("2026-08-06T10:15:30Z", Some(ZonedDateTime.of(at, utc))),
      ("2026-08-06T10:15:30.123456789Z", Some(ZonedDateTime.of(nanos, utc))),
      ("2026-08-06T10:15:30+02:00", Some(ZonedDateTime.of(at, ZoneOffset.of("+02:00")))),
      ("2026-08-06T10:15:30-05:30", Some(ZonedDateTime.of(at, ZoneOffset.of("-05:30")))),
      ("2026-08-06T10:15:30+02:00[Europe/Paris]", Some(ZonedDateTime.of(at, paris))),
      // a lower-case separator: the formatter parses it case-insensitively
      ("2026-08-06t10:15:30", Some(at)),
      ("2026-08-06t10:15:30Z", Some(ZonedDateTime.of(at, utc))),
      // time-only: no separator either
      ("10:15", Some(LocalTime.of(10, 15))),
      ("10:15:30", Some(LocalTime.of(10, 15, 30))),
      ("10:15:30.123", Some(LocalTime.of(10, 15, 30, 123000000))),
      ("10:15:30+01:00", Some(LocalTime.of(10, 15, 30))),
      // not a temporal, with and without a 'T' / 't'
      ("2026-08-06 10:15:30", None),
      ("2026-02-29", None),
      ("2026-13-45", None),
      ("2026-08-06T", None),
      ("2026-08-06Tnoon", None),
      ("1234-test-x", None),
      ("1234-abcdef", None),
      ("12:34:56:78", None),
      ("-----", None),
      ("Electronics", None),
      ("2026/08/06", None),
      ("1723456789000", None),
      // empty and short texts
      (null, None),
      ("", None),
      ("T", None),
      ("t", None),
      ("2026", None),
      ("10:1", None)
    )
    corpus.foreach { case (text, expected) =>
      withClue(s"[$text] ") {
        val parsed = tryParseAsDateTime(text)
        parsed shouldBe expected
        parsed.map(_.getClass) shouldBe expected.map(_.getClass)
        parsed shouldBe unguarded(text)
      }
    }

    // the premise: of every char, only 'T' and 't' separate a date from a time
    val separators = (Char.MinValue to Char.MaxValue).filter { c =>
      Try(LocalDateTime.parse(s"2026-08-06${c}10:15:30", dt)).isSuccess
    }
    separators shouldBe Seq('T', 't')
  }

  // -------------------------------------------------------------------------
  // Hit metadata: `_index` / `_score` / `_sort` are never surfaced; `_id` is
  // carried through parsing (ranking-window lookup) and stripped at the public
  // egress unless `elastic.include-document-id` is enabled or `_id` is selected.
  // -------------------------------------------------------------------------

  // ---- issue #253 FOLD-IN 1: row-invariant constants are placed AS aggregation rows are built ----
  //
  // An aggregation response carries no hits, so the `script_fields` entry a constant is emitted as
  // is never fetched (`"size": 0`) and `rowNormalizer` null-fills the requested column -- measured
  // on real ES 8.18, `SELECT category, 2 AS flag ... GROUP BY category` returned `flag = null` on
  // every row. The value comes from the AST and SEEDS `parseAggregations`' `parentContext`, so it
  // is placed once at the top of the recursion rather than by a second pass over the rows.

  private val groupedResponse = """{
                    |  "took": 5,
                    |  "hits": { "total": { "value": 3 }, "hits": [] },
                    |  "aggregations": {
                    |    "category": {
                    |      "buckets": [
                    |        { "key": "a", "doc_count": 2, "n": { "value": 2 } },
                    |        { "key": "b", "doc_count": 1, "n": { "value": 1 } }
                    |      ]
                    |    }
                    |  }
                    |}""".stripMargin

  private def groupedRows(
    constants: ListMap[String, Any],
    fields: Seq[String] = Seq.empty
  ): Seq[ListMap[String, Any]] =
    parseSingleSearchResponse(
      mapper.readTree(groupedResponse),
      ListMap.empty,
      ListMap.empty,
      fields,
      rowInvariants = constants
    ).get

  "a seeded row-invariant constant" should "reach every aggregation row" in {
    val rows = groupedRows(ListMap[String, Any]("flag" -> 2L))
    rows should have size 2
    rows.map(_("category")) shouldBe Seq("a", "b")
    rows.foreach(r => withClue(s"row=$r: ") { r("flag") shouldBe 2L })
  }

  it should "leave the rows untouched when the statement declares none" in {
    groupedRows(ListMap.empty).foreach(r => r.keys.toSeq shouldBe Seq("category", "n"))
  }

  it should "LOSE to a value Elasticsearch actually EMITTED under the same name" in {
    // The seed goes in FIRST and the recursion merges bucket keys and metrics on the RIGHT of `++`,
    // so anything Elasticsearch produced overwrites the constant.
    val rows = groupedRows(ListMap[String, Any]("n" -> 999L, "category" -> "seeded"))
    rows.map(_("n")) shouldBe Seq(2, 1)
    rows.map(_("category")) shouldBe Seq("a", "b")
  }

  it should "SURVIVE a metric Elasticsearch computed as NULL — which is why the AST guard exists" in {
    // 🔴 The limit of merge precedence, and the reason `SingleSearch.rowInvariantProjection` still
    // refuses to declare a constant for a name another SELECT item owns. `extractMetrics` writes NO
    // entry for a null-valued metric, so nothing lands on the right of `++` and the constant
    // survives: "Elasticsearch always wins" is true only where Elasticsearch EMITS. Without the AST
    // guard, `SELECT category, 2 AS m, MAX(amount) AS m ... GROUP BY category` would return `m = 2`
    // where SQL says NULL.
    val withNullMetric = """{
                    |  "took": 5,
                    |  "hits": { "total": { "value": 2 }, "hits": [] },
                    |  "aggregations": {
                    |    "category": {
                    |      "buckets": [
                    |        { "key": "a", "doc_count": 1, "m": { "value": null } },
                    |        { "key": "b", "doc_count": 1, "m": { "value": 3 } }
                    |      ]
                    |    }
                    |  }
                    |}""".stripMargin
    val rows = parseSingleSearchResponse(
      mapper.readTree(withNullMetric),
      ListMap.empty,
      ListMap.empty,
      rowInvariants = ListMap[String, Any]("m" -> 2L)
    ).get
    rows.map(_("m")) shouldBe Seq(2L, 3)
  }

  it should "produce NO row when the aggregation matched nothing" in {
    // 🔴 The fold's initial value is one EMPTY row, so an empty `buckets` array used to fall
    // through it and yield a phantom all-NULL row -- and with a seeded constant that phantom
    // carried REAL values. Pinned on the SEEDED path so it cannot be lost again.
    val empty = """{
                    |  "took": 1,
                    |  "hits": { "total": { "value": 0 }, "hits": [] },
                    |  "aggregations": { "category": { "buckets": [] } }
                    |}""".stripMargin
    parseSingleSearchResponse(
      mapper.readTree(empty),
      ListMap.empty,
      ListMap.empty,
      Seq("category", "flag"),
      rowInvariants = ListMap[String, Any]("flag" -> 2L)
    ).get shouldBe Seq.empty

    // and with no constants at all — the aggregate-BEARING spelling, phantom since before 0.22.0
    parseSingleSearchResponse(
      mapper.readTree(empty),
      ListMap.empty,
      ListMap.empty,
      Seq("category")
    ).get shouldBe Seq.empty
  }

  // NOTE: this pins `rowNormalizer`'s ordering, NOT the seeding — it stays green with seeding
  // disabled. It lives here because the seeded constants are what made the question worth asking.
  it should "leave rowNormalizer's output ordering intact when constants are seeded" in {
    // Seeded constants enter the map before the bucket keys; `rowNormalizer` puts the row back into
    // SELECT order at the end of `jsonToRows`.
    // `rowNormalizer` puts the REQUESTED fields first, in order, and appends anything extra the
    // response carried (here the metric `n`), which is its established behaviour.
    val rows = groupedRows(ListMap[String, Any]("flag" -> 2L), Seq("category", "flag"))
    rows.foreach(r =>
      withClue(s"row=$r: ") { r.keys.toSeq.take(2) shouldBe Seq("category", "flag") }
    )
  }

  it should "fill the COMPUTED-alias column an un-aliased constant is requested under" in {
    // 🔴 The shape every other constant test misses: with no alias the requested column is the
    // computed `__c2`, not the rendered `2`. Keying the projection by the rendered name left the
    // requested column NULL and invented a bogus `2` beside it.
    val rows = groupedRows(ListMap[String, Any]("__c2" -> 2L), Seq("category", "__c2"))
    rows.foreach { r =>
      withClue(s"row=$r: ") {
        r("__c2") shouldBe 2L
        r.keys.toSeq should not contain "2"
      }
    }
  }

  private object EnabledDocumentIdConversion extends ElasticConversion {
    override protected def includeDocumentId: Boolean = true
  }

  private val metadataRichResponse =
    """{
      |  "took": 5,
      |  "hits": {
      |    "total": { "value": 1, "relation": "eq" },
      |    "max_score": 1.0,
      |    "hits": [
      |      {
      |        "_index": "products",
      |        "_id": "1",
      |        "_score": 1.0,
      |        "sort": [999, "laptop"],
      |        "_source": { "name": "Laptop", "price": 999.99 }
      |      }
      |    ]
      |  }
      |}""".stripMargin

  "hit metadata" should "surface no metadata at all on parsed rows by default" in {
    parseResponse(metadataRichResponse, ListMap.empty, ListMap.empty) match {
      case Success(rows) =>
        rows should have size 1
        val row = rows.head
        row("name") shouldBe "Laptop"
        // No injection at all on the default path — the hot paths never pay a per-row strip
        row.keySet should contain noneOf ("_id", "_index", "_score", "_sort")
      case Failure(error) =>
        throw error
    }
  }

  it should "carry _id when the parse retains it for window enrichment" in {
    parseResponse(
      metadataRichResponse,
      ListMap.empty,
      ListMap.empty,
      retainDocumentId = true
    ) match {
      case Success(rows) =>
        rows.head("_id") shouldBe "1"
        rows.head.keySet should contain noneOf ("_index", "_score", "_sort")
      case Failure(error) =>
        throw error
    }
  }

  it should "carry _id when the query selects it explicitly or the column is enabled" in {
    // Explicit selection
    parseResponse(
      metadataRichResponse,
      ListMap.empty,
      ListMap.empty,
      fields = Seq("name", "_id")
    ) match {
      case Success(rows) =>
        rows.head("_id") shouldBe "1"
      case Failure(error) => throw error
    }
    // Enabled document-id column
    EnabledDocumentIdConversion.parseResponse(
      metadataRichResponse,
      ListMap.empty,
      ListMap.empty
    ) match {
      case Success(rows) =>
        rows.head("_id") shouldBe "1"
      case Failure(error) => throw error
    }
  }

  it should "keep the document id only when enabled or selected" in {
    // Disabled by default
    keepsDocumentId(Seq("name")) shouldBe false
    // Kept when the query selects `_id` explicitly
    keepsDocumentId(Seq("name", "_id")) shouldBe true
    // Kept when the document-id column is enabled
    EnabledDocumentIdConversion.keepsDocumentId(Seq("name")) shouldBe true
  }

  it should "expose the inner-hit document id only when enabled" in {
    val results =
      """{
        |  "took": 5,
        |  "hits": {
        |    "total": { "value": 1, "relation": "eq" },
        |    "hits": [
        |      {
        |        "_index": "users",
        |        "_id": "u1",
        |        "_score": 1.0,
        |        "_source": { "name": "Alice" },
        |        "inner_hits": {
        |          "orders": {
        |            "hits": {
        |              "hits": [
        |                {
        |                  "_index": "orders",
        |                  "_id": "o1",
        |                  "_score": 1.0,
        |                  "_source": { "total": 42 }
        |                }
        |              ]
        |            }
        |          }
        |        }
        |      }
        |    ]
        |  }
        |}""".stripMargin

    def innerHitKeys(conversion: ElasticConversion): Set[String] =
      conversion.parseResponse(results, ListMap.empty, ListMap.empty) match {
        case Success(rows) =>
          rows.head("orders") match {
            case hits: List[_] =>
              hits.head.asInstanceOf[ListMap[String, Any]].keySet.toSet
            case other => fail(s"Unexpected inner hits: $other")
          }
        case Failure(error) => throw error
      }

    innerHitKeys(this) shouldBe Set("total")
    innerHitKeys(EnabledDocumentIdConversion) shouldBe Set("total", "_id")
  }

  it should "dispatch an already-parsed single-search tree through parseResponseTree (#228)" in {
    val tree = mapper.readTree(
      """{
        |  "took": 1,
        |  "hits": {
        |    "hits": [
        |      { "_id": "1", "_source": { "name": "Laptop", "price": 999.99 } }
        |    ]
        |  }
        |}""".stripMargin
    )

    parseResponseTree(tree, ListMap.empty, ListMap.empty) match {
      case Success(rows) =>
        rows should have size 1
        rows.head("name") shouldBe "Laptop"
      case Failure(error) => throw error
    }
  }

  it should "dispatch an already-parsed multi-search tree through parseResponseTree (#228)" in {
    val tree = mapper.readTree(
      """{
        |  "responses": [
        |    { "hits": { "hits": [ { "_id": "1", "_source": { "name": "Laptop" } } ] } },
        |    { "hits": { "hits": [ { "_id": "2", "_source": { "name": "Mouse" } } ] } }
        |  ]
        |}""".stripMargin
    )

    parseResponseTree(tree, ListMap.empty, ListMap.empty) match {
      case Success(rows) =>
        rows.map(_("name")) should contain theSameElementsAs Seq("Laptop", "Mouse")
      case Failure(error) => throw error
    }
  }

  it should "surface a multi-search item error from parseResponseTree (#228)" in {
    val tree = mapper.readTree(
      """{
        |  "responses": [
        |    { "hits": { "hits": [] } },
        |    { "error": { "type": "search_phase_execution_exception", "reason": "boom" }, "status": 500 }
        |  ]
        |}""".stripMargin
    )

    parseResponseTree(tree, ListMap.empty, ListMap.empty) match {
      case Success(rows) => fail(s"Expected a failure, got $rows")
      case Failure(error) =>
        error.getMessage should include("boom")
    }
  }

  it should "return a Failure on a malformed response string instead of throwing (#228)" in {
    parseResponse("{ not json", ListMap.empty, ListMap.empty) match {
      case Success(rows) => fail(s"Expected a failure, got $rows")
      case Failure(_)    => succeed
    }
  }
}

case class Products(category: String, top_products: List[Product], avg_price: Double)

case class Product(
  name: String,
  price: Double,
  stock: Int,
  tags: Option[List[String]] = None
)

case class Sales(
  country: String,
  city: String,
  product: String,
  total_sales: Double,
  avg_price: Double
)

case class SalesHistory(
  sales_over_time: ZonedDateTime,
  total_revenue: Double
)

case class Address(
  street: String,
  city: String,
  country: String
)

case class User(
  id: String,
  name: String,
  address: Address
)

case class EmployeeDistinctPartitions(
  first_in_dept_loc: Option[Int] = None,
  last_in_dept_loc: Option[Int] = None,
  first_in_dept: Option[Int] = None,
  last_in_dept: Option[Int] = None
)

case class EmployeeMultiWindowPartitions(
  first_salary_dept_loc: Option[Int] = None,
  first_salary_dept: Option[Int] = None,
  avg_salary_level: Option[Double] = None
)
