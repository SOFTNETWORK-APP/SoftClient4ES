package app.softnetwork.elastic.sql

import app.softnetwork.elastic.sql.bridge._
import app.softnetwork.elastic.sql.parser.Queries._
import app.softnetwork.elastic.sql.query._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.ZonedDateTime

/** Created by smanciot on 13/04/17.
  */
class SQLQuerySpec extends AnyFlatSpec with Matchers {

  import scala.language.implicitConversions

  implicit def timestamp: Long = ZonedDateTime.parse("2025-12-31T00:00:00Z").toInstant.toEpochMilli

  implicit def sqlQueryToRequest(sqlQuery: SelectStatement): ElasticSearchRequest = {
    sqlQuery.statement match {
      case Some(value: SingleSearch) =>
        value.copy(score = sqlQuery.score)
      case None =>
        throw new IllegalArgumentException(
          s"SQL query ${sqlQuery.query} does not contain a valid search request"
        )
    }
  }

  "SelectStatement" should "perform native count" in {
    val results: Seq[ElasticAggregation] =
      SelectStatement("select count(t.id) c2 from Table t where t.nom = 'Nom'")
    results.size shouldBe 1
    val result = results.head
    result.nested shouldBe false
    result.distinct shouldBe false
    result.aggName shouldBe "c2"
    result.field shouldBe "c2"
    result.sources shouldBe Seq[String]("Table")
    result.query.getOrElse("") shouldBe
    """|{
         |  "query": {
         |    "bool": {
         |      "filter": [
         |        {
         |          "term": {
         |            "nom": {
         |              "value": "Nom"
         |            }
         |          }
         |        }
         |      ]
         |    }
         |  },
         |  "size": 0,
         |  "aggs": {
         |    "c2": {
         |      "value_count": {
         |        "field": "id"
         |      }
         |    }
         |  }
         |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "perform count distinct" in {
    val results: Seq[ElasticAggregation] =
      SelectStatement("select count(distinct t.id) as c2 from Table as t where nom = 'Nom'")
    results.size shouldBe 1
    val result = results.head
    result.nested shouldBe false
    result.distinct shouldBe true
    result.aggName shouldBe "c2"
    result.field shouldBe "c2"
    result.sources shouldBe Seq[String]("Table")
    result.query.getOrElse("") shouldBe
    """|{
         |  "query": {
         |    "bool": {
         |      "filter": [
         |        {
         |          "term": {
         |            "nom": {
         |              "value": "Nom"
         |            }
         |          }
         |        }
         |      ]
         |    }
         |  },
         |  "size": 0,
         |  "aggs": {
         |    "c2": {
         |      "cardinality": {
         |        "field": "id"
         |      }
         |    }
         |  }
         |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "perform nested count" in {
    val results: Seq[ElasticAggregation] =
      SelectStatement(
        "select count(inner_emails.value) as email from index i join unnest(i.emails) as inner_emails where i.nom = 'Nom'"
      )
    results.size shouldBe 1
    val result = results.head
    result.nested shouldBe true
    result.distinct shouldBe false
    result.aggName shouldBe "inner_emails.email"
    result.field shouldBe "email"
    result.sources shouldBe Seq[String]("index")
    result.query.getOrElse("") shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "term": {
        |            "nom": {
        |              "value": "Nom"
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "size": 0,
        |  "aggs": {
        |    "inner_emails": {
        |      "nested": {
        |        "path": "emails"
        |      },
        |      "aggs": {
        |        "email": {
        |          "value_count": {
        |            "field": "emails.value"
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "perform nested count with nested criteria" in {
    val results: Seq[ElasticAggregation] =
      SelectStatement(
        "select count(inner_emails.value) as count_emails from index join unnest(index.emails) as inner_emails join unnest(index.profiles) as inner_profiles where nom = \"Nom\" and (inner_profiles.postalCode in (\"75001\",\"75002\"))"
      )
    results.size shouldBe 1
    val result = results.head
    result.nested shouldBe true
    result.distinct shouldBe false
    result.aggName shouldBe "inner_emails.count_emails"
    result.field shouldBe "count_emails"
    result.sources shouldBe Seq[String]("index")
    val query = result.query.getOrElse("")
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "term": {
        |            "nom": {
        |              "value": "Nom"
        |            }
        |          }
        |        },
        |        {
        |          "nested": {
        |            "path": "profiles",
        |            "query": {
        |              "terms": {
        |                "profiles.postalCode": [
        |                  "75001",
        |                  "75002"
        |                ]
        |              }
        |            },
        |            "inner_hits": {
        |              "name": "inner_profiles"
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "size": 0,
        |  "aggs": {
        |    "inner_emails": {
        |      "nested": {
        |        "path": "emails"
        |      },
        |      "aggs": {
        |        "count_emails": {
        |          "value_count": {
        |            "field": "emails.value"
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "perform nested count with filter" in {
    val results: Seq[ElasticAggregation] =
      SelectStatement(
        "select count(inner_emails.value) as count_emails from index join unnest(index.emails) as inner_emails join unnest(index.profiles) as inner_profiles where nom = \"Nom\" and (inner_profiles.postalCode in (\"75001\",\"75002\")) having inner_emails.context = \"profile\""
      )
    results.size shouldBe 1
    val result = results.head
    result.nested shouldBe true
    result.distinct shouldBe false
    result.aggName shouldBe "inner_emails.filtered_agg.count_emails"
    result.field shouldBe "count_emails"
    result.sources shouldBe Seq[String]("index")
    val query = result.query.getOrElse("")
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "term": {
        |            "nom": {
        |              "value": "Nom"
        |            }
        |          }
        |        },
        |        {
        |          "nested": {
        |            "path": "profiles",
        |            "query": {
        |              "terms": {
        |                "profiles.postalCode": [
        |                  "75001",
        |                  "75002"
        |                ]
        |              }
        |            },
        |            "inner_hits": {
        |              "name": "inner_profiles"
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "size": 0,
        |  "aggs": {
        |    "inner_emails": {
        |      "nested": {
        |        "path": "emails"
        |      },
        |      "aggs": {
        |        "filtered_agg": {
        |          "filter": {
        |            "term": {
        |              "emails.context": {
        |                "value": "profile"
        |              }
        |            }
        |          },
        |          "aggs": {
        |            "count_emails": {
        |              "value_count": {
        |                "field": "emails.value"
        |              }
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "perform nested count with \"and not\" operator" in {
    val results: Seq[ElasticAggregation] =
      SelectStatement(
        "select count(distinct inner_emails.value) as count_emails from index join unnest(index.emails) as inner_emails join unnest(index.profiles) as inner_profiles where ((inner_profiles.postalCode = \"33600\") and (inner_profiles.postalCode <> \"75001\"))"
      )
    results.size shouldBe 1
    val result = results.head
    result.nested shouldBe true
    result.distinct shouldBe true
    result.aggName shouldBe "inner_emails.count_emails"
    result.field shouldBe "count_emails"
    result.sources shouldBe Seq[String]("index")
    val query = result.query.getOrElse("")
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "nested": {
        |            "path": "profiles",
        |            "query": {
        |              "bool": {
        |                "filter": [
        |                  {
        |                    "term": {
        |                      "profiles.postalCode": {
        |                        "value": "33600"
        |                      }
        |                    }
        |                  },
        |                  {
        |                    "bool": {
        |                      "must_not": [
        |                        {
        |                          "term": {
        |                            "profiles.postalCode": {
        |                              "value": "75001"
        |                            }
        |                          }
        |                        }
        |                      ],"filter":[{"exists":{"field":"profiles.postalCode"}}]
        |                    }
        |                  }
        |                ]
        |              }
        |            },
        |            "inner_hits": {
        |              "name": "inner_profiles"
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "size": 0,
        |  "aggs": {
        |    "inner_emails": {
        |      "nested": {
        |        "path": "emails"
        |      },
        |      "aggs": {
        |        "count_emails": {
        |          "cardinality": {
        |            "field": "emails.value"
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "perform nested count with date filtering" in {
    val results: Seq[ElasticAggregation] =
      SelectStatement(
        "select count(distinct inner_emails.value) as count_distinct_emails from index join unnest(index.emails) as inner_emails join unnest(index.profiles) as inner_profiles where inner_profiles.postalCode = \"33600\" and inner_profiles.createdDate <= \"now-35M/M\""
      )
    results.size shouldBe 1
    val result = results.head
    result.nested shouldBe true
    result.distinct shouldBe true
    result.aggName shouldBe "inner_emails.count_distinct_emails"
    result.field shouldBe "count_distinct_emails"
    result.sources shouldBe Seq[String]("index")
    val query = result.query.getOrElse("")
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "nested": {
        |            "path": "profiles",
        |            "query": {
        |              "bool": {
        |                "filter": [
        |                  {
        |                    "term": {
        |                      "profiles.postalCode": {
        |                        "value": "33600"
        |                      }
        |                    }
        |                  },
        |                  {
        |                    "range": {
        |                      "profiles.createdDate": {
        |                        "lte": "now-35M/M"
        |                      }
        |                    }
        |                  }
        |                ]
        |              }
        |            },
        |            "inner_hits": {
        |              "name": "inner_profiles"
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "size": 0,
        |  "aggs": {
        |    "inner_emails": {
        |      "nested": {
        |        "path": "emails"
        |      },
        |      "aggs": {
        |        "count_distinct_emails": {
        |          "cardinality": {
        |            "field": "emails.value"
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "perform nested select" in {
    val select: ElasticSearchRequest =
      SelectStatement("""
                        |SELECT
                        |profileId,
                        |profile_ccm.email as email,
                        |profile_ccm.city as city,
                        |profile_ccm.firstName as firstName,
                        |profile_ccm.lastName as lastName,
                        |profile_ccm.postalCode as postalCode,
                        |profile_ccm.birthYear as birthYear
                        |FROM index join unnest(index.profiles) as profile_ccm
                        |WHERE
                        |((profile_ccm.postalCode BETWEEN "10" AND "99999")
                        |AND
                        |(profile_ccm.birthYear <= 2000))
                        |limit 100""".stripMargin)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "nested": {
        |            "path": "profiles",
        |            "query": {
        |              "bool": {
        |                "filter": [
        |                  {
        |                    "range": {
        |                      "profiles.postalCode": {
        |                        "gte": "10",
        |                        "lte": "99999"
        |                      }
        |                    }
        |                  },
        |                  {
        |                    "range": {
        |                      "profiles.birthYear": {
        |                        "lte": 2000
        |                      }
        |                    }
        |                  }
        |                ]
        |              }
        |            },
        |            "inner_hits": {
        |              "name": "profile_ccm",
        |              "from": 0,
        |              "size": 100,
        |              "docvalue_fields": [
        |                "profiles.email",
        |                "profiles.city",
        |                "profiles.firstName",
        |                "profiles.lastName",
        |                "profiles.postalCode",
        |                "profiles.birthYear"
        |              ]
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "from": 0,
        |  "size": 100,
        |  "_source": {
        |    "includes": [
        |      "profileId"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "exclude fields from select" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        except
      )
    select.query shouldBe
    """
        |{
        | "query":{
        |   "match_all":{}
        | },
        | "_source":{
        |   "includes":["*"],
        |   "excludes":["col1","col2"]
        | }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "perform query with group by and having" in {
    val select: ElasticSearchRequest =
      SelectStatement(groupByWithHaving)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "Country": {
        |      "terms": {
        |        "field": "Country",
        |        "size": 65536,
        |        "exclude": ["USA"],
        |        "min_doc_count": 1,
        |        "order": {
        |          "_key": "asc"
        |        }
        |      },
        |      "aggs": {
        |        "City": {
        |          "terms": {
        |            "field": "City",
        |            "size": 65536,
        |            "exclude": ["Berlin"],
        |            "min_doc_count": 1,
        |            "order": {
        |              "cnt": "desc"
        |            }
        |          },
        |          "aggs": {
        |            "cnt": {
        |              "value_count": {
        |                "field": "CustomerID"
        |              }
        |            },
        |            "having_filter": {
        |              "bucket_selector": {
        |                "buckets_path": {
        |                  "cnt": "cnt"
        |                },
        |                "script": {
        |                  "source": "(params.cnt == null ? false : (params.cnt > 1))"
        |                }
        |              }
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("==", " == ")
      .replaceAll("&&", " && ")
      .replaceAll(">", " > ")
      .replaceAll("\\?false:", " ? false : ")
  }

  it should "perform complex query" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        s"""SELECT
           |  inner_products.category as cat,
           |  min(inner_products.price) as min_price,
           |  max(inner_products.price) as max_price
           |FROM
           |  stores store
           |  JOIN UNNEST(store.products) as inner_products
           |WHERE
           |  (
           |    firstName is not null AND
           |    lastName is not null AND
           |    description is not null AND
           |    preparationTime <= 120 AND
           |    store.deliveryPeriods.dayOfWeek=6 AND
           |    blockedCustomers not like "%uuid%" AND
           |    NOT receiptOfOrdersDisabled=true AND
           |    (
           |      distance(pickup.location, POINT(0.0, 0.0)) <= 7000 m OR
           |      distance(withdrawals.location, POINT(0.0, 0.0)) <= 7000 m
           |    )
           |  )
           |GROUP BY
           |  inner_products.category
           |HAVING inner_products.deleted=false AND
           |  inner_products.upForSale=true AND
           |  inner_products.stock > 0 AND
           |  match (
           |    inner_products.name,
           |    inner_products.description,
           |    inner_products.ingredients
           |  ) against ("lasagnes") AND
           |  min(inner_products.price) > 5.0 AND
           |  max(inner_products.price) < 50.0 AND
           |  inner_products.category <> "coffee"
           |  LIMIT 10""".stripMargin
      ).minScore(1.0)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "bool": {
        |            "filter": [
        |              {
        |                "exists": {
        |                  "field": "firstName"
        |                }
        |              },
        |              {
        |                "exists": {
        |                  "field": "lastName"
        |                }
        |              },
        |              {
        |                "exists": {
        |                  "field": "description"
        |                }
        |              },
        |              {
        |                "range": {
        |                  "preparationTime": {
        |                    "lte": 120
        |                  }
        |                }
        |              },
        |              {
        |                "term": {
        |                  "deliveryPeriods.dayOfWeek": {
        |                    "value": 6
        |                  }
        |                }
        |              },
        |              {
        |                "bool": {
        |                  "must_not": [
        |                    {
        |                      "regexp": {
        |                        "blockedCustomers": {
        |                          "value": ".*uuid.*"
        |                        }
        |                      }
        |                    }
        |                  ],"filter":[{"exists":{"field":"blockedCustomers"}}]
        |                }
        |              },
        |              {
        |                "bool": {
        |                  "must_not": [
        |                    {
        |                      "term": {
        |                        "receiptOfOrdersDisabled": {
        |                          "value": true
        |                        }
        |                      }
        |                    }
        |                  ],"filter":[{"exists":{"field":"receiptOfOrdersDisabled"}}]
        |                }
        |              },
        |              {
        |                "bool": {
        |                  "should": [
        |                    {
        |                      "geo_distance": {
        |                        "distance": "7000m",
        |                        "pickup.location": [
        |                          0.0,
        |                          0.0
        |                        ]
        |                      }
        |                    },
        |                    {
        |                      "geo_distance": {
        |                        "distance": "7000m",
        |                        "withdrawals.location": [
        |                          0.0,
        |                          0.0
        |                        ]
        |                      }
        |                    }
        |                  ]
        |                }
        |              }
        |            ]
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "size": 0,
        |  "min_score": 1.0,
        |  "_source": false,
        |  "aggs": {
        |    "inner_products": {
        |      "nested": {
        |        "path": "products"
        |      },
        |      "aggs": {
        |        "filtered_inner_products": {
        |          "filter": {
        |            "bool": {
        |              "filter": [
        |                {
        |                  "bool": {
        |                    "must_not": [
        |                      {
        |                        "term": {
        |                          "products.category": {
        |                            "value": "coffee"
        |                          }
        |                        }
        |                      }
        |                    ],"filter":[{"exists":{"field":"products.category"}}]
        |                  }
        |                },
        |                {
        |                  "match_all": {}
        |                },
        |                {
        |                  "match_all": {}
        |                },
        |                {
        |                  "bool": {
        |                    "should": [
        |                      {
        |                        "match": {
        |                          "products.name": {
        |                            "query": "lasagnes"
        |                          }
        |                        }
        |                      },
        |                      {
        |                        "match": {
        |                          "products.description": {
        |                            "query": "lasagnes"
        |                          }
        |                        }
        |                      },
        |                      {
        |                        "match": {
        |                          "products.ingredients": {
        |                            "query": "lasagnes"
        |                          }
        |                        }
        |                      }
        |                    ]
        |                  }
        |                },
        |                {
        |                  "range": {
        |                    "products.stock": {
        |                      "gt": 0
        |                    }
        |                  }
        |                },
        |                {
        |                  "term": {
        |                    "products.upForSale": {
        |                      "value": true
        |                    }
        |                  }
        |                },
        |                {
        |                  "term": {
        |                    "products.deleted": {
        |                      "value": false
        |                    }
        |                  }
        |                }
        |              ]
        |            }
        |          },
        |          "aggs": {
        |            "cat": {
        |              "terms": {
        |                "field": "products.category",
        |                "size": 10,
        |                "exclude": ["coffee"],
        |                "min_doc_count": 1
        |              },
        |              "aggs": {
        |                "min_price": {
        |                  "min": {
        |                    "field": "products.price"
        |                  }
        |                },
        |                "max_price": {
        |                  "max": {
        |                    "field": "products.price"
        |                  }
        |                },
        |                "having_filter": {
        |                  "bucket_selector": {
        |                    "buckets_path": {
        |                      "min_price": "min_price",
        |                      "max_price": "max_price"
        |                    },
        |                    "script": {
        |                      "source": "(((def) (params.min_price == null || Double.isNaN(params.min_price) || Double.isInfinite(params.min_price) ? null : params.min_price)) == null ? false : (((def) (params.min_price == null || Double.isNaN(params.min_price) || Double.isInfinite(params.min_price) ? null : params.min_price)) > 5.0)) && (((def) (params.max_price == null || Double.isNaN(params.max_price) || Double.isInfinite(params.max_price) ? null : params.max_price)) == null ? false : (((def) (params.max_price == null || Double.isNaN(params.max_price) || Double.isInfinite(params.max_price) ? null : params.max_price)) < 50.0))"
        |                    }
        |                  }
        |                }
        |              }
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("==", " == ")
      .replaceAll("&&", " && ")
      .replaceAll("<(\\d)", " < $1")
      .replaceAll(">(\\d)", " > $1")
      .replaceAll("\\?false:", " ? false : ")
      .replace(
        "((def)(params.min_price == null||Double.isNaN(params.min_price)||Double.isInfinite(params.min_price)?null:params.min_price))",
        "((def) (params.min_price == null || Double.isNaN(params.min_price) || Double.isInfinite(params.min_price) ? null : params.min_price))"
      )
      .replace(
        "((def)(params.max_price == null||Double.isNaN(params.max_price)||Double.isInfinite(params.max_price)?null:params.max_price))",
        "((def) (params.max_price == null || Double.isNaN(params.max_price) || Double.isInfinite(params.max_price) ? null : params.max_price))"
      )

  }

  it should "add script fields" in {
    val select: ElasticSearchRequest =
      SelectStatement(fieldsWithInterval)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "script_fields": {
        |    "ct": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).minus(35, ChronoUnit.MINUTES)); param1"
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defe", "def e")
      .replaceAll("if\\(", "if (")
      .replaceAll("!=null", " != null")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(";", "; ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("ChronoUnit", " ChronoUnit")
      .replaceAll("==", " == ")
  }

  it should "filter with date time and interval" in {
    val select: ElasticSearchRequest =
      SelectStatement(filterWithDateTimeAndInterval)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "range": {
        |            "createdAt": {
        |              "lt": "now"
        |            }
        |          }
        |        },
        |        {
        |          "range": {
        |            "createdAt": {
        |              "gte": "now-10d"
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "*"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("ChronoUnit", " ChronoUnit")
  }

  it should "filter with date and interval" in {
    val select: ElasticSearchRequest =
      SelectStatement(filterWithDateAndInterval)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "range": {
        |            "createdAt": {
        |              "lt": "now/d"
        |            }
        |          }
        |        },
        |        {
        |          "range": {
        |            "createdAt": {
        |              "gte": "now-10d/d"
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "*"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("ChronoUnit", " ChronoUnit")
  }

  it should "filter with time and interval" in {
    val select: ElasticSearchRequest =
      SelectStatement(filterWithTimeAndInterval)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "range": {
        |            "createdAt": {
        |              "lt": "now/s"
        |            }
        |          }
        |        },
        |        {
        |          "range": {
        |            "createdAt": {
        |              "gte": "now-10m/s"
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "*"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("ChronoUnit", " ChronoUnit")
      .replaceAll(">=", " >= ")
      .replaceAll("<", " < ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("null:", "null : ")
      .replaceAll("false:", "false : ")
      .replaceAll(":null", " : null ")
      .replaceAll("\\?", " ? ")
      .replaceAll("==", " == ")
      .replaceAll("\\);", "); ")
      .replaceAll("=\\(", " = (")
      .replaceAll("defl", "def l")
  }

  it should "handle having with date functions" in {
    val select: ElasticSearchRequest =
      SelectStatement("""SELECT userId, MAX(createdAt) as lastSeen
                        |FROM table
                        |GROUP BY userId
                        |HAVING MAX(createdAt) > now - interval 7 day""".stripMargin)
    val query = select.query
    println(query)
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "userId": {
        |      "terms": {
        |        "field": "userId",
        |        "size": 65536,
        |        "min_doc_count": 1
        |      },
        |      "aggs": {
        |        "lastSeen": {
        |          "max": {
        |            "field": "createdAt"
        |          }
        |        },
        |        "having_filter": {
        |          "bucket_selector": {
        |            "buckets_path": {
        |              "lastSeen": "lastSeen"
        |            },
        |            "script": {
        |              "source": "(((def) (params.lastSeen == null || Double.isNaN(params.lastSeen) || Double.isInfinite(params.lastSeen) ? null : params.lastSeen)) == null ? false : (((def) (params.lastSeen == null || Double.isNaN(params.lastSeen) || Double.isInfinite(params.lastSeen) ? null : params.lastSeen)) > ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')).minus(7, ChronoUnit.DAYS).toInstant().toEpochMilli()))",
        |              "params": {
        |                "__now__": 1767139200000
        |              }
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
        .replaceAll("==", " == ")
        .replaceAll("ChronoUnit", " ChronoUnit")
        .replaceAll("!=", " != ")
        .replaceAll("&&", " && ")
        .replaceAll(">", " > ")
        .replaceAll(",ZoneId.of", ", ZoneId.of")
        .replaceAll("\\?false:", " ? false : ")
        .replace(
          "((def)(params.lastSeen == null||Double.isNaN(params.lastSeen)||Double.isInfinite(params.lastSeen)?null:params.lastSeen))",
          "((def) (params.lastSeen == null || Double.isNaN(params.lastSeen) || Double.isInfinite(params.lastSeen) ? null : params.lastSeen))"
        ),
      "userId",
      "userId"
    )
  }

  it should "handle group by with having and date time functions" in {
    val select: ElasticSearchRequest =
      SelectStatement(groupByWithHavingAndDateTimeFunctions)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "Country": {
        |      "terms": {
        |        "field": "Country",
        |        "size": 65536,
        |        "exclude": ["USA"],
        |        "min_doc_count": 1,
        |        "order": {
        |          "_key": "asc"
        |        }
        |      },
        |      "aggs": {
        |        "City": {
        |          "terms": {
        |            "field": "City",
        |            "size": 65536,
        |            "exclude": ["Berlin"],
        |            "min_doc_count": 1
        |          },
        |          "aggs": {
        |            "cnt": {
        |              "value_count": {
        |                "field": "CustomerID"
        |              }
        |            },
        |            "lastSeen": {
        |              "max": {
        |                "field": "createdAt"
        |              }
        |            },
        |            "having_filter": {
        |              "bucket_selector": {
        |                "buckets_path": {
        |                  "cnt": "cnt",
        |                  "lastSeen": "lastSeen"
        |                },
        |                "script": {
        |                  "source": "(params.cnt == null ? false : (params.cnt > 1)) && (((def) (params.lastSeen == null || Double.isNaN(params.lastSeen) || Double.isInfinite(params.lastSeen) ? null : params.lastSeen)) == null ? false : (((def) (params.lastSeen == null || Double.isNaN(params.lastSeen) || Double.isInfinite(params.lastSeen) ? null : params.lastSeen)) > ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')).minus(7, ChronoUnit.DAYS).toInstant().toEpochMilli()))",
        |                  "params": {
        |                    "__now__": 1767139200000
        |                  }
        |                }
        |              }
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
      .replaceAll("\\s", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("ChronoUnit", " ChronoUnit")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll(">", " > ")
      .replaceAll(",ZoneId.of", ", ZoneId.of")
      .replaceAll("\\?false:", " ? false : ")
      .replace(
        "((def)(params.lastSeen == null||Double.isNaN(params.lastSeen)||Double.isInfinite(params.lastSeen)?null:params.lastSeen))",
        "((def) (params.lastSeen == null || Double.isNaN(params.lastSeen) || Double.isInfinite(params.lastSeen) ? null : params.lastSeen))"
      )
  }

  it should "handle group by index" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        groupByWithHavingAndDateTimeFunctions.replace("GROUP BY Country, City", "GROUP BY 3, 2")
      )
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "Country": {
        |      "terms": {
        |        "field": "Country",
        |        "size": 65536,
        |        "exclude": ["USA"],
        |        "min_doc_count": 1,
        |        "order": {
        |          "_key": "asc"
        |        }
        |      },
        |      "aggs": {
        |        "City": {
        |          "terms": {
        |            "field": "City",
        |            "size": 65536,
        |            "exclude": ["Berlin"],
        |            "min_doc_count": 1
        |          },
        |          "aggs": {
        |            "cnt": {
        |              "value_count": {
        |                "field": "CustomerID"
        |              }
        |            },
        |            "lastSeen": {
        |              "max": {
        |                "field": "createdAt"
        |              }
        |            },
        |            "having_filter": {
        |              "bucket_selector": {
        |                "buckets_path": {
        |                  "cnt": "cnt",
        |                  "lastSeen": "lastSeen"
        |                },
        |                "script": {
        |                  "source": "(params.cnt == null ? false : (params.cnt > 1)) && (((def) (params.lastSeen == null || Double.isNaN(params.lastSeen) || Double.isInfinite(params.lastSeen) ? null : params.lastSeen)) == null ? false : (((def) (params.lastSeen == null || Double.isNaN(params.lastSeen) || Double.isInfinite(params.lastSeen) ? null : params.lastSeen)) > ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')).minus(7, ChronoUnit.DAYS).toInstant().toEpochMilli()))",
        |                  "params": {
        |                    "__now__": 1767139200000
        |                  }
        |                }
        |              }
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
      .replaceAll("\\s", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("ChronoUnit", " ChronoUnit")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll(">", " > ")
      .replaceAll(",ZoneId.of", ", ZoneId.of")
      .replaceAll("\\?false:", " ? false : ")
      .replace(
        "((def)(params.lastSeen == null||Double.isNaN(params.lastSeen)||Double.isInfinite(params.lastSeen)?null:params.lastSeen))",
        "((def) (params.lastSeen == null || Double.isNaN(params.lastSeen) || Double.isInfinite(params.lastSeen) ? null : params.lastSeen))"
      )
  }

  it should "handle date_parse function" in {
    val select: ElasticSearchRequest =
      SelectStatement(dateParse)
    val query = select.query
    println(query)
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "exists": {
        |            "field": "identifier2"
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "identifier": {
        |      "terms": {
        |        "field": "identifier",
        |        "size": 65536,
        |        "min_doc_count": 1,
        |        "order": {
        |          "ct": "desc"
        |        }
        |      },
        |      "aggs": {
        |        "ct": {
        |          "value_count": {
        |            "field": "identifier2"
        |          }
        |        },
        |        "lastSeen": {
        |          "max": {
        |            "field": "createdAt",
        |            "script": {
        |              "lang": "painless",
        |              "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value); (param1 == null) ? null : LocalDate.parse(param1, DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"))"
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
        .replaceAll("defp", "def p")
        .replaceAll("defe", "def e")
        .replaceAll("if\\(", "if (")
        .replaceAll("=\\(", " = (")
        .replaceAll("\\?", " ? ")
        .replaceAll(":null", " : null")
        .replaceAll("null:", "null : ")
        .replaceAll("return", " return ")
        .replaceAll(";", "; ")
        .replaceAll(",ChronoUnit", ", ChronoUnit")
        .replaceAll("=DateTimeFormatter", " = DateTimeFormatter")
        .replaceAll(",DateTimeFormatter", ", DateTimeFormatter")
        .replaceAll("==", " == ")
        .replaceAll("!=", " != ")
        .replaceAll("&&", " && ")
        .replaceAll("\\|\\|", " || ")
        .replaceAll(">", " > ")
        .replaceAll(",LocalDate", ", LocalDate"),
      "identifier",
      "identifier"
    )
  }

  it should "handle date_format function" in {
    val select: ElasticSearchRequest =
      SelectStatement(dateFormat)
    val query = select.query
    println(query)
    query shouldBe
    """{
      |  "query": {
      |    "bool": {
      |      "filter": [
      |        {
      |          "exists": {
      |            "field": "identifier2"
      |          }
      |        }
      |      ]
      |    }
      |  },
      |  "script_fields": {
      |    "y": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).withDayOfYear(1).truncatedTo(ChronoUnit.DAYS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "y2": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).withDayOfYear(1).truncatedTo(ChronoUnit.DAYS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "q": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z'))); def param2 = param1 != null ? param1.withMonth((((param1.getMonthValue() - 1) / 3) * 3) + 1).withDayOfMonth(1).truncatedTo(ChronoUnit.DAYS) : null; def param3 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param3.format(param2)"
      |      }
      |    },
      |    "q2": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z'))); def param2 = param1 != null ? param1.withMonth((((param1.getMonthValue() - 1) / 3) * 3) + 1).withDayOfMonth(1).truncatedTo(ChronoUnit.DAYS) : null; def param3 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param3.format(param2)"
      |      }
      |    },
      |    "m": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).withDayOfMonth(1).truncatedTo(ChronoUnit.DAYS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "m2": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).withDayOfMonth(1).truncatedTo(ChronoUnit.DAYS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "w": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).with(DayOfWeek.MONDAY).truncatedTo(ChronoUnit.DAYS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "w2": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).with(DayOfWeek.MONDAY).truncatedTo(ChronoUnit.DAYS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "d": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).truncatedTo(ChronoUnit.DAYS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "d2": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).truncatedTo(ChronoUnit.DAYS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "h": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).truncatedTo(ChronoUnit.HOURS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "h2": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).truncatedTo(ChronoUnit.HOURS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "mi": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).truncatedTo(ChronoUnit.MINUTES)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "mi2": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).truncatedTo(ChronoUnit.MINUTES)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "lastSeen": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).truncatedTo(ChronoUnit.SECONDS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    },
      |    "lastSeen2": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).truncatedTo(ChronoUnit.SECONDS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd\"); (param1 == null) ? null : param2.format(param1)"
      |      }
      |    }
      |  },
      |  "_source": {
      |    "includes": [
      |      "identifier"
      |    ]
      |  }
      |}""".stripMargin
      .replaceAll("\\s", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defe", "def e")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(";", "; ")
      .replaceAll(",ChronoUnit", ", ChronoUnit")
      .replaceAll("=DateTimeFormatter", " = DateTimeFormatter")
      .replaceAll("==", " == ")
      .replaceAll("-(\\d)", " - $1")
      .replaceAll("\\+", " + ")
      .replaceAll("/", " / ")
      .replaceAll("\\*", " * ")
      .replaceAll("=p", " = p")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll(">", " > ")
      .replaceAll(",LocalDate", ", LocalDate")
  }

  it should "handle datetime_parse function" in { // #25
    val select: ElasticSearchRequest =
      SelectStatement(dateTimeParse)
    val query = select.query
    println(query)
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "exists": {
        |            "field": "identifier2"
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "identifier": {
        |      "terms": {
        |        "field": "identifier",
        |        "size": 65536,
        |        "min_doc_count": 1,
        |        "order": {
        |          "ct": "desc"
        |        }
        |      },
        |      "aggs": {
        |        "ct": {
        |          "value_count": {
        |            "field": "identifier2"
        |          }
        |        },
        |        "lastSeen": {
        |          "max": {
        |            "field": "createdAt",
        |            "script": {
        |              "lang": "painless",
        |              "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value); def param2 = (param1 == null) ? null : ZonedDateTime.parse(param1, new DateTimeFormatterBuilder().appendPattern(\"yyyy-MM-dd HH:mm:ss\").appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).toFormatter().withZone(ZoneId.of('Z'))); def param3 = (param2 == null) ? null : (def)(param2.truncatedTo(ChronoUnit.MINUTES)); (param3 == null) ? null : (def)(param3.get(ChronoField.YEAR))"
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
        .replaceAll("defp", "def p")
        .replaceAll("defe", "def e")
        .replaceAll("if\\(", "if (")
        .replaceAll("=\\(", " = (")
        .replaceAll("\\?", " ? ")
        .replaceAll(":null", " : null")
        .replaceAll("null:", "null : ")
        .replaceAll("return", " return ")
        .replaceAll(";", "; ")
        .replaceAll("==", " == ")
        .replaceAll("!=", " != ")
        .replaceAll("&&", " && ")
        .replaceAll("\\|\\|", " || ")
        .replaceAll(">", " > ")
        .replaceAll(",ZonedDateTime", ", ZonedDateTime")
        .replaceAll("=DateTimeFormatter", " = DateTimeFormatter")
        .replaceAll(",DateTimeFormatter", ", DateTimeFormatter")
        .replaceAll("ddHH", "dd HH"),
      "identifier",
      "identifier"
    )
  }

  it should "handle datetime_format function" in {
    val select: ElasticSearchRequest =
      SelectStatement(dateTimeFormat)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "exists": {
        |            "field": "identifier2"
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "script_fields": {
        |    "lastSeen": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toInstant().atZone(ZoneId.of('Z')).withDayOfMonth(1).truncatedTo(ChronoUnit.DAYS)); def param2 = DateTimeFormatter.ofPattern(\"yyyy-MM-dd HH:mm:ss\"); (param1 == null) ? null : param2.format(param1)"
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defe", "def e")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(";", "; ")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll(">", " > ")
      .replaceAll(",ZonedDateTime", ", ZonedDateTime")
      .replaceAll("=DateTimeFormatter", " = DateTimeFormatter")
      .replaceAll("ddHH", "dd HH")
  }

  it should "handle date_diff function as script field" in {
    val select: ElasticSearchRequest =
      SelectStatement(dateDiff)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "script_fields": {
        |    "diff": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['updatedAt'].size() == 0 ? null : doc['updatedAt'].value.toInstant().atZone(ZoneId.of('Z'))); def param2 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z'))); (param1 == null || param2 == null) ? null : Long.valueOf(ChronoUnit.DAYS.between(param1.toLocalDate(), param2.toLocalDate()))"
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defe", "def e")
      .replaceAll("defa", "def a")
      .replaceAll("defleft", "def left")
      .replaceAll("false:", "false : ")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(",p", ", p")
      .replaceAll(";", "; ")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
  }

  it should "handle aggregation with date_diff function" in {
    val select: ElasticSearchRequest =
      SelectStatement(aggregationWithDateDiff)
    val query = select.query
    println(query)
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "identifier": {
        |      "terms": {
        |        "field": "identifier",
        |        "size": 65536,
        |        "min_doc_count": 1
        |      },
        |      "aggs": {
        |        "max_diff": {
        |          "max": {
        |            "script": {
        |              "lang": "painless",
        |              "source": "def param1 = (doc['updatedAt'].size() == 0 ? null : doc['updatedAt'].value.toInstant().atZone(ZoneId.of('Z'))); def param2 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value); def param3 = (param2 == null) ? null : ZonedDateTime.parse(param2, new DateTimeFormatterBuilder().appendPattern(\"yyyy-MM-dd HH:mm:ss\").appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).toFormatter().withZone(ZoneId.of('Z'))); (param1 == null || param2 == null) ? null : Long.valueOf(ChronoUnit.DAYS.between(param1.toLocalDate(), param3.toLocalDate()))"
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
        .replaceAll("defp", "def p")
        .replaceAll("defe", "def e")
        .replaceAll("defa", "def a")
        .replaceAll("defleft", "def left")
        .replaceAll("false:", "false : ")
        .replaceAll("if\\(", "if (")
        .replaceAll("=\\(", " = (")
        .replaceAll("\\?", " ? ")
        .replaceAll(":null", " : null")
        .replaceAll("null:", "null : ")
        .replaceAll("return", " return ")
        .replaceAll(",p", ", p")
        .replaceAll(";", "; ")
        .replaceAll("==", " == ")
        .replaceAll("!=", " != ")
        .replaceAll("&&", " && ")
        .replaceAll("\\|\\|", " || ")
        .replaceAll("=DateTimeFormatter", " = DateTimeFormatter")
        .replaceAll(",DateTimeFormatter", ", DateTimeFormatter")
        .replaceAll("ddHH", "dd HH"),
      "identifier",
      "identifier"
    )
  }

  it should "handle date_add function as script field" in {
    val select: ElasticSearchRequest =
      SelectStatement(dateAdd)
    val query = select.query
    println(query)
    query shouldBe
    """{
      |  "query": {
      |    "bool": {
      |      "filter": [
      |        {
      |          "exists": {
      |            "field": "identifier2"
      |          }
      |        }
      |      ]
      |    }
      |  },
      |  "script_fields": {
      |    "lastSeen": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.plus(10, ChronoUnit.DAYS)); param1"
      |      }
      |    },
      |    "trigger": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['createdDate'].size() == 0 ? null : doc['createdDate'].value.plus(1, ChronoUnit.WEEKS)); param1"
      |      }
      |    }
      |  },
      |  "_source": {
      |    "includes": [
      |      "identifier"
      |    ]
      |  }
      |}""".stripMargin
      .replaceAll("\\s", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defe", "def e")
      .replaceAll("defs", "def s")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll("between\\(s,", "between(s, ")
      .replaceAll(";", "; ")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("ChronoUnit", " ChronoUnit")
  }

  it should "handle date_sub function as script field" in { // 30
    val select: ElasticSearchRequest =
      SelectStatement(dateSub)
    val query = select.query
    println(query)
    query shouldBe
    """{
      |  "query": {
      |    "bool": {
      |      "filter": [
      |        {
      |          "exists": {
      |            "field": "identifier2"
      |          }
      |        }
      |      ]
      |    }
      |  },
      |  "script_fields": {
      |    "lastSeen": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.minus(10, ChronoUnit.DAYS)); param1"
      |      }
      |    },
      |    "lastMonth": {
      |      "script": {
      |        "lang": "painless",
      |        "source": "def param1 = (doc['createdDate'].size() == 0 ? null : doc['createdDate'].value.minus(2, ChronoUnit.MONTHS)); param1"
      |      }
      |    }
      |  },
      |  "_source": {
      |    "includes": [
      |      "identifier"
      |    ]
      |  }
      |}""".stripMargin
      .replaceAll("\\s", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defe", "def e")
      .replaceAll("defs", "def s")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll("between\\(s,", "between(s, ")
      .replaceAll(";", "; ")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("ChronoUnit", " ChronoUnit")
  }

  it should "handle datetime_add function as script field" in {
    val select: ElasticSearchRequest =
      SelectStatement(dateTimeAdd)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "exists": {
        |            "field": "identifier2"
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "script_fields": {
        |    "lastSeen": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.plus(10, ChronoUnit.DAYS)); param1"
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defe", "def e")
      .replaceAll("defs", "def s")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll("between\\(s,", "between(s, ")
      .replaceAll(";", "; ")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("ChronoUnit", " ChronoUnit")
  }

  it should "handle datetime_sub function as script field" in {
    val select: ElasticSearchRequest =
      SelectStatement(dateTimeSub)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "exists": {
        |            "field": "identifier2"
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "script_fields": {
        |    "lastSeen": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.minus(10, ChronoUnit.DAYS)); param1"
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defe", "def e")
      .replaceAll("defs", "def s")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll("between\\(s,", "between(s, ")
      .replaceAll(";", "; ")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("ChronoUnit", " ChronoUnit")
  }

  it should "handle is_null function as script field" in {
    val select: ElasticSearchRequest =
      SelectStatement(isnull)
    val query = select.query
    println(query)
    // SCHEMA-5 D2 -- every item is computed: no `_source` is fetched (RUN: ComputedProjectionSpec)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "script_fields": {
        |    "flag": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); param1 == null"
        |      }
        |    }
        |  },
        |  "_source": false
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defe", "def e")
      .replaceAll("defs", "def s")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":false", " : false")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll("between\\(s,", "between(s, ")
      .replaceAll(";", "; ")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replace("\"_source\" : false", "\"_source\":false")
  }

  it should "handle is_notnull function as script field" in {
    val select: ElasticSearchRequest =
      SelectStatement(isnotnull)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "script_fields": {
        |    "flag": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); param1 != null"
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defe", "def e")
      .replaceAll("defs", "def s")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":true", " : true")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll("between\\(s,", "between(s, ")
      .replaceAll(";", "; ")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
  }

  it should "handle is_null criteria as must_not exists" in {
    val select: ElasticSearchRequest =
      SelectStatement(isNullCriteria)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "bool": {
        |            "must_not": [
        |              {
        |                "exists": {
        |                  "field": "identifier"
        |                }
        |              }
        |            ]
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "*"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "handle is_notnull criteria as exists" in {
    val select: ElasticSearchRequest =
      SelectStatement(isNotNullCriteria)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "exists": {
        |            "field": "identifier"
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "*"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "handle coalesce function as script field" in {
    val select: ElasticSearchRequest =
      SelectStatement(coalesce)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "script_fields": {
        |    "c": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).minus(35, ChronoUnit.MINUTES)); def param2 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')).toLocalDate(); (param1 != null ? param1 : param2)",
        |        "params": {
        |          "__now__": 1767139200000
        |        }
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll(";defp", "; defp")
      .replaceAll("defp", "def p")
      .replaceAll("defv", " def v")
      .replaceAll("defe", "def e")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll(";}", "; }")
      .replaceAll(";e", "; e")
      .replaceAll(";v", "; v")
      .replaceAll(":p", " : p")
      .replaceAll(";p", "; p")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("ChronoUnit", " ChronoUnit")
      .replaceAll("=ZonedDateTime", " = ZonedDateTime")
      .replaceAll(":ZonedDateTime", " : ZonedDateTime")
      .replaceAll(";\\(param", "; (param")
      .replaceAll(",ZoneId.of", ", ZoneId.of")
  }

  it should "handle nullif function as script field" in {
    val select: ElasticSearchRequest =
      SelectStatement(nullif)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "script_fields": {
        |    "c": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value); def param2 = LocalDate.parse(\"2025-09-11\", DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")).minus(2, ChronoUnit.DAYS); def param3 = param1 == null || (param2 != null && param1.isEqual(param2)) ? null : param1; def param4 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')).toLocalDate(); (param3 != null ? param3 : param4)",
        |        "params": {
        |          "__now__": 1767139200000
        |        }
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defv", " def v")
      .replaceAll("defa", "def a")
      .replaceAll("defleft", "def left")
      .replaceAll("false:", "false : ")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("between\\(s,", "between(s, ")
      .replaceAll(";def", "; def")
      .replaceAll(";return", "; return")
      .replaceAll(";v", "; v")
      .replaceAll("(\\d)=p", "$1 = p")
      .replaceAll(";p", "; p")
      .replaceAll(":p", " : p")
      .replaceAll("returnv", " return v")
      .replaceAll("returne", " return e")
      .replaceAll(";}", "; }")
      .replaceAll(";\\(", "; (")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll(";\\s\\s", "; ")
      .replaceAll("ChronoUnit", " ChronoUnit")
      .replaceAll(",LocalDate", ", LocalDate")
      .replaceAll("=LocalDate", " = LocalDate")
      .replaceAll("=DateTimeFormatter", " = DateTimeFormatter")
      .replaceAll(",DateTimeFormatter", ", DateTimeFormatter")
      .replaceAll("=ZonedDateTime", " = ZonedDateTime")
      .replaceAll(":ZonedDateTime", " : ZonedDateTime")
      .replaceAll(";\\(param", "; (param")
      .replaceAll(",ZoneId.of", ", ZoneId.of")
  }

  it should "emit top_hits for ROW_NUMBER per-department" in {
    val select: ElasticSearchRequest = SelectStatement(rowNumber)
    val query = select.query
    println(query)
    query shouldBe
    NullGroupPins.withNullGroup(
      """{"query":{"match_all":{}},"size":0,"_source":false,"aggs":{"department":{"terms":{"field":"department","size":65536,"min_doc_count":1},"aggs":{"rn":{"top_hits":{"size":100,"sort":[{"salary":{"order":"desc"}}],"_source":{"includes":["salary"]}}}}}}}""",
      "department",
      "department"
    )
  }

  it should "emit top_hits for ROW_NUMBER without PARTITION BY" in {
    val select: ElasticSearchRequest = SelectStatement(rowNumberNoPartition)
    val query = select.query
    println(query)
    query shouldBe
    """{"query":{"match_all":{}},"size":0,"_source":false,"aggs":{"rn":{"top_hits":{"size":100,"sort":[{"salary":{"order":"desc"}}],"_source":{"includes":["salary"]}}}}}"""
  }

  it should "emit top_hits for RANK per-department" in {
    val select: ElasticSearchRequest = SelectStatement(rankSql)
    val query = select.query
    println(query)
    query shouldBe
    NullGroupPins.withNullGroup(
      """{"query":{"match_all":{}},"size":0,"_source":false,"aggs":{"department":{"terms":{"field":"department","size":65536,"min_doc_count":1},"aggs":{"r":{"top_hits":{"size":100,"sort":[{"salary":{"order":"desc"}}],"_source":{"includes":["salary"]}}}}}}}""",
      "department",
      "department"
    )
  }

  it should "emit top_hits for DENSE_RANK per-department" in {
    val select: ElasticSearchRequest = SelectStatement(denseRank)
    val query = select.query
    println(query)
    query shouldBe
    NullGroupPins.withNullGroup(
      """{"query":{"match_all":{}},"size":0,"_source":false,"aggs":{"department":{"terms":{"field":"department","size":65536,"min_doc_count":1},"aggs":{"dr":{"top_hits":{"size":100,"sort":[{"salary":{"order":"desc"}}],"_source":{"includes":["salary"]}}}}}}}""",
      "department",
      "department"
    )
  }

  it should "push LIMIT N inside OVER into top_hits.size for ranking (top-N per group)" in {
    val select: ElasticSearchRequest = SelectStatement(rankTopN)
    val query = select.query
    println(query)
    query shouldBe
    NullGroupPins.withNullGroup(
      """{"query":{"match_all":{}},"size":0,"_source":false,"aggs":{"department":{"terms":{"field":"department","size":65536,"min_doc_count":1},"aggs":{"r":{"top_hits":{"size":3,"sort":[{"salary":{"order":"desc"}}],"_source":{"includes":["salary"]}}}}}}}""",
      "department",
      "department"
    )
  }

  it should "handle GREATEST 2-arg as script field" in {
    val select: ElasticSearchRequest = SelectStatement(greatest2)
    val query = select.query
    println(query)
    // SCHEMA-5 D2 -- every item is computed: no `_source` is fetched (RUN: ComputedProjectionSpec)
    query shouldBe
    """{"query":{"match_all":{}},"script_fields":{"hi":{"script":{"lang":"painless","source":"def param1 = (doc['price_us'].size() == 0 ? null : doc['price_us'].value); def param2 = (doc['price_eu'].size() == 0 ? null : doc['price_eu'].value); (param1 == null ? param2 : (param2 == null ? param1 : Math.max(param1, param2)))"}}},"_source":false}"""
  }

  it should "handle GREATEST 3-arg as script field" in {
    val select: ElasticSearchRequest = SelectStatement(greatest3)
    val query = select.query
    println(query)
    query shouldBe
    """{"query":{"match_all":{}},"script_fields":{"hi":{"script":{"lang":"painless","source":"def param1 = (doc['price_us'].size() == 0 ? null : doc['price_us'].value); def param2 = (doc['price_eu'].size() == 0 ? null : doc['price_eu'].value); def param3 = (doc['price_uk'].size() == 0 ? null : doc['price_uk'].value); (param1 == null ? (param2 == null ? param3 : (param3 == null ? param2 : Math.max(param2, param3))) : ((param2 == null ? param3 : (param3 == null ? param2 : Math.max(param2, param3))) == null ? param1 : Math.max(param1, (param2 == null ? param3 : (param3 == null ? param2 : Math.max(param2, param3))))))"}}},"_source":{"includes":["sku"]}}"""
  }

  it should "handle LEAST 2-arg as script field" in {
    val select: ElasticSearchRequest = SelectStatement(least2)
    val query = select.query
    println(query)
    // SCHEMA-5 D2 -- every item is computed: no `_source` is fetched (RUN: ComputedProjectionSpec)
    query shouldBe
    """{"query":{"match_all":{}},"script_fields":{"lo":{"script":{"lang":"painless","source":"def param1 = (doc['price_us'].size() == 0 ? null : doc['price_us'].value); def param2 = (doc['price_eu'].size() == 0 ? null : doc['price_eu'].value); (param1 == null ? param2 : (param2 == null ? param1 : Math.min(param1, param2)))"}}},"_source":false}"""
  }

  it should "handle LEAST 3-arg as script field" in {
    val select: ElasticSearchRequest = SelectStatement(least3)
    val query = select.query
    println(query)
    query shouldBe
    """{"query":{"match_all":{}},"script_fields":{"lo":{"script":{"lang":"painless","source":"def param1 = (doc['price_us'].size() == 0 ? null : doc['price_us'].value); def param2 = (doc['price_eu'].size() == 0 ? null : doc['price_eu'].value); def param3 = (doc['price_uk'].size() == 0 ? null : doc['price_uk'].value); (param1 == null ? (param2 == null ? param3 : (param3 == null ? param2 : Math.min(param2, param3))) : ((param2 == null ? param3 : (param3 == null ? param2 : Math.min(param2, param3))) == null ? param1 : Math.min(param1, (param2 == null ? param3 : (param3 == null ? param2 : Math.min(param2, param3))))))"}}},"_source":{"includes":["sku"]}}"""
  }

  it should "not guard non-nullable (literal) GREATEST args with == null" in {
    val select: ElasticSearchRequest = SelectStatement(greatestLiteral)
    val query = select.query
    println(query)
    // Painless rejects `<primitive> == null`; a literal arg must not be guarded.
    query should not include "0 == null"
    query should include("Math.max(0, param1)")
  }

  /** ⚠️ Issue #367 moved this expectation: a safe cast's `try`/`catch` is now HOISTED into the
    * script prologue (`def safe1 = null; try { safe1 = …; } catch … safe1`) so that it can also be
    * used as a predicate operand, where a statement is a compile error. Same semantics — a failed
    * safe cast is NULL — and the hoisted form is EXECUTED on real ES 6.8 / 7.17 / 8.18 / 9.0 by
    * `PredicateFunctionResultSpec`.
    *
    * 🔴 Worth knowing before trusting this fixture: the script it pins is REFUSED by Elasticsearch,
    * before AND after, and for a reason of its own — `param3` compares a `ZonedDateTime` doc-value
    * with `isEqual(LocalDate)` and ES 8.18.3 answers `class_cast_exception: Cannot cast
    * java.time.LocalDate to java.time.chrono.ChronoZonedDateTime`. MEASURED on both forms; the
    * hoist changes nothing about it. A byte pin proves the bytes did not move, not that they RUN.
    */
  it should "handle cast function as script field" in {
    val select: ElasticSearchRequest =
      SelectStatement(conversion)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "script_fields": {
        |    "c": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value); def param2 = LocalDate.parse(\"2025-09-11\", DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")); def param3 = param1 == null || (param2 != null && param1.isEqual(param2)) ? null : param1; def param4 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')).toLocalDate(); def safe1 = null; try { safe1 = (param3 != null ? param3 : param4.atStartOfDay(ZoneId.of('Z')).minus(2, ChronoUnit.HOURS)).toInstant().toEpochMilli(); } catch (Exception e) {} safe1",
        |        "params": {
        |          "__now__": 1767139200000
        |        }
        |      }
        |    },
        |    "c2": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')); param1.toInstant().toEpochMilli()",
        |        "params": {
        |          "__now__": 1767139200000
        |        }
        |      }
        |    },
        |    "c3": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')); param1.toLocalDate()",
        |        "params": {
        |          "__now__": 1767139200000
        |        }
        |      }
        |    },
        |    "c4": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "Long.parseLong(\"125\").longValue()"
        |      }
        |    },
        |    "c5": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = LocalDate.parse((\"2025-09-11\").replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")); param1"
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll(";defp", "; defp")
      .replaceAll("defp", "def p")
      .replaceAll("defv", " def v")
      .replaceAll("defa", "def a")
      .replaceAll("defleft", "def left")
      .replaceAll("false:", "false : ")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll("between\\(s,", "between(s, ")
      .replaceAll(";", "; ")
      .replaceAll("; if", ";if")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll(";\\s\\s", "; ")
      .replaceAll("ChronoUnit", " ChronoUnit")
      .replaceAll(",LocalDate", ", LocalDate")
      .replaceAll("=DateTimeFormatter", " = DateTimeFormatter")
      .replaceAll("try\\{", "try {")
      .replaceAll("}catch", "} catch ")
      .replaceAll("Exceptione\\)", "Exception e) ")
      .replaceAll(",DateTimeFormatter", ", DateTimeFormatter")
      .replaceAll("(\\d)=p", "$1 = p")
      .replaceAll(";p", "; p")
      .replaceAll(":p", " : p")
      .replaceAll("=ZonedDateTime", " = ZonedDateTime")
      .replaceAll("=LocalDate", " = LocalDate")
      .replaceAll(":ZonedDateTime", " : ZonedDateTime")
      .replaceAll("try \\{", "try { ")
      .replaceAll("} catch", " } catch")
      .replaceAll(";\\(param", "; (param")
      .replaceAll(",ZoneId.of", ", ZoneId.of")
      // The three rules the hoisted safe cast needs, in this chain's own idiom: the chain strips ALL
      // whitespace from the expectation and then puts back the spaces it wants, so a new emission
      // pays for every space it introduces.
      .replaceAll("defsafe1=null", "def safe1 = null")
      .replaceAll("\\{\\}safe1", "{} safe1")
      .replaceAll(";\\s\\s", "; ")
  }

  it should "handle case function as script field" in { // 40
    val select: ElasticSearchRequest =
      SelectStatement(caseWhen)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "script_fields": {
        |    "c": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value); def param2 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')).minus(7, ChronoUnit.DAYS); def param3 = param1 == null ? false : (param1.isAfter(param2)); def param4 = (doc['lastSeen'].size() == 0 ? null : doc['lastSeen'].value); def param5 = (doc['lastSeen'].size() == 0 ? null : doc['lastSeen'].value.toInstant().atZone(ZoneId.of('Z')).plus(2, ChronoUnit.DAYS)); def param6 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value); param3 ? param1 : param4 != null ? param5 : param6",
        |        "params": {
        |          "__now__": 1767139200000
        |        }
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defd", " def d")
      .replaceAll("defe", " def e")
      .replaceAll("defl", " def l")
      .replaceAll("if\\(", "if (")
      .replaceAll("\\{if", "{ if")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("false:", "false : ")
      .replaceAll("return", " return ")
      .replaceAll("between\\(s,", "between(s, ")
      .replaceAll(";", "; ")
      .replaceAll(";if", "; if")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll(";\\s\\s", "; ")
      .replaceAll(">", " > ")
      .replaceAll("if \\(\\s*def", "if (def")
      .replaceAll("ChronoUnit", " ChronoUnit")
      .replaceAll("=ZonedDateTime", " = ZonedDateTime")
      .replaceAll("=p", " = p")
      .replaceAll(":p", " : p")
      .replaceAll(",ZoneId.of", ", ZoneId.of")
  }

  it should "handle case with expression function as script field" in {
    val select: ElasticSearchRequest =
      SelectStatement(caseWhenExpr)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "script_fields": {
        |    "c": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')).toLocalDate().minus(7, ChronoUnit.DAYS); def param2 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toLocalDate().minus(3, ChronoUnit.DAYS)); def param3 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value); def param4 = (doc['lastSeen'].size() == 0 ? null : doc['lastSeen'].value.toLocalDate()); def param5 = (doc['lastSeen'].size() == 0 ? null : doc['lastSeen'].value.toInstant().atZone(ZoneId.of('Z')).plus(2, ChronoUnit.DAYS)); def param6 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value); param1 != null && param2 != null && param1.isEqual(param2) ? param3 : param1 != null && param4 != null && param1.isEqual(param4) ? param5 : param6",
        |        "params": {
        |          "__now__": 1767139200000
        |        }
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defd", " def d")
      .replaceAll("defe", " def e")
      .replaceAll("defl", " def l")
      .replaceAll("if\\(", "if (")
      .replaceAll("\\{if", "{ if")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("false:", "false : ")
      .replaceAll("return", " return ")
      .replaceAll("between\\(s,", "between(s, ")
      .replaceAll(";", "; ")
      .replaceAll(";if", "; if")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll(";\\s\\s", "; ")
      .replaceAll(">", " > ")
      .replaceAll("if \\(\\s*def", "if (def")
      .replaceAll("ChronoUnit", " ChronoUnit")
      .replaceAll("=ZonedDateTime", " = ZonedDateTime")
      .replaceAll("=e", " = e")
      .replaceAll("=ZonedDateTime", " = ZonedDateTime")
      .replaceAll("=p", " = p")
      .replaceAll(":p", " : p")
      .replaceAll(",ZoneId.of", ", ZoneId.of")
  }

  it should "handle extract function as script field" in {
    val select: ElasticSearchRequest =
      SelectStatement(extract)
    val query = select.query
    println(query)
    // SCHEMA-5 D2 -- every item is computed: no `_source` is fetched (RUN: ComputedProjectionSpec)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "script_fields": {
        |    "dom": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.DAY_OF_MONTH)); param1"
        |      }
        |    },
        |    "dow": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.DAY_OF_WEEK)); param1"
        |      }
        |    },
        |    "doy": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.DAY_OF_YEAR)); param1"
        |      }
        |    },
        |    "m": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.MONTH_OF_YEAR)); param1"
        |      }
        |    },
        |    "y": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.YEAR)); param1"
        |      }
        |    },
        |    "h": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.HOUR_OF_DAY)); param1"
        |      }
        |    },
        |    "minutes": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.MINUTE_OF_HOUR)); param1"
        |      }
        |    },
        |    "s": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.SECOND_OF_MINUTE)); param1"
        |      }
        |    },
        |    "nano": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.NANO_OF_SECOND)); param1"
        |      }
        |    },
        |    "micro": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.MICRO_OF_SECOND)); param1"
        |      }
        |    },
        |    "milli": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.MILLI_OF_SECOND)); param1"
        |      }
        |    },
        |    "epoch": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).getLong(ChronoField.EPOCH_DAY)); param1"
        |      }
        |    },
        |    "off": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.OFFSET_SECONDS)); param1"
        |      }
        |    },
        |    "w": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(java.time.temporal.IsoFields.WEEK_OF_WEEK_BASED_YEAR)); param1"
        |      }
        |    },
        |    "q": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(java.time.temporal.IsoFields.QUARTER_OF_YEAR)); param1"
        |      }
        |    }
        |  },
        |  "_source": false
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll("between\\(s,", "between(s, ")
      .replaceAll(";", "; ")
      .replaceAll(";if", "; if")
      .replaceAll("==", " == ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll(";\\s\\s", "; ")
      .replaceAll(">", " > ")
      .replaceAll("if \\(\\s*def", "if (def")
  }

  it should "handle arithmetic function as script field and condition" in {
    val select: ElasticSearchRequest =
      SelectStatement(arithmetic.replace("as group1", ""))
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "script": {
        |            "script": {
        |              "lang": "painless",
        |              "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); def param2 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')).toLocalDate().get(ChronoField.YEAR); def left1 = (param1 == null) ? null : (param1 * (param2 - 10)); (left1 == null ? false : ((left1 > 10000)))",
        |              "params": {
        |                "__now__": 1767139200000
        |              }
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "script_fields": {
        |    "add": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : (param1 + 1)"
        |      }
        |    },
        |    "sub": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : (param1 - 1)"
        |      }
        |    },
        |    "mul": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : (param1 * 2)"
        |      }
        |    },
        |    "div": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : (param1 / ((double) 2))"
        |      }
        |    },
        |    "mod": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : (param1 % 2)"
        |      }
        |    },
        |    "__c7": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); def param2 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); def lv1 = ((param1 == null || param2 == null) ? null : (param1 * param2)); (lv1 == null) ? null : (lv1 - 10)"
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defe", "def e")
      .replaceAll("defl", "def l")
      .replaceAll("defr", "def r")
      .replaceAll("false:", "false : ")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      // .replaceAll("(\\d)=", "$1 =")
      .replaceAll("=ZonedDateTime", " = ZonedDateTime")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(";", "; ")
      .replaceAll(">", " > ")
      .replaceAll("\\*", " * ")
      .replaceAll("/", " / ")
      .replaceAll("%", " % ")
      .replaceAll("\\+", " + ")
      .replaceAll("-", " - ")
      .replaceAll("==", " == ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll(",ZoneId.of", ", ZoneId.of")
      // issue #382: `/` always yields DOUBLE, so the literal divisor is coerced. Same rule the
      // mathematic-function expectation below already uses -- the whitespace-collapsing normaliser
      // cannot put the space back inside `((double) 2)` on its own.
      .replaceAll("\\(double\\)(\\d)", "(double) $1")
  }

  it should "handle mathematic function as script field and condition" in {
    val select: ElasticSearchRequest =
      SelectStatement(mathematical)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "script": {
        |            "script": {
        |              "lang": "painless",
        |              "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); def left1 = (param1 == null) ? null : (param1 != null && param1 < 0 ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('cannot take square root of a negative number')).toString()) : Double.valueOf(Math.sqrt(param1))); (left1 == null ? false : ((left1 > 100.0)))"
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "script_fields": {
        |    "__c2": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); ((param1 == null) ? null : Double.valueOf(Math.abs(param1)) + 1.0) * ((double) 2)"
        |      }
        |    },
        |    "__c3": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : Double.valueOf(Math.ceil(param1))"
        |      }
        |    },
        |    "__c4": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : Double.valueOf(Math.floor(param1))"
        |      }
        |    },
        |    "__c5": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : (param1 != null && param1 < 0 ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('cannot take square root of a negative number')).toString()) : Double.valueOf(Math.sqrt(param1)))"
        |      }
        |    },
        |    "__c6": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : Double.valueOf(Math.exp(param1))"
        |      }
        |    },
        |    "__c7": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : (param1 != null && param1 == 0 ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('cannot take logarithm of zero')).toString()) : (param1 != null && param1 < 0 ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('cannot take logarithm of a negative number')).toString()) : Double.valueOf(Math.log(param1))))"
        |      }
        |    },
        |    "__c8": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : (param1 != null && param1 == 0 ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('cannot take logarithm of zero')).toString()) : (param1 != null && param1 < 0 ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('cannot take logarithm of a negative number')).toString()) : Double.valueOf(Math.log10(param1))))"
        |      }
        |    },
        |    "__c9": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : Double.valueOf(Math.pow(param1, 3))"
        |      }
        |    },
        |    "__c10": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); def param2 = Math.pow(10, 0); (param1 == null || param2 == null) ? null : Long.valueOf((long) (Math.signum(param1) * Math.round(Math.abs(param1) * param2) / param2))"
        |      }
        |    },
        |    "__c11": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); def param2 = Math.pow(10, 2); (param1 == null || param2 == null) ? null : Double.valueOf(Math.signum(param1) * Math.round(Math.abs(param1) * param2) / param2)"
        |      }
        |    },
        |    "__c12": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : (param1 > 0 ? 1 : (param1 < 0 ? -1 : 0))"
        |      }
        |    },
        |    "__c13": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : Double.valueOf(Math.cos(param1))"
        |      }
        |    },
        |    "__c14": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : (param1 != null && (param1 < -1 || param1 > 1) ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('ACOS is undefined outside [-1,1]')).toString()) : Double.valueOf(Math.acos(param1)))"
        |      }
        |    },
        |    "__c15": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : Double.valueOf(Math.sin(param1))"
        |      }
        |    },
        |    "__c16": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : (param1 != null && (param1 < -1 || param1 > 1) ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('ASIN is undefined outside [-1,1]')).toString()) : Double.valueOf(Math.asin(param1)))"
        |      }
        |    },
        |    "__c17": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : Double.valueOf(Math.tan(param1))"
        |      }
        |    },
        |    "__c18": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : Double.valueOf(Math.atan(param1))"
        |      }
        |    },
        |    "__c19": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier'].size() == 0 ? null : doc['identifier'].value); (param1 == null) ? null : Double.valueOf(Math.atan2(param1, 3.0))"
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defa", "def a")
      .replaceAll("defleft", "def left")
      .replaceAll("false:", "false : ")
      .replaceAll("defp", "def p")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll(":\\(", " : (")
      .replaceAll(":0", " : 0")
      .replaceAll("=Math", " = Math")
      .replaceAll(",(\\d)", ", $1")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll("between\\(s,", "between(s, ")
      .replaceAll(";", "; ")
      .replaceAll("; if", ";if")
      .replaceAll("==", " == ")
      .replaceAll("\\+", " + ")
      .replaceAll("\\*", " * ")
      .replaceAll("/", " / ")
      .replaceAll(">", " > ")
      .replaceAll("<", " < ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll(";\\s\\s", "; ")
      .replaceAll("ChronoUnit", " ChronoUnit")
      .replaceAll(",LocalDate", ", LocalDate")
      .replaceAll("=DateTimeFormatter", " = DateTimeFormatter")
      .replaceAll("\\(double\\)(\\d)", "(double) $1")
      // ROUND to no decimal place: `Long.valueOf((long) (…))`, a space the normaliser cannot restore
      .replaceAll("\\(long\\)\\(", "(long) (")
      .replace(
        "(param1 != null && param1 < 0 ? Double.valueOf(Optional.empty().orElseThrow(()- > newIllegalArgumentException('cannottakesquarerootofanegativenumber')).toString()):Double.valueOf(Math.sqrt(param1)))",
        "(param1 != null && param1 < 0 ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('cannot take square root of a negative number')).toString()) : Double.valueOf(Math.sqrt(param1)))"
      )
      .replace(
        "(param1 != null && param1 == 0 ? Double.valueOf(Optional.empty().orElseThrow(()- > newIllegalArgumentException('cannottakelogarithmofzero')).toString()) : (param1 != null && param1 < 0 ? Double.valueOf(Optional.empty().orElseThrow(()- > newIllegalArgumentException('cannottakelogarithmofanegativenumber')).toString()):Double.valueOf(Math.log(param1))))",
        "(param1 != null && param1 == 0 ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('cannot take logarithm of zero')).toString()) : (param1 != null && param1 < 0 ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('cannot take logarithm of a negative number')).toString()) : Double.valueOf(Math.log(param1))))"
      )
      .replace(
        "(param1 != null && param1 == 0 ? Double.valueOf(Optional.empty().orElseThrow(()- > newIllegalArgumentException('cannottakelogarithmofzero')).toString()) : (param1 != null && param1 < 0 ? Double.valueOf(Optional.empty().orElseThrow(()- > newIllegalArgumentException('cannottakelogarithmofanegativenumber')).toString()):Double.valueOf(Math.log10(param1))))",
        "(param1 != null && param1 == 0 ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('cannot take logarithm of zero')).toString()) : (param1 != null && param1 < 0 ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('cannot take logarithm of a negative number')).toString()) : Double.valueOf(Math.log10(param1))))"
      )
      .replace(
        "(param1 != null && (param1 < -1 || param1 > 1) ? Double.valueOf(Optional.empty().orElseThrow(()- > newIllegalArgumentException('ASINisundefinedoutside[-1, 1]')).toString()):Double.valueOf(Math.asin(param1)))",
        "(param1 != null && (param1 < -1 || param1 > 1) ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('ASIN is undefined outside [-1,1]')).toString()) : Double.valueOf(Math.asin(param1)))"
      )
      .replace(
        "(param1 != null && (param1 < -1 || param1 > 1) ? Double.valueOf(Optional.empty().orElseThrow(()- > newIllegalArgumentException('ACOSisundefinedoutside[-1, 1]')).toString()):Double.valueOf(Math.acos(param1)))",
        "(param1 != null && (param1 < -1 || param1 > 1) ? Double.valueOf(Optional.empty().orElseThrow(() -> new IllegalArgumentException('ACOS is undefined outside [-1,1]')).toString()) : Double.valueOf(Math.acos(param1)))"
      )
  }

  it should "handle string function as script field and condition" in { // 45
    val select: ElasticSearchRequest =
      SelectStatement(string)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "script": {
        |            "script": {
        |              "lang": "painless",
        |              "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); def left1 = (param1 == null) ? null : param1.trim().length(); (left1 == null ? false : ((left1 > 10)))"
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "script_fields": {
        |    "len": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : param1.length()"
        |      }
        |    },
        |    "low": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : param1.toLowerCase()"
        |      }
        |    },
        |    "upp": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : param1.toUpperCase()"
        |      }
        |    },
        |    "sub": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : ((String)param1).substring(0, (int)Math.min(3, ((String)param1).length()))"
        |      }
        |    },
        |    "tr": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : param1.trim()"
        |      }
        |    },
        |    "ltr": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : param1.replaceAll(\"^\\\\s+\",\"\")"
        |      }
        |    },
        |    "rtr": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : param1.replaceAll(\"\\\\s+$\",\"\")"
        |      }
        |    },
        |    "con": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); ((param1 == null ? \"\" : String.valueOf(param1)) + \"_test\" + String.valueOf(1))"
        |      }
        |    },
        |    "l": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : ((String)param1).substring(0, (int)Math.min(5, ((String)param1).length()))"
        |      }
        |    },
        |    "r": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : ((String)param1).substring(((String)param1).length() - (int)Math.min(3, ((String)param1).length()))"
        |      }
        |    },
        |    "rep": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : param1.replace(\"el\", \"le\")"
        |      }
        |    },
        |    "rev": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : new StringBuilder(param1).reverse().toString()"
        |      }
        |    },
        |    "pos": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : param1.indexOf(\"soft\", 0) + 1"
        |      }
        |    },
        |    "reg": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['identifier2'].size() == 0 ? null : doc['identifier2'].value); (param1 == null) ? null : java.util.regex.Pattern.compile(\"soft\", java.util.regex.Pattern.CASE_INSENSITIVE | java.util.regex.Pattern.MULTILINE).matcher(param1).find()"
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defa", "def a")
      .replaceAll("defleft", "def left")
      .replaceAll("false:", "false : ")
      .replaceAll("defe", "def e")
      .replaceAll("defl", "def l")
      .replaceAll("def_", "def _")
      .replaceAll("=_", " = _")
      .replaceAll(",_", ", _")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll(":\\(", " : (")
      .replaceAll(":0", " : 0")
      .replaceAll(",(\\d)", ", $1")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(";", "; ")
      .replaceAll("; if", ";if")
      .replaceAll("==", " == ")
      .replaceAll("\\+(\\d)", " + $1")
      .replaceAll("\\)\\+", ") + ")
      .replaceAll("\\+String", " + String")
      .replaceAll("-", " - ")
      .replaceAll("\\*", " * ")
      .replaceAll("/", " / ")
      .replaceAll(">", " > ")
      .replaceAll("<", " < ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll(";\\s\\s", "; ")
      .replaceAll("false:", "false : ")
      .replaceAll("(\\d),", "$1, ")
      .replaceAll(":(\\d)", " : $1")
      .replaceAll("new", "new ")
      .replaceAll(""",\\"le""", """, \\"le""")
      .replaceAll(":arg", " : arg")
      .replaceAll(",java", ", java")
      .replaceAll("\\|java", " | java")
      .replace("\\\"\\\":", "\\\"\\\" : ")
  }

  it should "handle top hits aggregation" in {
    val select: ElasticSearchRequest =
      SelectStatement(topHits)
    val query = select.query
    println(query)
    // TF-2d (D1) -- `employees`' top_hits asks for 100 values (the default
    // `index.max_inner_result_window`), never the statement's LIMIT 1000, which Elasticsearch refused
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "dept": {
        |      "terms": {
        |        "field": "department",
        |        "size": 65536,
        |        "min_doc_count": 1
        |      },
        |      "aggs": {
        |        "first_salary": {
        |          "top_hits": {
        |            "size": 1,
        |            "sort": [
        |              {
        |                "hire_date": {
        |                  "order": "asc"
        |                }
        |              }
        |            ],
        |            "_source": {
        |              "includes": [
        |                "salary",
        |                "firstName"
        |              ]
        |            }
        |          }
        |        },
        |        "last_salary": {
        |          "top_hits": {
        |            "size": 1,
        |            "sort": [
        |              {
        |                "hire_date": {
        |                  "order": "desc"
        |                }
        |              }
        |            ],
        |            "_source": {
        |              "includes": [
        |                "salary",
        |                "firstName"
        |              ]
        |            }
        |          }
        |        },
        |        "employees": {
        |          "top_hits": {
        |            "size": 100,
        |            "sort": [
        |              {
        |                "hire_date": {
        |                  "order": "asc"
        |                }
        |              },
        |              {
        |                "salary": {
        |                  "order": "desc"
        |                }
        |              }
        |            ],
        |            "_source": {
        |              "includes": [
        |                "name"
        |              ]
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s+", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
        .replaceAll("defp", "def p")
        .replaceAll("defa", "def a")
        .replaceAll("defleft", "def left")
        .replaceAll("false:", "false : ")
        .replaceAll("defe", "def e")
        .replaceAll("defl", "def l")
        .replaceAll("def_", "def _")
        .replaceAll("=_", " = _")
        .replaceAll(",_", ", _")
        .replaceAll(",\\(", ", (")
        .replaceAll("if\\(", "if (")
        .replaceAll("=\\(", " = (")
        .replaceAll(":\\(", " : (")
        .replaceAll(",(\\d)", ", $1")
        .replaceAll("\\?", " ? ")
        .replaceAll(":null", " : null")
        .replaceAll("null:", "null : ")
        .replaceAll("return", " return ")
        .replaceAll(";", "; ")
        .replaceAll("; if", ";if")
        .replaceAll("==", " == ")
        .replaceAll("\\+", " + ")
        .replaceAll("-", " - ")
        .replaceAll("\\*", " * ")
        .replaceAll("/", " / ")
        .replaceAll(">", " > ")
        .replaceAll("<", " < ")
        .replaceAll("!=", " != ")
        .replaceAll("&&", " && ")
        .replaceAll("\\|\\|", " || "),
      "dept",
      "department"
    )
  }

  it should "handle last day function" in {
    val select: ElasticSearchRequest =
      SelectStatement(lastDay)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "script": {
        |            "script": {
        |              "lang": "painless",
        |              "source": "def param1 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')); param1.toLocalDate().with(TemporalAdjusters.lastDayOfMonth()).get(ChronoField.DAY_OF_MONTH) > 28",
        |              "params": {
        |                "__now__": 1767139200000
        |              }
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "script_fields": {
        |    "ld": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toLocalDate()); (param1 == null) ? null : param1.with(TemporalAdjusters.lastDayOfMonth())"
        |      }
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "identifier"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defa", "def a")
      .replaceAll("defleft", "def left")
      .replaceAll("false:", "false : ")
      .replaceAll("defe", "def e")
      .replaceAll("defl", "def l")
      .replaceAll("def_", "def _")
      .replaceAll("=_", " = _")
      .replaceAll(",_", ", _")
      .replaceAll(",\\(", ", (")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll(":\\(", " : (")
      .replaceAll(",(\\d)", ", $1")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(";", "; ")
      .replaceAll("; if", ";if")
      .replaceAll("==", " == ")
      .replaceAll("\\+", " + ")
      .replaceAll("-", " - ")
      .replaceAll("\\*", " * ")
      .replaceAll("/", " / ")
      .replaceAll(">", " > ")
      .replaceAll("<", " < ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("(\\d)=", "$1 = ")
      .replaceAll(",ZoneId.of", ", ZoneId.of")
  }

  it should "handle all extractors" in {
    val select: ElasticSearchRequest =
      SelectStatement(extractors)
    val query = select.query
    println(query)
    // SCHEMA-5 D2 -- every item is computed: no `_source` is fetched (RUN: ComputedProjectionSpec)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "script_fields": {
        |    "y": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.YEAR)); param1"
        |      }
        |    },
        |    "m": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.MONTH_OF_YEAR)); param1"
        |      }
        |    },
        |    "wd": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z'))); (param1 == null) ? null : (param1.get(ChronoField.DAY_OF_WEEK) + 6) % 7"
        |      }
        |    },
        |    "yd": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.DAY_OF_YEAR)); param1"
        |      }
        |    },
        |    "d": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.DAY_OF_MONTH)); param1"
        |      }
        |    },
        |    "h": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.HOUR_OF_DAY)); param1"
        |      }
        |    },
        |    "minutes": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.MINUTE_OF_HOUR)); param1"
        |      }
        |    },
        |    "s": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.SECOND_OF_MINUTE)); param1"
        |      }
        |    },
        |    "nano": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.NANO_OF_SECOND)); param1"
        |      }
        |    },
        |    "micro": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.MICRO_OF_SECOND)); param1"
        |      }
        |    },
        |    "milli": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.MILLI_OF_SECOND)); param1"
        |      }
        |    },
        |    "epoch": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).getLong(ChronoField.EPOCH_DAY)); param1"
        |      }
        |    },
        |    "off": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.OFFSET_SECONDS)); param1"
        |      }
        |    },
        |    "w": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(java.time.temporal.IsoFields.WEEK_OF_WEEK_BASED_YEAR)); param1"
        |      }
        |    },
        |    "q": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def param1 = (doc['createdAt'].size() == 0 ? null : doc['createdAt'].value.toInstant().atZone(ZoneId.of('Z')).get(java.time.temporal.IsoFields.QUARTER_OF_YEAR)); param1"
        |      }
        |    }
        |  },
        |  "_source": false
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defa", "def a")
      .replaceAll("defleft", "def left")
      .replaceAll("false:", "false : ")
      .replaceAll("defe", "def e")
      .replaceAll("defl", "def l")
      .replaceAll("def_", "def _")
      .replaceAll("=_", " = _")
      .replaceAll(",_", ", _")
      .replaceAll(",\\(", ", (")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll(":\\(", " : (")
      .replaceAll(",(\\d)", ", $1")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(";", "; ")
      .replaceAll("; if", ";if")
      .replaceAll("==", " == ")
      .replaceAll("\\+", " + ")
      .replaceAll("-", " - ")
      .replaceAll("\\*", " * ")
      .replaceAll("/", " / ")
      .replaceAll("%", " % ")
      .replaceAll(">", " > ")
      .replaceAll("<", " < ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("(\\d)=", "$1 = ")
  }

  it should "handle geo distance as script fields and criteria" in {
    val select: ElasticSearchRequest =
      SelectStatement(geoDistance)
    val query = select.query
    println(query)
    // SCHEMA-5 D2 -- every item is computed: no `_source` is fetched (RUN: ComputedProjectionSpec)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "bool": {
        |            "must": [
        |              {
        |                "script": {
        |                  "script": {
        |                    "lang": "painless",
        |                    "source": "def arg0 = (doc['toLocation'].size() == 0 ? null : doc['toLocation']); (arg0 == null) ? null : arg0.arcDistance(params.lat, params.lon) >= 4000000.0",
        |                    "params": {
        |                      "lat": -70.0,
        |                      "lon": 40.0
        |                    }
        |                  }
        |                }
        |              },
        |              {
        |                "geo_distance": {
        |                  "distance": "5000km",
        |                  "toLocation": [
        |                    40.0,
        |                    -70.0
        |                  ]
        |                }
        |              }
        |            ]
        |          }
        |        },
        |        {
        |          "script": {
        |            "script": {
        |              "lang": "painless",
        |              "source": "def arg0 = (doc['fromLocation'].size() == 0 ? null : doc['fromLocation']); def arg1 = (doc['toLocation'].size() == 0 ? null : doc['toLocation']); (arg0 == null || arg1 == null) ? null : arg0.arcDistance(arg1.lat, arg1.lon) < 2000000.0"
        |            }
        |          }
        |        },
        |        {
        |          "script": {
        |            "script": {
        |              "lang": "painless",
        |              "source": "0.0 < 1000000.0"
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "script_fields": {
        |    "d1": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def arg0 = (doc['toLocation'].size() == 0 ? null : doc['toLocation']); (arg0 == null) ? null : arg0.arcDistance(params.lat, params.lon)",
        |        "params": {
        |          "lat": -70.0,
        |          "lon": 40.0
        |        }
        |      }
        |    },
        |    "d2": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "def arg0 = (doc['fromLocation'].size() == 0 ? null : doc['fromLocation']); (arg0 == null) ? null : arg0.arcDistance(params.lat, params.lon)",
        |        "params": {
        |          "lat": -70.0,
        |          "lon": 40.0
        |        }
        |      }
        |    },
        |    "d3": {
        |      "script": {
        |        "lang": "painless",
        |        "source": "8318612.0"
        |      }
        |    }
        |  },
        |  "_source": false
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defv", " def v")
      .replaceAll("defa", "def a")
      .replaceAll("defleft", "def left")
      .replaceAll("false:", "false : ")
      .replaceAll("defe", "def e")
      .replaceAll("defl", "def l")
      .replaceAll("def_", "def _")
      .replaceAll("=_", " = _")
      .replaceAll(",_", ", _")
      .replaceAll(",\\(", ", (")
      .replaceAll("if\\(", "if (")
      .replaceAll("=\\(", " = (")
      .replaceAll(":\\(", " : (")
      .replaceAll(",(\\d)", ", $1")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(";", "; ")
      .replaceAll("; if", ";if")
      .replaceAll("==", " == ")
      .replaceAll("\\+", " + ")
      .replaceAll("\\*", " * ")
      .replaceAll("/", " / ")
      .replaceAll(">(\\d)", " > $1")
      .replaceAll("=(\\d)", "= $1")
      .replaceAll(">=", " >=")
      .replaceAll("<", " < ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("(\\d)=", "$1 = ")
      .replaceAll(",params", ", params")
      .replaceAll("GeoPoint", " GeoPoint")
      .replaceAll("lat,arg", "lat, arg")
  }

  it should "handle between with temporal" in { // 50
    val select: ElasticSearchRequest =
      SelectStatement(betweenTemporal)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "range": {
        |            "createdAt": {
        |              "gte": "now-1M/d",
        |              "lte": "now/d"
        |            }
        |          }
        |        },
        |        {
        |          "bool": {
        |            "must": [
        |              {
        |                "script": {
        |                  "script": {
        |                    "lang": "painless",
        |                    "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toLocalDate()); def param2 = LocalDate.parse((\"2025-09-11\").replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")); param1 == null ? false : (param1.isBefore(param2.with(TemporalAdjusters.lastDayOfMonth())) == false)"
        |                  }
        |                }
        |              },
        |              {
        |                "range": {
        |                  "lastUpdated": {
        |                    "lte": "now/d"
        |                  }
        |                }
        |              }
        |            ]
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "_source": {
        |    "includes": [
        |      "*"
        |    ]
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defa", "def a")
      .replaceAll("defleft", "def left")
      .replaceAll("false:", "false : ")
      .replaceAll("defe", "def e")
      .replaceAll("defl", "def l")
      .replaceAll("def_", "def _")
      .replaceAll("=_", " = _")
      .replaceAll(",_", ", _")
      .replaceAll(",\\(", ", (")
      .replaceAll("if\\(", "if (")
      .replaceAll(">=", " >= ")
      .replaceAll("=\\(", " = (")
      .replaceAll(":\\(", " : (")
      .replaceAll(",(\\d)", ", $1")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(";", "; ")
      .replaceAll("; if", ";if")
      .replaceAll("==", " == ")
      .replaceAll("\\+", " + ")
      .replaceAll(">(\\d)", " > $1")
      .replaceAll("=(\\d)", "= $1")
      .replaceAll("<", " < ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("(\\d)=", "$1 = ")
      .replaceAll(",params", ", params")
      .replaceAll("GeoPoint", " GeoPoint")
      .replaceAll("lat,arg", "lat, arg")
      .replaceAll("false:", "false : ")
      .replaceAll("DateTimeFormatter", " DateTimeFormatter")
  }

  it should "handle nested of nested" in {
    val select: ElasticSearchRequest =
      SelectStatement(nestedOfNested)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "nested": {
        |            "path": "comments",
        |            "query": {
        |              "nested": {
        |                "path": "comments.replies",
        |                "query": {
        |                  "bool": {
        |                    "filter": [
        |                      {
        |                        "match": {
        |                          "comments.content": {
        |                            "query": "Nice"
        |                          }
        |                        }
        |                      },
        |                      {
        |                        "script": {
        |                          "script": {
        |                            "lang": "painless",
        |                            "source": "def param1 = (doc['comments.replies.lastUpdated'].size() == 0 ? null : doc['comments.replies.lastUpdated'].value.toLocalDate()); def param2 = LocalDate.parse((\"2025-09-10\").replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")); param1 == null ? false : (param1.isBefore(param2.with(TemporalAdjusters.lastDayOfMonth())))"
        |                          }
        |                        }
        |                      }
        |                    ]
        |                  }
        |                },
        |                "inner_hits": {
        |                  "name": "matched_replies",
        |                  "from": 0,
        |                  "size": 5,
        |                  "docvalue_fields": [
        |                    "comments.replies.reply_author",
        |                    "comments.replies.reply_text"
        |                  ]
        |                }
        |              }
        |            },
        |            "inner_hits": {
        |              "name": "matched_comments",
        |              "from": 0,
        |              "size": 5,
        |              "docvalue_fields": [
        |                "comments.author",
        |                "comments.comments"
        |              ]
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "from": 0,
        |  "size": 5,
        |  "_source": true
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defa", "def a")
      .replaceAll("defleft", "def left")
      .replaceAll("false:", "false : ")
      .replaceAll("defe", "def e")
      .replaceAll("defl", "def l")
      .replaceAll("def_", "def _")
      .replaceAll("=_", " = _")
      .replaceAll(",_", ", _")
      .replaceAll(",\\(", ", (")
      .replaceAll("if\\(", "if (")
      .replaceAll(">=", " >= ")
      .replaceAll("=\\(", " = (")
      .replaceAll(":\\(", " : (")
      .replaceAll(",(\\d)", ", $1")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(";", "; ")
      .replaceAll("; if", ";if")
      .replaceAll("==", " == ")
      .replaceAll("\\+", " + ")
      .replaceAll(">(\\d)", " > $1")
      .replaceAll("=(\\d)", "= $1")
      .replaceAll("<", " < ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("(\\d)=", "$1 = ")
      .replaceAll(",params", ", params")
      .replaceAll("GeoPoint", " GeoPoint")
      .replaceAll("lat,arg", "lat, arg")
      .replaceAll("false:", "false : ")
      .replaceAll("DateTimeFormatter", " DateTimeFormatter")
  }

  it should "handle predicate with distinct nested" in {
    val select: ElasticSearchRequest =
      SelectStatement(predicateWithDistinctNested)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "bool": {
        |            "must_not": [
        |              {
        |                "nested": {
        |                  "path": "replies",
        |                  "query": {
        |                    "script": {
        |                      "script": {
        |                        "lang": "painless",
        |                        "source": "def param1 = (doc['replies.lastUpdated'].size() == 0 ? null : doc['replies.lastUpdated'].value.toLocalDate()); def param2 = LocalDate.parse((\"2025-09-10\").replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")); param1 == null ? false : (param1.isBefore(param2.with(TemporalAdjusters.lastDayOfMonth())))"
        |                      }
        |                    }
        |                  },
        |                  "inner_hits": {
        |                    "name": "matched_replies",
        |                    "from": 0,
        |                    "size": 5,
        |                    "docvalue_fields": [
        |                      "replies.reply_author",
        |                      "replies.reply_text"
        |                    ]
        |                  }
        |                }
        |              }
        |            ],
        |            "filter": [
        |              {
        |                "nested": {
        |                  "path": "comments",
        |                  "query": {
        |                    "match": {
        |                      "comments.content": {
        |                        "query": "Nice"
        |                      }
        |                    }
        |                  },
        |                  "inner_hits": {
        |                    "name": "matched_comments",
        |                    "from": 0,
        |                    "size": 5,
        |                    "docvalue_fields": [
        |                      "comments.author",
        |                      "comments.comments"
        |                    ]
        |                  }
        |                }
        |              }
        |            ]
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "from": 0,
        |  "size": 5,
        |  "_source": true
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defa", "def a")
      .replaceAll("defleft", "def left")
      .replaceAll("false:", "false : ")
      .replaceAll("defe", "def e")
      .replaceAll("defl", "def l")
      .replaceAll("def_", "def _")
      .replaceAll("=_", " = _")
      .replaceAll(",_", ", _")
      .replaceAll(",\\(", ", (")
      .replaceAll("if\\(", "if (")
      .replaceAll(">=", " >= ")
      .replaceAll("=\\(", " = (")
      .replaceAll(":\\(", " : (")
      .replaceAll(",(\\d)", ", $1")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(";", "; ")
      .replaceAll("; if", ";if")
      .replaceAll("==", " == ")
      .replaceAll("\\+", " + ")
      .replaceAll(">(\\d)", " > $1")
      .replaceAll("=(\\d)", "= $1")
      .replaceAll("<", " < ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("(\\d)=", "$1 = ")
      .replaceAll(",params", ", params")
      .replaceAll("GeoPoint", " GeoPoint")
      .replaceAll("lat,arg", "lat, arg")
      .replaceAll("false:", "false : ")
      .replaceAll("DateTimeFormatter", " DateTimeFormatter")
  }

  it should "handle nested without criteria" in {
    val select: ElasticSearchRequest =
      SelectStatement(nestedWithoutCriteria)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "bool": {
        |            "filter": [
        |              {
        |                "script": {
        |                  "script": {
        |                    "lang": "painless",
        |                    "source": "def param1 = (doc['lastUpdated'].size() == 0 ? null : doc['lastUpdated'].value.toLocalDate()); def param2 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')).toLocalDate(); param1 == null ? false : (param1.isBefore(param2))",
        |                    "params": {
        |                      "__now__": 1767139200000
        |                    }
        |                  }
        |                }
        |              }
        |            ]
        |          }
        |        },
        |        {
        |          "nested": {
        |            "path": "comments",
        |            "query": {
        |              "nested": {
        |                "path": "comments.replies",
        |                "query": {
        |                  "match_all": {}
        |                },
        |                "inner_hits": {
        |                  "name": "matched_replies",
        |                  "from": 0,
        |                  "size": 5,
        |                  "docvalue_fields": [
        |                    "reply_author",
        |                    "reply_text"
        |                  ]
        |                }
        |              }
        |            },
        |            "inner_hits": {
        |              "name": "matched_comments",
        |              "from": 0,
        |              "size": 5,
        |              "docvalue_fields": [
        |                "author",
        |                "comments"
        |              ]
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "from": 0,
        |  "size": 5,
        |  "_source": true
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
      .replaceAll("defp", "def p")
      .replaceAll("defa", "def a")
      .replaceAll("defleft", "def left")
      .replaceAll("false:", "false : ")
      .replaceAll("defe", "def e")
      .replaceAll("defl", "def l")
      .replaceAll("def_", "def _")
      .replaceAll("=_", " = _")
      .replaceAll(",_", ", _")
      .replaceAll(",\\(", ", (")
      .replaceAll("if\\(", "if (")
      .replaceAll(">=", " >= ")
      .replaceAll("=\\(", " = (")
      .replaceAll(":\\(", " : (")
      .replaceAll(",(\\d)", ", $1")
      .replaceAll("\\?", " ? ")
      .replaceAll(":null", " : null")
      .replaceAll("null:", "null : ")
      .replaceAll("return", " return ")
      .replaceAll(";", "; ")
      .replaceAll("; if", ";if")
      .replaceAll("==", " == ")
      .replaceAll("\\+", " + ")
      .replaceAll(">(\\d)", " > $1")
      .replaceAll("=(\\d)", "= $1")
      .replaceAll("<", " < ")
      .replaceAll("!=", " != ")
      .replaceAll("&&", " && ")
      .replaceAll("\\|\\|", " || ")
      .replaceAll("(\\d)=", "$1 = ")
      .replaceAll(",params", ", params")
      .replaceAll("GeoPoint", " GeoPoint")
      .replaceAll("lat,arg", "lat, arg")
      .replaceAll("false:", "false : ")
      .replaceAll("DateTimeFormatter", " DateTimeFormatter")
      .replaceAll(",ZoneId.of", ", ZoneId.of")
  }

  it should "determine the aggregation context" in {
    val select: ElasticSearchRequest =
      SelectStatement(determinationOfTheAggregationContext)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |    "query": {
        |        "match_all": {}
        |    },
        |    "size": 0,
        |    "_source": false,
        |    "aggs": {
        |        "avg_popularity": {
        |            "avg": {
        |                "field": "popularity"
        |            }
        |        },
        |        "comments": {
        |            "nested": {
        |                "path": "comments"
        |            },
        |            "aggs": {
        |                "avg_comment_likes": {
        |                    "avg": {
        |                        "field": "comments.likes"
        |                    }
        |                }
        |            }
        |        }
        |    }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "handle aggregation with nested of nested context" in {
    val select: ElasticSearchRequest =
      SelectStatement(aggregationWithNestedOfNestedContext)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "comments": {
        |      "nested": {
        |        "path": "comments"
        |      },
        |      "aggs": {
        |        "replies": {
        |          "nested": {
        |            "path": "comments.replies"
        |          },
        |          "aggs": {
        |            "avg_reply_likes": {
        |              "avg": {
        |                "field": "comments.replies.likes"
        |              }
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "handle where filters according to scope" in {
    val select: ElasticSearchRequest =
      SelectStatement(whereFiltersAccordingToScope)
    val query = select.query
    println(query)
    query shouldBe
    """{
        |  "query": {
        |    "bool": {
        |      "filter": [
        |        {
        |          "term": {
        |            "status": {
        |              "value": "active"
        |            }
        |          }
        |        },
        |        {
        |          "nested": {
        |            "path": "comments",
        |            "query": {
        |              "term": {
        |                "comments.sentiment": {
        |                  "value": "positive"
        |                }
        |              }
        |            },
        |            "inner_hits": {
        |              "name": "comments"
        |            }
        |          }
        |        }
        |      ]
        |    }
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "comments": {
        |      "nested": {
        |        "path": "comments"
        |      },
        |      "aggs": {
        |        "filtered_comments": {
        |          "filter": {
        |            "bool": {
        |              "filter": [
        |                {
        |                  "term": {
        |                    "comments.sentiment": {
        |                      "value": "positive"
        |                    }
        |                  }
        |                }
        |              ]
        |            }
        |          },
        |          "aggs": {
        |            "nb_comments": {
        |              "value_count": {
        |                "field": "comments.id"
        |              }
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  // === Issue #50: HAVING COUNT(*) without alias ===

  it should "handle HAVING COUNT(*) without alias (issue #50)" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT Country, City, COUNT(*)
          |FROM Customers
          |GROUP BY Country, City
          |HAVING COUNT(*) > 1
          |ORDER BY COUNT(*) DESC""".stripMargin
      )
    val query = select.query
    query shouldBe
    NullGroupPins.withNullGuard(
      """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "Country": {
        |      "terms": {
        |        "field": "Country",
        |        "size": 65536,
        |        "min_doc_count": 1
        |      },
        |      "aggs": {
        |        "City": {
        |          "terms": {
        |            "field": "City",
        |            "size": 65536,
        |            "min_doc_count": 1,
        |            "order": {
        |              "__c3": "desc"
        |            }
        |          },
        |          "aggs": {
        |            "__c3": {
        |              "value_count": {
        |                "field": "_index"
        |              }
        |            },
        |            "having_filter": {
        |              "bucket_selector": {
        |                "buckets_path": {
        |                  "__c3": "__c3"
        |                },
        |                "script": {
        |                  "source": "(params.__c3 == null ? false : (params.__c3 > 1))"
        |                }
        |              }
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s+", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
        .replaceAll("==", " == ")
        .replaceAll("&&", " && ")
        .replaceAll(">", " > ")
        .replaceAll("\\?false:", " ? false : "),
      Seq("Country" -> "Country", "City" -> "City")
    )
  }

  it should "handle HAVING COUNT(*) without alias combined with aliased aggregation" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT Country, COUNT(*), AVG(age) AS avg_age
          |FROM Customers
          |GROUP BY Country
          |HAVING COUNT(*) >= 1 AND AVG(age) > 25""".stripMargin
      )
    val query = select.query
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "Country": {
        |      "terms": {
        |        "field": "Country",
        |        "size": 65536,
        |        "min_doc_count": 1
        |      },
        |      "aggs": {
        |        "__c2": {
        |          "value_count": {
        |            "field": "_index"
        |          }
        |        },
        |        "avg_age": {
        |          "avg": {
        |            "field": "age"
        |          }
        |        },
        |        "having_filter": {
        |          "bucket_selector": {
        |            "buckets_path": {
        |              "__c2": "__c2",
        |              "avg_age": "avg_age"
        |            },
        |            "script": {
        |              "source": "(params.__c2 == null ? false : (params.__c2 >= 1)) && (((def) (params.avg_age == null || Double.isNaN(params.avg_age) || Double.isInfinite(params.avg_age) ? null : params.avg_age)) == null ? false : (((def) (params.avg_age == null || Double.isNaN(params.avg_age) || Double.isInfinite(params.avg_age) ? null : params.avg_age)) > 25))"
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s+", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
        .replaceAll("==", " == ")
        .replaceAll("&&", " && ")
        .replaceAll(">=", " >= ")
        .replaceAll("(?<!>)>(?!=)", " > ")
        .replaceAll("\\?false:", " ? false : ")
        .replace(
          "((def)(params.avg_age == null||Double.isNaN(params.avg_age)||Double.isInfinite(params.avg_age)?null:params.avg_age))",
          "((def) (params.avg_age == null || Double.isNaN(params.avg_age) || Double.isInfinite(params.avg_age) ? null : params.avg_age))"
        ),
      "Country",
      "Country"
    )
  }

  it should "handle HAVING COUNT(*) only in HAVING clause not in SELECT" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT Country, SUM(age) AS total
          |FROM Customers
          |GROUP BY Country
          |HAVING COUNT(*) > 1""".stripMargin
      )
    val query = select.query
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "Country": {
        |      "terms": {
        |        "field": "Country",
        |        "size": 65536,
        |        "min_doc_count": 1
        |      },
        |      "aggs": {
        |        "total": {
        |          "sum": {
        |            "field": "age"
        |          }
        |        },
        |        "count_all": {
        |          "value_count": {
        |            "field": "_index"
        |          }
        |        },
        |        "having_filter": {
        |          "bucket_selector": {
        |            "buckets_path": {
        |              "count_all": "count_all"
        |            },
        |            "script": {
        |              "source": "(params.count_all == null ? false : (params.count_all > 1))"
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s+", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
        .replaceAll("==", " == ")
        .replaceAll("&&", " && ")
        .replaceAll(">", " > ")
        .replaceAll("\\?false:", " ? false : "),
      "Country",
      "Country"
    )
  }

  // === Issue #52: ORDER BY on aggregation alias ===

  it should "handle ORDER BY on aggregation alias (issue #52)" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT Country, SUM(age) AS "Total Age", COUNT(*) AS "Orders"
          |FROM Customers
          |GROUP BY Country
          |ORDER BY "Total Age" DESC
          |LIMIT 10""".stripMargin
      )
    val query = select.query
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "Country": {
        |      "terms": {
        |        "field": "Country",
        |        "size": 10,
        |        "min_doc_count": 1,
        |        "order": {
        |          "Total Age": "desc"
        |        }
        |      },
        |      "aggs": {
        |        "Total Age": {
        |          "sum": {
        |            "field": "age"
        |          }
        |        },
        |        "Orders": {
        |          "value_count": {
        |            "field": "_index"
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("(?m)^\\s+", "")
        .replaceAll("\\n", "")
        .replaceAll(":\\s+", ":")
        .replaceAll(",\\s+", ","),
      "Country",
      "Country"
    )
  }

  it should "handle ORDER BY on aggregation not in SELECT (issue #52)" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT Country
          |FROM Customers
          |GROUP BY Country
          |ORDER BY COUNT(*) DESC""".stripMargin
      )
    val query = select.query
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "Country": {
        |      "terms": {
        |        "field": "Country",
        |        "size": 65536,
        |        "min_doc_count": 1,
        |        "order": {
        |          "count_all": "desc"
        |        }
        |      },
        |      "aggs": {
        |        "count_all": {
        |          "value_count": {
        |            "field": "_index"
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s+", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\""),
      "Country",
      "Country"
    )
  }

  it should "handle HAVING COUNT(DISTINCT *) without alias" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT Country, COUNT(DISTINCT *)
          |FROM Customers
          |GROUP BY Country
          |HAVING COUNT(DISTINCT *) > 1""".stripMargin
      )
    val query = select.query
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "Country": {
        |      "terms": {
        |        "field": "Country",
        |        "size": 65536,
        |        "min_doc_count": 1
        |      },
        |      "aggs": {
        |        "__c2": {
        |          "value_count": {
        |            "field": "_index"
        |          }
        |        },
        |        "having_filter": {
        |          "bucket_selector": {
        |            "buckets_path": {
        |              "__c2": "__c2"
        |            },
        |            "script": {
        |              "source": "(params.__c2 == null ? false : (params.__c2 > 1))"
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s+", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
        .replaceAll("==", " == ")
        .replaceAll("&&", " && ")
        .replaceAll(">", " > ")
        .replaceAll("\\?false:", " ? false : "),
      "Country",
      "Country"
    )
  }

  it should "handle HAVING COUNT(DISTINCT *) only in HAVING clause not in SELECT" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT Country, SUM(age) AS total
          |FROM Customers
          |GROUP BY Country
          |HAVING COUNT(DISTINCT *) > 1""".stripMargin
      )
    val query = select.query
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": {
        |    "match_all": {}
        |  },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "Country": {
        |      "terms": {
        |        "field": "Country",
        |        "size": 65536,
        |        "min_doc_count": 1
        |      },
        |      "aggs": {
        |        "total": {
        |          "sum": {
        |            "field": "age"
        |          }
        |        },
        |        "count_distinct_all": {
        |          "value_count": {
        |            "field": "_index"
        |          }
        |        },
        |        "having_filter": {
        |          "bucket_selector": {
        |            "buckets_path": {
        |              "count_distinct_all": "count_distinct_all"
        |            },
        |            "script": {
        |              "source": "(params.count_distinct_all == null ? false : (params.count_distinct_all > 1))"
        |            }
        |          }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s+", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
        .replaceAll("==", " == ")
        .replaceAll("&&", " && ")
        .replaceAll(">", " > ")
        .replaceAll("\\?false:", " ? false : "),
      "Country",
      "Country"
    )
  }

  it should "count documents for COUNT(DISTINCT *) and COUNT(DISTINCT _id), exactly as for COUNT(*)" in {
    // 🔴 Both were the `cardinality` of `_index`: the number of distinct INDICES, so every group
    // answered 1. The number of distinct documents IS the number of documents, and an `_id` is
    // unique within its index: each shape must emit exactly what COUNT(*) emits -- per group, over
    // the whole table and per window partition.
    Seq(
      "SELECT Country, %s AS n FROM Customers GROUP BY Country",
      "SELECT %s AS n FROM Customers",
      "SELECT Country, %s OVER (PARTITION BY Country) AS n FROM Customers"
    ).foreach { shape =>
      val star: ElasticSearchRequest = SelectStatement(shape.format("COUNT(*)"))
      Seq("COUNT(DISTINCT *)", "COUNT(DISTINCT _id)").foreach { count =>
        val distinct: ElasticSearchRequest = SelectStatement(shape.format(count))
        withClue(s"[${shape.format(count)}] ") {
          distinct.query should include(""""n":{"value_count":{"field":"_index"}}""")
          distinct.query should not include "cardinality"
          distinct.query shouldBe star.query
        }
      }
    }
  }

  it should "keep COUNT(DISTINCT _type) the cardinality of _index" in {
    // The number of mapping types is 1: COUNT(DISTINCT _type) is not a count of documents. Each
    // request is pinned to the bytes emitted before COUNT(DISTINCT _id) became one.
    // TF-2c: the per-Country requests carry the NULL group of their level, a partition's too
    val perCountry = NullGroupPins.withNullGroup(
      """{"query":{"match_all":{}},"size":0,"_source":false,"aggs":{"Country":{"terms":""" +
      """{"field":"Country","size":65536,"min_doc_count":1},""" +
      """"aggs":{"n":{"cardinality":{"field":"_index"}}}}}}""",
      "Country",
      "Country"
    )
    Seq(
      "SELECT Country, COUNT(DISTINCT _type) AS n FROM Customers GROUP BY Country" -> perCountry,
      "SELECT COUNT(DISTINCT _type) AS n FROM Customers" ->
      """{"query":{"match_all":{}},"size":0,"_source":false,"aggs":{"n":{"cardinality":{"field":"_index"}}}}""",
      "SELECT Country, COUNT(DISTINCT _type) OVER (PARTITION BY Country) AS n FROM Customers" ->
      perCountry
    ).foreach { case (sql, expected) =>
      val request: ElasticSearchRequest = SelectStatement(sql)
      withClue(s"[$sql] ") {
        request.query shouldBe expected
      }
    }
  }

  // === Story 14.1: NULLS FIRST / NULLS LAST on ORDER BY ===

  it should "emit sort with missing=_last for ORDER BY ... DESC NULLS LAST" in {
    val select: ElasticSearchRequest =
      SelectStatement("SELECT identifier FROM Table ORDER BY identifier DESC NULLS LAST")
    val query = select.query
    query should include("\"missing\":\"_last\"")
    query should include("\"order\":\"desc\"")
  }

  it should "emit sort with missing=_first for ORDER BY ... ASC NULLS FIRST" in {
    val select: ElasticSearchRequest =
      SelectStatement("SELECT identifier FROM Table ORDER BY identifier ASC NULLS FIRST")
    val query = select.query
    query should include("\"missing\":\"_first\"")
    query should include("\"order\":\"asc\"")
  }

  it should "emit per-field null ordering for multi-column ORDER BY" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        "SELECT identifier FROM Table ORDER BY a DESC NULLS LAST, b ASC NULLS FIRST"
      )
    val query = select.query
    // Bind each missing value to its own sort field so a swapped mapping
    // (e.g. NullsFirst -> _last) cannot pass: the missing key must live inside
    // the same JSON object as the field it belongs to.
    query should include regex """"a":\{[^}]*"missing":"_last""""
    query should include regex """"b":\{[^}]*"missing":"_first""""
  }

  it should "omit the missing field when no null ordering specified" in {
    val select: ElasticSearchRequest =
      SelectStatement("SELECT identifier FROM Table ORDER BY identifier DESC")
    val query = select.query
    query should not include "\"missing\""
  }

  // === Story 14.4: STDDEV / VARIANCE family — extended_stats translation ===

  it should "translate STDDEV(salary) GROUP BY department to extended_stats" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT department, STDDEV(salary) AS sd
          |FROM emp
          |GROUP BY department""".stripMargin
      )
    val query = select.query
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": { "match_all": {} },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "department": {
        |      "terms": { "field": "department", "size": 65536, "min_doc_count": 1 },
        |      "aggs": {
        |        "sd": { "extended_stats": { "field": "salary" } }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s+", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\""),
      "department",
      "department"
    )
  }

  it should "translate STDDEV_SAMP(salary) to extended_stats (alias of STDDEV)" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT department, STDDEV_SAMP(salary) AS sd
          |FROM emp
          |GROUP BY department""".stripMargin
      )
    val query = select.query
    query should include("\"extended_stats\":{\"field\":\"salary\"}")
    query should include("\"sd\":{")
  }

  it should "translate STDDEV_POP(salary) to extended_stats" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT department, STDDEV_POP(salary) AS sdp
          |FROM emp
          |GROUP BY department""".stripMargin
      )
    val query = select.query
    query should include("\"extended_stats\":{\"field\":\"salary\"}")
    query should include("\"sdp\":{")
  }

  it should "translate VARIANCE(salary) GROUP BY department to extended_stats" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT department, VARIANCE(salary) AS v
          |FROM emp
          |GROUP BY department""".stripMargin
      )
    val query = select.query
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": { "match_all": {} },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "department": {
        |      "terms": { "field": "department", "size": 65536, "min_doc_count": 1 },
        |      "aggs": {
        |        "v": { "extended_stats": { "field": "salary" } }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s+", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\""),
      "department",
      "department"
    )
  }

  it should "translate VAR_SAMP(salary) to extended_stats (alias of VARIANCE)" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT department, VAR_SAMP(salary) AS v
          |FROM emp
          |GROUP BY department""".stripMargin
      )
    val query = select.query
    query should include("\"extended_stats\":{\"field\":\"salary\"}")
    query should include("\"v\":{")
  }

  it should "translate VAR_POP(salary) to extended_stats" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT department, VAR_POP(salary) AS vp
          |FROM emp
          |GROUP BY department""".stripMargin
      )
    val query = select.query
    query should include("\"extended_stats\":{\"field\":\"salary\"}")
    query should include("\"vp\":{")
  }

  it should "translate VARIANCE(salary) OVER (PARTITION BY department) to extended_stats" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT name, salary, VARIANCE(salary) OVER (PARTITION BY department) AS v
          |FROM emp""".stripMargin
      )
    val query = select.query
    // PARTITION BY department => a `department` terms bucket; the windowed
    // VARIANCE lives as an `extended_stats` sub-aggregation against `salary`.
    query should include("\"terms\":{\"field\":\"department\"")
    query should include("\"extended_stats\":{\"field\":\"salary\"}")
  }

  // === Story 14.5: PERCENTILE_CONT / PERCENTILE_DISC — percentiles translation ===

  it should "translate PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY salary) GROUP BY department" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT department, PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY salary) AS p99
          |FROM emp
          |GROUP BY department""".stripMargin
      )
    val query = select.query
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": { "match_all": {} },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "department": {
        |      "terms": { "field": "department", "size": 65536, "min_doc_count": 1 },
        |      "aggs": {
        |        "p99": { "percentiles": { "field": "salary", "percents": [99.0] } }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s+", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\""),
      "department",
      "department"
    )
  }

  it should "translate the PERCENTILE_CONT(salary, 0.95) shorthand to percentiles" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT department, PERCENTILE_CONT(salary, 0.95) AS p95
          |FROM emp
          |GROUP BY department""".stripMargin
      )
    val query = select.query
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": { "match_all": {} },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "department": {
        |      "terms": { "field": "department", "size": 65536, "min_doc_count": 1 },
        |      "aggs": {
        |        "p95": { "percentiles": { "field": "salary", "percents": [95.0] } }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s+", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\""),
      "department",
      "department"
    )
  }

  it should "translate PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY salary) to percentiles" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        "SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY salary) AS median FROM emp"
      )
    select.query shouldBe
    """{
        |  "query": { "match_all": {} },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "median": { "percentiles": { "field": "salary", "percents": [50.0] } }
        |  }
        |}""".stripMargin
      .replaceAll("\\s+", "")
      .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
      .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
      .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\"")
  }

  it should "translate PERCENTILE_CONT(0.9) OVER (PARTITION BY department ORDER BY salary)" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT name, PERCENTILE_CONT(0.9) OVER (PARTITION BY department ORDER BY salary) AS p90
          |FROM emp""".stripMargin
      )
    val query = select.query
    // PARTITION BY department => a `department` terms bucket; the windowed
    // percentile lives as a `percentiles` sub-aggregation against `salary`.
    query should include("\"terms\":{\"field\":\"department\"")
    query should include("\"percentiles\":{\"field\":\"salary\",\"percents\":[90.0]}")
  }

  it should "coalesce multiple PERCENTILE_CONT on the same column into one percentiles agg" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        """SELECT department,
          |       PERCENTILE_CONT(0.5)  WITHIN GROUP (ORDER BY salary) AS p50,
          |       PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY salary) AS p95,
          |       PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY salary) AS p99
          |FROM emp
          |GROUP BY department""".stripMargin
      )
    val query = select.query
    // The three calls collapse to ONE `percentiles` agg (owned by p50) with the
    // merged percents; p95 / p99 read from p50's `values` at extraction time and
    // are returned under their own aliases.
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": { "match_all": {} },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "department": {
        |      "terms": { "field": "department", "size": 65536, "min_doc_count": 1 },
        |      "aggs": {
        |        "p50": { "percentiles": { "field": "salary", "percents": [50.0, 95.0, 99.0] } }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s+", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\""),
      "department",
      "department"
    )
    // ONE per copy of the level's sub-aggregations: the level's, and its NULL group's (TF-2c)
    "\"percentiles\"".r.findAllIn(query).length shouldBe 2
  }

  // ── #252 / story 21.1 — quoted identifiers must not reach Elasticsearch ─────────────────────
  // The AST records that a name was written quoted, and `Identifier.sql` re-emits the delimiter.
  // Nothing on the ES path may: a field name, a term key, an aggregation field, a sort key, a
  // `_source.includes` entry and a Painless `doc[...]` access are all the BARE name.
  //
  // Asserting that the quoted spellings PARSE would certify nothing — the bit is invisible until
  // the query is emitted, so this asserts the emitted JSON is byte-identical to the unquoted
  // spelling's.

  "a quoted identifier" should "emit exactly the query the unquoted spelling emits" in {
    val bare: ElasticSearchRequest =
      SelectStatement("SELECT category FROM bi_events WHERE category = 'a'")
    val backtick: ElasticSearchRequest =
      SelectStatement("SELECT `category` FROM bi_events WHERE `category` = 'a'")
    val ansi: ElasticSearchRequest =
      SelectStatement("SELECT \"category\" FROM bi_events WHERE \"category\" = 'a'")
    backtick.query shouldBe bare.query
    ansi.query shouldBe bare.query
    bare.query should not include "`"
    bare.query should include("\"category\"")
  }

  it should "emit a bare field for a quoted GROUP BY, ORDER BY and alias" in {
    val grouped: ElasticSearchRequest =
      SelectStatement("SELECT `category`, COUNT(id) AS `n` FROM bi_events GROUP BY `category`")
    grouped.query should include("\"terms\":{\"field\":\"category\"")
    grouped.query should include("\"n\":{")

    val sorted: ElasticSearchRequest =
      SelectStatement("SELECT id FROM bi_events ORDER BY `event_ts` DESC")
    sorted.query should include("\"sort\":[{\"event_ts\":{\"order\":\"desc\"}}]")

    val scripted: ElasticSearchRequest =
      SelectStatement("SELECT UPPER(`category`) AS u FROM bi_events")
    scripted.query should include("doc['category']")
  }

  // Story 21.1 AD-13: a double-quoted operand inside an aggregate used to be a STRING, so this
  // emitted a script over the constant 'amount' rather than an aggregation over the field. Pinning
  // the emitted JSON is the only assertion that can tell those two apart.
  it should "aggregate the FIELD named by a double-quoted operand, not a string constant" in {
    val ansi: ElasticSearchRequest = SelectStatement("SELECT MAX(\"amount\") AS m FROM bi_events")
    val backtick: ElasticSearchRequest = SelectStatement("SELECT MAX(`amount`) AS m FROM bi_events")
    ansi.query should include("\"max\":{\"field\":\"amount\"}")
    backtick.query shouldBe ansi.query
  }

  // ---- issue #253: an aggregate-free GROUP BY is a terms aggregation, not a document query ----

  it should "translate an aggregate-free GROUP BY into a terms aggregation (issue #253)" in {
    val select: ElasticSearchRequest =
      SelectStatement("SELECT category FROM Table GROUP BY category")
    val query = select.query
    println(query)
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": { "match_all": {} },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "category": {
        |      "terms": { "field": "category", "size": 65536, "min_doc_count": 1 }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\""),
      "category",
      "category"
    )
  }

  it should "size an aggregate-free GROUP BY from an explicit LIMIT" in {
    val select: ElasticSearchRequest =
      SelectStatement("SELECT category FROM Table GROUP BY category LIMIT 5")
    // the TERMS size is the LIMIT (a bucket count); the request itself stays "size":0
    select.query should include(""""size":5""")
    select.query should include(""""size":0""")
  }

  it should "nest one terms level per column for a multi-column aggregate-free GROUP BY" in {
    val select: ElasticSearchRequest =
      SelectStatement("SELECT country, category FROM Table GROUP BY country, category")
    val query = select.query
    println(query)
    query shouldBe
    NullGroupPins.withNullGuard(
      """{
        |  "query": { "match_all": {} },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "country": {
        |      "terms": { "field": "country", "size": 65536, "min_doc_count": 1 },
        |      "aggs": {
        |        "category": {
        |          "terms": { "field": "category", "size": 65536, "min_doc_count": 1 }
        |        }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\""),
      Seq("country" -> "country", "category" -> "category")
    )
  }

  it should "order an aggregate-free GROUP BY by the bucket key, not by a document sort" in {
    // The document `sortBy` is gated on `aggregates.isEmpty && buckets.isEmpty`, so a
    // bucket-bearing statement must produce a terms `order` and NO top-level "sort".
    val select: ElasticSearchRequest =
      SelectStatement("SELECT category FROM Table GROUP BY category ORDER BY category DESC")
    val query = select.query
    println(query)
    query should include(""""order":{"_key":"desc"}""")
    query should not include """"sort":"""
  }

  it should "emit no bucket_selector for a HAVING with no aggregate over an aggregate-free GROUP BY" in {
    // `metricSelectorForBucket` finds nothing to filter at this level (`selectorScript` is `None`),
    // so the HAVING becomes a terms exclude and no bucket_selector is produced.
    val select: ElasticSearchRequest =
      SelectStatement("SELECT category FROM Table GROUP BY category HAVING category <> 'x'")
    val query = select.query
    println(query)
    query should not include "bucket_selector"
    query should include("exclude")
  }

  it should "resolve a GROUP BY select-alias to the aliased FIELD in the emitted terms (FOLD-IN 2)" in {
    // Pre-fix this emitted terms { field: "pays" } on a NON-EXISTENT field, which Elasticsearch
    // answers with zero buckets and HTTP 200. The aggregation is NAMED after the alias and reads
    // the aliased COLUMN.
    val select: ElasticSearchRequest =
      SelectStatement("SELECT country AS pays FROM Table GROUP BY pays")
    val query = select.query
    println(query)
    query should include(""""pays":{"terms":{"field":"country"""")
    query should not include """"field":"pays""""
    // and it is byte-identical to the explicit spelling apart from nothing at all
    val explicit: ElasticSearchRequest =
      SelectStatement("SELECT country AS pays FROM Table GROUP BY country")
    query shouldBe explicit.query
  }

  it should "resolve an ordinal GROUP BY / ORDER BY into the terms field and order" in {
    // `ORDER BY <n>` used to be a Painless sort over a constant (row path) or an unmatched
    // bucket-order key (GROUP BY path) — silently dropped either way. Pinning the emitted JSON is
    // the only assertion that can see the difference.
    val select: ElasticSearchRequest =
      SelectStatement("SELECT category FROM Table GROUP BY 1 ORDER BY 1 ASC LIMIT 3")
    val query = select.query
    println(query)
    query shouldBe
    NullGroupPins.withNullGroup(
      """{
        |  "query": { "match_all": {} },
        |  "size": 0,
        |  "_source": false,
        |  "aggs": {
        |    "category": {
        |      "terms": {
        |        "field": "category",
        |        "size": 3,
        |        "min_doc_count": 1,
        |        "order": { "_key": "asc" }
        |      }
        |    }
        |  }
        |}""".stripMargin
        .replaceAll("\\s", "")
        .replace("NANO_OF_SECOND,0,9,true", "NANO_OF_SECOND, 0, 9, true")
        .replace(",newDateTimeFormatterBuilder", ", new DateTimeFormatterBuilder")
        .replace("\\\"/\\\",\\\"-\\\"", "\\\"/\\\", \\\"-\\\""),
      "category",
      "category"
    )
  }

  it should "order buckets by the METRIC when the ordinal names an aggregate" in {
    val select: ElasticSearchRequest =
      SelectStatement("SELECT category, COUNT(*) AS c FROM Table GROUP BY 1 ORDER BY 2 DESC")
    val query = select.query
    println(query)
    query should include(""""order":{"c":"desc"}""")
  }

  it should "script a bucket over a row-invariant literal, which has no field to name" in {
    // FOLD-IN 1's corpus shape: `GROUP BY 2` names `2 AS COL2`, so the bucket identifier has an
    // EMPTY name. Without `Bucket.shouldBeScripted` covering the literal, the emitted terms carried
    // neither `field` nor `script` — which Elasticsearch rejects outright. A scripted terms over a
    // constant is one bucket, which is what `GROUP BY <constant>` means.
    val select: ElasticSearchRequest =
      SelectStatement("SELECT SUM(1) AS COL, 2 AS COL2 FROM Table GROUP BY 2")
    val query = select.query
    println(query)
    query should include(
      """"COL2":{"terms":{"size":65536,"script":{"lang":"painless","source":"2"}"""
    )
  }

  // ---- issue #253 review round: the alias/bucket key desync, pinned on the EMITTED query ----
  //
  // Every one of these was a REGRESSION against main introduced by the alias resolution, and none
  // of them is visible to a parse-level assertion: the statement parses either way, and only the
  // generated JSON shows the `order` / `exclude` / `script` that went missing.

  it should "keep the terms order when ORDER BY names the grouped column by its SELECT ALIAS" in {
    // Regression: `sorts` was keyed by the alias (`cat`) while `buildBuckets` looked the direction
    // up under the resolved column (`category`), so the `order` was silently DROPPED -- and with a
    // LIMIT that is a DIFFERENT SET of groups, returned with HTTP 200.
    val select: ElasticSearchRequest =
      SelectStatement("SELECT category AS cat FROM Table GROUP BY cat ORDER BY cat ASC LIMIT 3")
    val query = select.query
    println(query)
    query should include(""""field":"category"""")
    query should include(""""order":{"_key":"asc"}""")
  }

  it should "keep the terms order for the aggregate-bearing twin" in {
    val select: ElasticSearchRequest =
      SelectStatement(
        "SELECT category AS cat, COUNT(*) AS n FROM Table GROUP BY cat ORDER BY cat ASC LIMIT 3"
      )
    select.query should include(""""order":{"_key":"asc"}""")
  }

  it should "keep the terms exclude when HAVING names the grouped column by its SELECT ALIAS" in {
    // Regression: the bucket `Identifier.update` attaches is matched against the real one by
    // DISPLAY NAME, and the copy in `bucketNames` was named `category` while the real bucket was
    // named `cat`, so `Expression.includes` stopped matching and the user's filter vanished.
    val select: ElasticSearchRequest =
      SelectStatement("SELECT category AS cat FROM Table GROUP BY cat HAVING cat <> 'x'")
    val query = select.query
    println(query)
    query should include(""""field":"category"""")
    query should include(""""exclude":["x"]""")
  }

  it should "resolve an ordinal GROUP BY that an aliased ORDER BY or HAVING then names" in {
    // Both were a loud `Left` on main and must not become accepted-and-silently-unordered /
    // accepted-and-silently-unfiltered.
    val ordered: ElasticSearchRequest =
      SelectStatement("SELECT category AS cat FROM Table GROUP BY 1 ORDER BY cat ASC")
    ordered.query should include(""""order":{"_key":"asc"}""")

    val filtered: ElasticSearchRequest =
      SelectStatement("SELECT category AS cat FROM Table GROUP BY 1 HAVING cat <> 'x'")
    filtered.query should include(""""exclude":["x"]""")
  }

  it should "script EVERY bucket that has no field name, not only the constant ones" in {
    // An Elasticsearch `terms` aggregation must specify a `field` or a `script`. A bucket resolved
    // onto a nameless identifier has no field to give, and `Value` inherits
    // `shouldBeScripted = false`, so scoping the rule to row-INVARIANT literals left a fieldless,
    // scriptless `terms` for every other nameless Value -- an ES 400. A JDBC `PreparedStatement`
    // parameter, aliased and grouped, is the realistic route.
    // ⚠️ NOT `? AS p`: a bucket over an unbound parameter is REJECTED (it would script
    // `params.paramValue`, which nothing binds, so Elasticsearch would answer zero groups with
    // HTTP 200). The scripting rule below is what makes every OTHER nameless bucket work.
    val random: ElasticSearchRequest = SelectStatement("SELECT RANDOM AS r FROM Table GROUP BY r")
    random.query should include(""""script":{"lang":"painless","source":"Math.random()"}""")

    val decimal: ElasticSearchRequest = SelectStatement("SELECT 2.5 AS d FROM Table GROUP BY d")
    decimal.query should include(""""script":{"lang":"painless","source":"2.5"}""")

    val arith: ElasticSearchRequest = SelectStatement("SELECT 2 + 0 AS c FROM Table GROUP BY c")
    arith.query should include(""""script":{"lang":"painless","source":"2 + 0"}""")
  }

  it should "not emit a terms aggregation that carries neither field nor script" in {
    // The invariant behind the test above, stated once over every shape that reaches a bucket.
    Seq(
      "SELECT RANDOM AS r FROM Table GROUP BY r",
      "SELECT 2.5 AS d FROM Table GROUP BY d",
      "SELECT 2 + 0 AS c FROM Table GROUP BY c",
      "SELECT 2 AS n FROM Table GROUP BY n",
      "SELECT 'x' AS lbl FROM Table GROUP BY lbl",
      "SELECT SUM(1) AS COL, 2 AS COL2 FROM Table GROUP BY 2",
      "SELECT UPPER(country) AS u FROM Table GROUP BY u"
    ).foreach { sql =>
      val q: ElasticSearchRequest = SelectStatement(sql)
      // Scoped INSIDE the `terms` object: asserting over the whole query lets an unrelated
      // `script_fields` block satisfy it while the aggregation itself carries neither.
      val terms = q.query.split("\"terms\":\\{").drop(1).map(_.takeWhile(_ != '}'))
      withClue(s"[$sql] ${q.query}: ") {
        terms should not be empty
        terms.foreach(t =>
          withClue(s"terms{$t}: ") {
            t.contains("\"field\"") || t.contains("\"script\"") shouldBe true
          }
        )
      }
    }
  }

  // SCHEMA-5 D16 (R-54) -- a quoted number beside a whole-declared BARE column: the query sends the
  // whole number the one comparison rule rounds it to, half away from zero (DuckDB 1.5.5 T0-5:
  // `'1.5'::INTEGER` = 2, `'1e2'` = 100), on every DSL arm, so Elasticsearch compares what the type
  // rule and every script compare; a whole-number text keeps its bytes, a DOUBLE column and a text
  // that spells no number keep the literal (RUN: ComputedProjectionSpec, "a quoted number")
  it should "send a quoted number beside a whole-declared bare column as the integer it rounds to" in {
    import app.softnetwork.elastic.sql.`type`.SQLTypes
    import app.softnetwork.elastic.sql.schema.{Column, Table => SchemaTable}
    val schema = SchemaTable(
      "t",
      columns = List(
        Column("g", SQLTypes.Keyword),
        Column("n", SQLTypes.Int),
        Column("x", SQLTypes.Double)
      )
    )
    val json = new com.fasterxml.jackson.databind.ObjectMapper()
    def filterOf(where: String): String =
      SelectStatement(s"SELECT g FROM t WHERE $where").statement match {
        case Some(s: SingleSearch) =>
          val request: ElasticSearchRequest = s.update(Some(schema))
          json.readTree(request.query).get("query").toString
        case other => fail(s"[$where] $other")
      }
    def term(v: String): String = s"""{"term":{"n":{"value":"$v"}}}"""
    def filter(q: String): String = s"""{"bool":{"filter":[$q]}}"""
    def not(q: String): String =
      filter(s"""{"bool":{"must_not":[$q],"filter":[{"exists":{"field":"n"}}]}}""")
    Seq(
      "n = '1.5'"                 -> filter(term("2")),
      "n = ' 2.5 '"               -> filter(term("3")),
      "n = '-0.5'"                -> filter(term("-1")),
      "n = '1.0'"                 -> filter(term("1")),
      "n = '1e3'"                 -> filter(term("1000")),
      "n <> '1.5'"                -> not(term("2")),
      "n < '1.5'"                 -> filter("""{"range":{"n":{"lt":"2"}}}"""),
      "n > '1.5'"                 -> filter("""{"range":{"n":{"gt":"2"}}}"""),
      "n >= '2.5'"                -> filter("""{"range":{"n":{"gte":"3"}}}"""),
      "n <= '-2.5'"               -> filter("""{"range":{"n":{"lte":"-3"}}}"""),
      "n IN ('1.5', '3')"         -> filter("""{"terms":{"n":["2","3"]}}"""),
      "n NOT IN ('1.5')"          -> not("""{"terms":{"n":["2"]}}"""),
      "n BETWEEN '1.5' AND '2.4'" -> filter("""{"range":{"n":{"gte":"2","lte":"2"}}}"""),
      // unchanged: a whole-number text, a text that spells no number, a DOUBLE column
      "n = '2'"   -> filter(term("2")),
      "n = 'abc'" -> filter(term("abc")),
      "x = '1.5'" -> filter("""{"term":{"x":{"value":"1.5"}}}""")
    ).foreach { case (where, expected) =>
      withClue(s"[$where] ")(filterOf(where) shouldBe expected)
    }
  }
}
