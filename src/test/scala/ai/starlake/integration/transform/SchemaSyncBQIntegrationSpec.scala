package ai.starlake.integration.transform

import ai.starlake.utils.conversion.BigQueryType
import com.google.cloud.bigquery.{Field, StandardTableDefinition, TableId}

import scala.jdk.CollectionConverters._

/** The schema sync of a BigQuery task that declares its columns updates a table whose decimal
  * columns have no type parameters, as those that a `CREATE TABLE AS SELECT` creates (#2063)
  */
class SchemaSyncBQIntegrationSpec extends BigQueryTransformIntegrationBase {

  /** The name, type and description of these fields, with those of the structs */
  private def describe(fields: Iterable[Field], prefix: String = ""): List[List[String]] =
    fields.toList.flatMap { field =>
      val name = prefix + field.getName
      List(name, BigQueryType.of(field).render, Option(field.getDescription).getOrElse("")) ::
      describe(
        Option(field.getSubFields).map(_.asScala).getOrElse(Nil),
        s"$name."
      )
    }

  private def columns(table: String): List[List[String]] =
    describe(
      bigquery
        .getTable(TableId.of(dataset, table))
        .getDefinition[StandardTableDefinition]
        .getSchema
        .getFields
        .asScala
    )

  private val attributes =
    """    - name: order_id
      |      type: string
      |      comment: Identifier of the order
      |    - name: total_amount
      |      type: decimal
      |      comment: Total amount of the order
      |    - name: payment
      |      type: struct
      |      comment: Payment of the order
      |      attributes:
      |        - name: fee
      |          type: decimal
      |          comment: Fee of the payment
      |""".stripMargin

  private def runTask(
    table: String,
    attributes: String,
    sql: String,
    writeStrategy: String = "OVERWRITE",
    args: Seq[String] = Nil
  ): Boolean =
    transform(
      table,
      s"""version: 1
         |task:
         |  name: $table
         |  writeStrategy:
         |    type: $writeStrategy
         |  attributes:
         |$attributes""".stripMargin,
      sql,
      args: _*
    )

  private val sql =
    "SELECT 'A1' AS order_id, CAST(12.5 AS NUMERIC) AS total_amount, STRUCT(CAST(0.5 AS NUMERIC) AS fee) AS payment"

  if (remote) {
    "The schema sync of a BigQuery task" should "describe the columns of a table that has a decimal column" in {
      withEnvs("SL_ROOT" -> project.pathAsString) {
        createDataset()
        val table = newTable("schema_sync")
        // The first run creates the table, the second one updates its schema
        assert(runTask(table, attributes, sql))
        columns(table).map(_.take(2)) shouldBe List(
          List("order_id", "STRING"),
          List("total_amount", "NUMERIC"),
          List("payment", "STRUCT"),
          List("payment.fee", "NUMERIC")
        )
        assert(runTask(table, attributes, sql))
        columns(table) shouldBe List(
          List("order_id", "STRING", "Identifier of the order"),
          List("total_amount", "NUMERIC", "Total amount of the order"),
          List("payment", "STRUCT", "Payment of the order"),
          List("payment.fee", "NUMERIC", "Fee of the payment")
        )
      }
    }

    it should "add the new columns, with the BigQuery type of their mapping" in {
      withEnvs("SL_ROOT" -> project.pathAsString) {
        createDataset()
        val table = newTable("schema_sync")
        assert(runTask(table, attributes, sql))
        assert(
          runTask(
            table,
            attributes +
            """    - name: discount
              |      type: numeric
              |      comment: Discount of the order
              |""".stripMargin,
            s"$sql, CAST(1.5 AS NUMERIC) AS discount"
          )
        )
        columns(table).last shouldBe List("discount", "NUMERIC", "Discount of the order")
        values(s"SELECT order_id, discount FROM `$dataset.$table`") shouldBe
        List(List(Some("A1"), Some("1.5")))
      }
    }

    it should "leave the table as it is in a dry run and in a compilation" in {
      withEnvs("SL_ROOT" -> project.pathAsString) {
        createDataset()
        val table = newTable("schema_sync")
        // An INSERT, whose dry run reads the columns of the table as they are
        assert(runTask(table, attributes, sql, "APPEND"))
        val created = columns(table)
        val declared =
          attributes +
          """    - name: discount
            |      type: numeric
            |""".stripMargin
        assert(runTask(table, declared, sql, "APPEND", List("--dry-run")))
        assert(runTask(table, declared, sql, "APPEND", List("--compile")))
        columns(table) shouldBe created
      }
    }

    it should "not add the column of an ignored attribute" in {
      withEnvs("SL_ROOT" -> project.pathAsString) {
        createDataset()
        val table = newTable("schema_sync")
        val withIgnored =
          attributes +
          """    - name: internal_note
            |      type: string
            |      ignore: true
            |""".stripMargin
        assert(runTask(table, withIgnored, sql))
        assert(runTask(table, withIgnored, sql))
        columns(table)
          .map(_.head) shouldBe List("order_id", "total_amount", "payment", "payment.fee")
      }
    }
  }
}
