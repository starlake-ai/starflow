package ai.starlake.job.transform

import ai.starlake.TestHelper
import ai.starlake.config.Settings
import ai.starlake.job.sink.bigquery.{BigQueryLoadConfig, BigQueryNativeJob}
import ai.starlake.schema.model.{AutoTaskInfo, BigQuerySink, TableAttribute, TableSync}
import ai.starlake.utils.conversion.{BigQueryType, BigQueryUtils}
import com.google.cloud.bigquery.{
  BigQuery,
  BigQueryException,
  FakeBigQuery,
  Field,
  Schema => BQSchema,
  StandardSQLTypeName,
  StandardTableDefinition,
  TableDefinition,
  ViewDefinition
}
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.logging.log4j.core.{LogEvent, LoggerContext}

import scala.collection.mutable
import scala.jdk.CollectionConverters._

/** The schema sync of a BigQuery transform that declares its columns (#2063) */
class BigQuerySchemaSyncSpec extends TestHelper {
  new WithSettings() {
    private val schemaHandler = settings.schemaHandler()

    private def taskOf(attributes: List[TableAttribute]): AutoTaskInfo =
      AutoTaskInfo(
        name = "domain.table",
        sql = Some("SELECT 1"),
        database = Some("project"),
        domain = "domain",
        table = "table",
        sink = Some(BigQuerySink(connectionRef = Some("bigquery")).toAllSinks()),
        python = None,
        attributes = attributes,
        connectionRef = Some("bigquery")
      )

    /** Synchronizes the schema of a table with the attributes of its task */
    private def sync(fake: FakeBigQuery, attributes: List[TableAttribute]): Unit = {
      val taskDesc = taskOf(attributes)
      val task = new BigQueryAutoTask(
        appId = None,
        taskDesc = taskDesc,
        commandParameters = Map.empty,
        interactive = None,
        truncate = false,
        test = false,
        logExecution = false,
        resultPageSize = 1,
        resultPageNumber = 1,
        dryRun = false,
        scheduledDate = None,
        syncSchema = false
      )(settings, settings.storageHandler(), schemaHandler) {
        override private[transform] def bqNativeJob(
          config: BigQueryLoadConfig,
          sql: String,
          jobTimeoutMs: Option[Long]
        ): BigQueryNativeJob =
          new BigQueryNativeJob(config, sql) {
            override def bigquery(alwaysCreate: Boolean, accessToken: Option[String])(implicit
              settings: Settings
            ): BigQuery = fake.service
          }
      }
      task.buildTableSchemaSQL(
        incomingSchema = taskDesc.sparkSchema(schemaHandler),
        attributes = attributes,
        tableName = task.fullTableName,
        syncStrategy = TableSync.ADD,
        createIfAbsent = false
      ) shouldBe ((Nil, true))
    }

    /** A BigQuery service with a table of this definition */
    private def service(definition: TableDefinition, update: => AnyRef = null): FakeBigQuery = {
      lazy val fake: FakeBigQuery = new FakeBigQuery({
        case "getDataset" => fake.dataset(None, Map.empty)
        case "getTable"   => fake.table(definition)
        case "update"     => Option(update).getOrElse(fake.table(definition))
      })
      fake
    }

    private def table(fields: (String, StandardSQLTypeName)*): StandardTableDefinition =
      StandardTableDefinition.of(
        BQSchema.of(fields.map { case (name, tpe) =>
          Field.newBuilder(name, tpe).setMode(Field.Mode.NULLABLE).build()
        }.asJava)
      )

    /** The name, type and description of the columns of the update of a table */
    private def updated(fake: FakeBigQuery): List[(String, String, Option[String])] =
      fake.updatedTables.toList match {
        case List(table) =>
          table
            .getDefinition[StandardTableDefinition]
            .getSchema
            .getFields
            .asScala
            .toList
            .map(f => (f.getName, BigQueryType.of(f).render, Option(f.getDescription)))
        case updates => fail(s"${updates.size} updates")
      }

    /** The warnings logged by a function */
    private def warnings(fun: => Unit): List[String] = {
      val messages = mutable.ListBuffer.empty[String]
      val root = LogManager.getContext(false).asInstanceOf[LoggerContext].getRootLogger
      val appender =
        new AbstractAppender("schema-sync", null, null, true, Property.EMPTY_ARRAY) {
          override def append(event: LogEvent): Unit =
            if (event.getLevel == Level.WARN) messages += event.getMessage.getFormattedMessage
        }
      appender.start()
      val level = root.getLevel
      root.addAppender(appender)
      root.setLevel(Level.WARN)
      try fun
      finally {
        root.removeAppender(appender)
        root.setLevel(level)
      }
      messages.toList
    }

    /** The warnings of the updates that BigQuery refused */
    private def refusals(warnings: List[String]): List[String] =
      warnings.filter(_.contains("is not updated"))

    private val ordersTable =
      table("order_id" -> StandardSQLTypeName.STRING, "total_amount" -> StandardSQLTypeName.NUMERIC)

    private val orders = List(
      TableAttribute("order_id", "string", comment = Some("Identifier of the order")),
      TableAttribute("total_amount", "decimal", comment = Some("Total amount of the order"))
    )

    "The schema sync of a BigQuery transform" should "describe the columns of a table whose decimals have no parameters" in {
      val fake = service(ordersTable)
      sync(fake, orders)
      updated(fake) shouldBe List(
        ("order_id", "STRING", Some("Identifier of the order")),
        ("total_amount", "NUMERIC", Some("Total amount of the order"))
      )
    }

    it should "create the new columns with the BigQuery type of their mapping" in {
      val fake = service(ordersTable)
      sync(
        fake,
        orders ++ List(
          TableAttribute("discount", "numeric"),
          TableAttribute("tax", "decimal"),
          TableAttribute("rate", "bignumeric")
        )
      )
      updated(fake).map { case (name, tpe, _) => name -> tpe } shouldBe List(
        "order_id"     -> "STRING",
        "total_amount" -> "NUMERIC",
        "discount"     -> "NUMERIC",
        "tax"          -> "NUMERIC(38, 9)",
        "rate"         -> "BIGNUMERIC"
      )
    }

    it should "keep the existing columns that have the BigQuery type of their mapping" in {
      val fake = service(
        table(
          "discount" -> StandardSQLTypeName.NUMERIC,
          "rate"     -> StandardSQLTypeName.BIGNUMERIC
        )
      )
      sync(
        fake,
        List(TableAttribute("discount", "numeric"), TableAttribute("rate", "bignumeric"))
      )
      updated(fake).map { case (name, tpe, _) => name -> tpe } shouldBe List(
        "discount" -> "NUMERIC",
        "rate"     -> "BIGNUMERIC"
      )
    }

    it should "still change the parameters of the type of a column that has some" in {
      val fake = service(
        StandardTableDefinition.of(
          BQSchema.of(
            Field
              .newBuilder("total_amount", StandardSQLTypeName.NUMERIC)
              .setPrecision(10L)
              .setScale(2L)
              .build()
          )
        )
      )
      sync(fake, orders.drop(1))
      updated(fake).map { case (name, tpe, _) => name -> tpe } shouldBe
      List("total_amount" -> "NUMERIC(38, 9)")
    }

    it should "create the new columns with the derived type when the mappings are disabled" in {
      val attributes = List(TableAttribute("discount", "numeric"))
      val schema =
        BigQueryUtils.bqSchema(taskOf(attributes).sparkSchema(schemaHandler))
      val disabled =
        settings.copy(appConfig =
          settings.appConfig.copy(bigqueryNativeSchemaFromDdlMapping = false)
        )
      BigQueryAutoTask
        .syncedSchema(schema, attributes, ordersTable.getSchema, schemaHandler)(disabled)
        .getFields
        .asScala
        .map(BigQueryType.of(_).render)
        .toList shouldBe List("NUMERIC(38, 9)")
    }

    it should "log a warning with the table and the message of BigQuery when the update is refused" in {
      val message =
        "Provided Schema does not match Table project:domain.table. Field total_amount has changed type from NUMERIC to BIGNUMERIC"
      val fake = service(ordersTable, throw new BigQueryException(400, message))
      val logged = warnings(sync(fake, orders))
      fake.updatedTables should have size 1
      refusals(logged) should have size 1
      refusals(logged).head should (include("`project.domain.table`") and include(message))
    }

    it should "leave a view as it is" in {
      val fake = service(ViewDefinition.of("SELECT 1 AS order_id"))
      refusals(warnings(sync(fake, orders))) shouldBe empty
      fake.calls should contain("getTable")
      fake.updatedTables shouldBe empty
    }
  }
}
