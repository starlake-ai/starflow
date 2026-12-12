package ai.starlake.job.transform

import ai.starlake.TestHelper
import ai.starlake.config.Settings
import ai.starlake.job.sink.bigquery.{BigQueryLoadConfig, BigQueryNativeJob}
import ai.starlake.schema.model.{
  AccessControlEntry,
  AutoTaskInfo,
  BigQuerySink,
  RowLevelSecurity,
  TableAttribute,
  TableSync
}
import ai.starlake.utils.conversion.{BigQueryType, BigQueryUtils}
import com.google.cloud.bigquery.{
  BigQuery,
  BigQueryException,
  FakeBigQuery,
  Field,
  QueryJobConfiguration,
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
import com.typesafe.config.ConfigFactory

import scala.collection.mutable
import scala.jdk.CollectionConverters._

/** The schema sync of a BigQuery transform that declares its columns (#2063) */
class BigQuerySchemaSyncSpec extends TestHelper {
  // A job needs the location of its connection
  new WithSettings(
    ConfigFactory
      .parseString("connections.bigquery.options.location = europe-west1")
      .withFallback(testConfiguration)
  ) {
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

    /** The task of a table, whose BigQuery calls go to a fake service */
    private def taskFor(
      fake: FakeBigQuery,
      taskDesc: AutoTaskInfo,
      dryRun: Boolean
    ): BigQueryAutoTask =
      new BigQueryAutoTask(
        appId = None,
        taskDesc = taskDesc,
        commandParameters = Map.empty,
        interactive = None,
        truncate = false,
        test = false,
        logExecution = false,
        resultPageSize = 1,
        resultPageNumber = 1,
        dryRun = dryRun,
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

    /** Synchronizes the schema of a table with the attributes of its task */
    private def sync(
      fake: FakeBigQuery,
      attributes: List[TableAttribute],
      dryRun: Boolean = false
    ): Unit = {
      val taskDesc = taskOf(attributes)
      val task = taskFor(fake, taskDesc, dryRun)
      task.buildTableSchemaSQL(
        incomingSchema = taskDesc.sparkSchema(schemaHandler),
        attributes = attributes,
        tableName = task.fullTableName,
        syncStrategy = TableSync.ADD,
        createIfAbsent = false
      ) shouldBe ((Nil, true))
    }

    /** A BigQuery service with a table of this definition, none when it is null */
    private def service(definition: TableDefinition, update: => AnyRef = null): FakeBigQuery = {
      lazy val fake: FakeBigQuery = new FakeBigQuery({
        case "getDataset" => fake.dataset(None, Map.empty)
        case "getTable"   => Option(definition).map(fake.table).orNull
        case "update"     => Option(update).getOrElse(fake.table(definition))
        case "create"     => fake.queryJob("DONE")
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

    /** The messages that a function logs at this level */
    private def logged(level: Level)(fun: => Unit): List[String] = {
      val messages = mutable.ListBuffer.empty[String]
      val root = LogManager.getContext(false).asInstanceOf[LoggerContext].getRootLogger
      val appender =
        new AbstractAppender("schema-sync", null, null, true, Property.EMPTY_ARRAY) {
          override def append(event: LogEvent): Unit =
            if (event.getLevel == level) messages += event.getMessage.getFormattedMessage
        }
      appender.start()
      val rootLevel = root.getLevel
      root.addAppender(appender)
      root.setLevel(level)
      try fun
      finally {
        root.removeAppender(appender)
        root.setLevel(rootLevel)
      }
      messages.toList
    }

    private def warnings(fun: => Unit): List[String] = logged(Level.WARN)(fun)

    /** The calls of a fake service that write */
    private def writes(fake: FakeBigQuery): List[String] =
      fake.calls.toList.filterNot(Set("getDataset", "getTable"))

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

    it should "not add the column of an attribute declared ignore: true" in {
      val fake = service(ordersTable)
      sync(fake, orders :+ TableAttribute("internal_note", "string", ignore = Some(true)))
      updated(fake).map(_._1) shouldBe List("order_id", "total_amount")
    }

    it should "leave the column of an ignored attribute as the table has it" in {
      val fake = service(
        StandardTableDefinition.of(
          BQSchema.of(
            (ordersTable.getSchema.getFields.asScala :+ Field
              .newBuilder("note", StandardSQLTypeName.STRING)
              .setMode(Field.Mode.NULLABLE)
              .setDescription("Written by hand")
              .build()).asJava
          )
        )
      )
      sync(
        fake,
        orders :+ TableAttribute("NOTE", "long", comment = Some("Declared"), ignore = Some(true))
      )
      updated(fake) shouldBe List(
        ("order_id", "STRING", Some("Identifier of the order")),
        ("total_amount", "NUMERIC", Some("Total amount of the order")),
        ("note", "STRING", Some("Written by hand"))
      )
    }

    it should "create a table without the columns of the ignored attributes" in {
      val attributes = orders :+ TableAttribute("internal_note", "string", ignore = Some(true))
      BigQueryAutoTask
        .createdSchema(
          BigQueryUtils.bqSchema(taskOf(attributes).sparkSchema(schemaHandler)),
          attributes,
          schemaHandler
        )
        .getFields
        .asScala
        .map(_.getName)
        .toList shouldBe List("order_id", "total_amount")
    }

    it should "leave the table and its dataset as they are in a dry run, and log the columns that a run adds" in {
      val fake = service(ordersTable)
      val infos =
        logged(Level.INFO)(
          sync(fake, orders :+ TableAttribute("discount", "numeric"), dryRun = true)
        )
      writes(fake) shouldBe empty
      fake.calls should not contain "getDataset"
      infos should contain(
        "Dry run: the schema of table `project.domain.table` is not updated. A run would add the columns discount"
      )
    }

    it should "name the new fields of a struct among the columns that a run adds" in {
      def payment(fields: Field*): Field =
        Field.of("payment", StandardSQLTypeName.STRUCT, fields: _*)
      val fee = Field.of("fee", StandardSQLTypeName.NUMERIC)
      val fake = service(StandardTableDefinition.of(BQSchema.of(payment(fee))))
      BigQueryAutoTask
        .addedColumns(fake.table(StandardTableDefinition.of(BQSchema.of(payment(fee))))) { _ =>
          BQSchema.of(
            payment(fee, Field.of("Discount", StandardSQLTypeName.NUMERIC)),
            Field.of("order_id", StandardSQLTypeName.STRING)
          )
        }
        .get shouldBe List("payment.Discount", "order_id")
    }

    it should "not create a missing table in a dry run" in {
      val fake = service(null)
      val taskDesc = taskOf(orders)
      val infos = logged(Level.INFO) {
        taskFor(fake, taskDesc, dryRun = true).updateBigQueryTableSchemaWith(
          Some(BigQueryUtils.bqSchema(taskDesc.sparkSchema(schemaHandler))),
          createIfAbsent = true,
          attributes = orders
        )
      }
      writes(fake) shouldBe empty
      fake.calls should not contain "getDataset"
      infos should contain("Dry run: table `project.domain.table` is not created")
    }

    "A dry run of a BigQuery transform" should "neither update its table nor apply its access policies" in {
      val fake = service(ordersTable)
      val taskDesc = taskOf(orders :+ TableAttribute("discount", "numeric")).copy(
        sql = Some("SELECT 'A1' AS order_id, CAST(12.5 AS NUMERIC) AS total_amount"),
        acl = List(AccessControlEntry("roles/bigquery.dataViewer", Set("user:reader@example.com"))),
        rls = List(RowLevelSecurity("readers", "TRUE", Set("user:reader@example.com")))
      )
      taskFor(fake, taskDesc, dryRun = true).runNative().get
      // The query of the task, run dry, is the only job
      writes(fake) shouldBe List("create")
      fake.createdJobs.map(
        _.getConfiguration[QueryJobConfiguration].dryRun().booleanValue()
      ) shouldBe List(true)
    }
  }
}
