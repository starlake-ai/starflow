package ai.starlake.job.transform

import ai.starlake.TestHelper
import ai.starlake.config.Settings
import ai.starlake.extract.JdbcDbUtils
import ai.starlake.schema.model.{
  AutoTaskInfo,
  JdbcSink,
  TableAttribute,
  TableSync,
  WriteStrategy,
  WriteStrategyType
}
import ai.starlake.workflow.IngestionWorkflow
import com.typesafe.config.{Config, ConfigFactory}
import org.apache.hadoop.fs.Path

/** The schema sync of a JDBC transform leaves the columns of its ignored attributes as they are
  * (#2063)
  */
class JdbcSchemaSyncSpec extends TestHelper {

  lazy val duckDbPath = s"$starlakeTestRoot/test_jdbc_schema_sync.db"

  lazy val duckDbConfiguration: Config =
    ConfigFactory
      .parseString(
        s"""
           |connectionRef: "test-duckdb"
           |connections.test-duckdb {
           |    type = "jdbc"
           |    options {
           |      "url": "jdbc:duckdb:$duckDbPath"
           |      "driver": "org.duckdb.DuckDBDriver"
           |    }
           |}
           |""".stripMargin
      )
      .withFallback(super.testConfiguration)

  new WithSettings(duckDbConfiguration) {
    private val schemaHandler = settings.schemaHandler()

    private def withConnection[T](f: java.sql.Connection => T): T = {
      val options = settings.appConfig.connections("test-duckdb").options
      JdbcDbUtils.withJDBCConnection(schemaHandler.dataBranch(), options)(f)
    }

    private def createTable(): Unit =
      withConnection { conn =>
        val stmt = conn.createStatement()
        stmt.execute("CREATE SCHEMA IF NOT EXISTS mydb")
        stmt.execute("DROP TABLE IF EXISTS mydb.orders")
        stmt.execute("CREATE TABLE mydb.orders(order_id VARCHAR, note VARCHAR)")
      }

    private def rows(): Int =
      withConnection { conn =>
        val result = conn.createStatement().executeQuery("SELECT COUNT(*) FROM mydb.orders")
        result.next()
        result.getInt(1)
      }

    private def taskOf(
      attributes: List[TableAttribute],
      writeStrategy: Option[WriteStrategy] = None
    ): AutoTaskInfo =
      AutoTaskInfo(
        name = "orders",
        sql = Some("SELECT 'A1' AS order_id"),
        database = None,
        domain = "mydb",
        table = "orders",
        sink = Some(JdbcSink(connectionRef = Some("test-duckdb")).toAllSinks()),
        python = None,
        writeStrategy = writeStrategy,
        attributes = attributes,
        connectionRef = Some("test-duckdb")
      )

    /** The statements that align the table with these attributes */
    private def sync(
      attributes: List[TableAttribute],
      syncStrategy: TableSync,
      writeStrategy: Option[WriteStrategy] = None
    ): List[String] = {
      val taskDesc = taskOf(attributes, writeStrategy)
      val task = TransformContext(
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
      )(settings, settings.storageHandler(), schemaHandler).toTask(taskDesc.getRunEngine())
      val (statements, tableExists) = task.buildTableSchemaSQL(
        incomingSchema = taskDesc.sparkSchema(schemaHandler),
        attributes = attributes,
        tableName = "mydb.orders",
        syncStrategy = syncStrategy,
        createIfAbsent = false
      )
      tableExists shouldBe true
      statements
    }

    private val attributes = List(
      TableAttribute("order_id", "string"),
      TableAttribute("NOTE", "string", ignore = Some(true)),
      TableAttribute("amount", "long"),
      TableAttribute("internal_note", "string", ignore = Some(true))
    )

    "The schema sync of a JDBC transform" should "add the new columns but those of the ignored attributes" in {
      createTable()
      val statements = sync(attributes, TableSync.ADD)
      statements should have size 1
      statements.head should include("amount")
      statements.mkString should not include "internal_note"
    }

    it should "not drop the column of an ignored attribute that the table has" in {
      createTable()
      val statements = sync(attributes, TableSync.ALL)
      statements.mkString.toLowerCase should not include "drop"
      statements.mkString should not include "internal_note"
    }

    it should "add the validity columns of the SCD2 strategy, even declared ignore: true" in {
      createTable()
      val statements = sync(
        attributes :+ TableAttribute("valid_from", "timestamp", ignore = Some(true)),
        TableSync.ADD,
        Some(
          WriteStrategy(
            `type` = Some(WriteStrategyType.SCD2),
            key = List("order_id"),
            timestamp = Some("valid_from"),
            startTs = Some("valid_from"),
            endTs = Some("valid_to")
          )
        )
      )
      statements.mkString should (include("valid_from") and include("valid_to"))
    }

    "A dry run of a JDBC transform" should "be refused, alone or with its dependencies, and write nothing" in {
      createTable()
      val folder = new Path(starlakeMetadataPath + "/transform/mydb")
      val taskDesc = taskOf(Nil).copy(name = "", sql = Some("SELECT 'A1' AS order_id, 'n' AS note"))
      storageHandler.write(
        mapper.writer().withAttribute(classOf[Settings], settings).writeValueAsString(taskDesc),
        new Path(folder, "orders.sl.yml")
      )
      storageHandler.write(taskDesc.getSql(), new Path(folder, "orders.sql"))
      val workflow = new IngestionWorkflow(storageHandler, settings.schemaHandler())
      List(false, true).foreach { recursive =>
        workflow
          .autoJob(TransformConfig(name = "mydb.orders", dryRun = true, recursive = recursive))
          .failed
          .get
          .getMessage should include("--dry-run is supported on BigQuery only")
      }
      rows() shouldBe 0
    }
  }
}
