package ai.starlake.job.ingest

import ai.starlake.TestHelper
import ai.starlake.config.DatasetArea
import ai.starlake.extract.JdbcDbUtils
import ai.starlake.schema.handlers.SchemaHandler
import ai.starlake.schema.model.{AllSinks, DomainInfo, Format, Metadata, SchemaInfo, TableAttribute}
import ai.starlake.utils.PreLoadJobResult
import ai.starlake.workflow.IngestionWorkflow
import com.typesafe.config.{Config, ConfigFactory}
import org.apache.hadoop.fs.Path

import java.util.regex.Pattern
import scala.util.Try

/** The domains and tables given to a command limit its work, whether the project is already loaded
  * or not, and never limit what the next command sees (#1784).
  */
class DomainFilterSpec extends TestHelper {

  private def configuration: Config =
    ConfigFactory
      .parseString(
        s"""
           |connectionRef: "test-duckdb"
           |audit.sink.connectionRef = "test-duckdb"
           |connections.test-duckdb {
           |    type = "jdbc"
           |    options {
           |      "url": "jdbc:duckdb:$starlakeTestRoot/domain_filter_1784.db"
           |      "driver": "org.duckdb.DuckDBDriver"
           |    }
           |}
           |""".stripMargin
      )
      .withFallback(super.testConfiguration)

  new WithSettings(configuration) {
    def incoming(domain: String): Path = new Path(s"$starlakeTestRoot/incoming/$domain")

    /** Replaces the project by these domains, each with its own landing directory
      *
      * @param domains
      *   the name of each domain, with the name and the file pattern of its tables
      */
    def project(domains: (String, List[(String, String)])*): Unit = {
      cleanMetadata
      domains.foreach { case (domain, tables) =>
        DomainInfo(
          name = domain,
          metadata = Some(Metadata(directory = Some(incoming(domain).toString))),
          tables = tables.map { case (table, pattern) =>
            SchemaInfo(
              table,
              Pattern.compile(pattern),
              attributes = List(TableAttribute("id", "long")),
              metadata = Some(
                Metadata(
                  format = Some(Format.DSV),
                  withHeader = Some(true),
                  separator = Some(";"),
                  loader = Some("native"),
                  sink = Some(AllSinks(connectionRef = Some("test-duckdb")))
                )
              )
            )
          }
        ).writeDomainAsYaml(DatasetArea.load)(storageHandler)
      }
    }

    def deliver(area: Path, file: String): Unit =
      storageHandler.write("id\n1\n2\n", new Path(area, file))

    def files(area: Path): List[String] =
      if (storageHandler.exists(area))
        storageHandler.list(area, recursive = false).map(_.path.getName)
      else Nil

    /** The schema handler of a command, once `validateOnLoad` has loaded the whole project */
    def validated(): SchemaHandler = {
      val schemaHandler = settings.schemaHandler(reload = true)
      schemaHandler.checkValidity().isSuccess shouldBe true
      schemaHandler
    }

    def load(schemaHandler: SchemaHandler, domain: String, tables: String*): Try[_] =
      new IngestionWorkflow(storageHandler, schemaHandler).load(
        LoadConfig(
          domains = List(domain),
          tables = tables,
          accessToken = None,
          test = false,
          scheduledDate = None
        )
      )

    /** The number of rows of each table of the domains, by domain.table */
    def rows(domains: String*): Map[String, Long] =
      JdbcDbUtils.withJDBCConnection(
        settings.schemaHandler().dataBranch(),
        settings.appConfig.connections("test-duckdb").options
      ) { connection =>
        def query(sql: String) = JdbcDbUtils.executeQueryAsMap(sql, connection).toList
        query("SELECT table_schema AS d, table_name AS t FROM information_schema.tables")
          .filter(table => domains.contains(table("d")))
          .map(table => s"${table("d")}.${table("t")}")
          .map(table => table -> query(s"SELECT COUNT(*) AS n FROM $table").head("n").toLong)
          .toMap
      }

    def names(domains: List[DomainInfo]): Map[String, List[String]] =
      domains.map(domain => domain.name -> domain.tables.map(_.name).sorted).toMap

    "A load limited to a domain" should "leave the files of a table of the same name in another domain" in {
      project("warm1" -> List("things" -> "things-.*"), "warm2" -> List("things" -> "things-.*"))
      deliver(DatasetArea.stage("warm1"), "things-1.csv")
      deliver(DatasetArea.stage("warm2"), "things-2.csv")

      load(validated(), "warm1", "things").isSuccess shouldBe true

      files(DatasetArea.stage("warm1")) shouldBe Nil
      files(DatasetArea.stage("warm2")) shouldBe List("things-2.csv")
      rows("warm1", "warm2") shouldBe Map("warm1.things" -> 2L)
    }

    it should "not hide the other domains from the next load" in {
      project("cold1" -> List("things" -> "things-.*"), "cold2" -> List("things" -> "things-.*"))
      deliver(DatasetArea.stage("cold1"), "things-1.csv")
      deliver(DatasetArea.stage("cold2"), "things-2.csv")

      val schemaHandler = settings.schemaHandler(reload = true)
      load(schemaHandler, "cold1", "things").isSuccess shouldBe true
      rows("cold1", "cold2") shouldBe Map("cold1.things" -> 2L)
      load(schemaHandler, "cold2", "things").isSuccess shouldBe true
      rows("cold1", "cold2") shouldBe Map("cold1.things" -> 2L, "cold2.things" -> 2L)
    }

    "A load limited to a table" should "not give its files to another table whose pattern matches them" in {
      val tables = List("orders" -> "orders.*", "orders_lines" -> "orders_lines-.*")
      List("table_warm" -> true, "table_cold" -> false).foreach { case (domain, warm) =>
        project(domain -> tables)
        deliver(DatasetArea.stage(domain), "orders_lines-1.csv")
        val schemaHandler = if (warm) validated() else settings.schemaHandler(reload = true)
        load(schemaHandler, domain, "orders_lines").isSuccess shouldBe true
        rows(domain) shouldBe Map(s"$domain.orders_lines" -> 2L)
      }
    }

    "A stage limited to a domain" should "leave the landing files of the other domains" in {
      project("stage1" -> List("things" -> "things-.*"), "stage2" -> List("things" -> "things-.*"))
      deliver(incoming("stage1"), "things-1.csv")
      deliver(incoming("stage2"), "things-2.csv")

      new IngestionWorkflow(storageHandler, validated())
        .stage(StageConfig(domains = List("stage1")))
        .isSuccess shouldBe true

      files(DatasetArea.stage("stage1")) shouldBe List("things-1.csv")
      files(DatasetArea.stage("stage2")) shouldBe Nil
      files(incoming("stage2")) shouldBe List("things-2.csv")
    }

    "A preload" should "count the files of its domain" in {
      project("ready1" -> List("things" -> "things-.*"), "ready2" -> List("things" -> "things-.*"))
      deliver(incoming("ready1"), "things-1.csv")
      deliver(DatasetArea.stage("ready1"), "things-1.csv")

      val schemaHandler = validated()
      List(PreLoadStrategy.Imported, PreLoadStrategy.Pending).foreach { strategy =>
        List("ready1" -> 1, "ready2" -> 0).foreach { case (domain, count) =>
          PreLoadCmd
            .run(PreLoadConfig(domain, List("things"), Some(strategy)), schemaHandler)
            .get shouldBe PreLoadJobResult(domain, Map("things" -> count))
        }
      }
    }

    "SchemaHandler.domains" should "apply its filters whether the domains are cached or not" in {
      val all = Map("d1" -> List("a", "b"), "d2" -> List("a"), "d3" -> List("c"))
      project(all.toList.map { case (domain, tables) => domain -> tables.map(t => t -> t) }: _*)

      def check(schemaHandler: () => SchemaHandler): Unit = {
        names(schemaHandler().domains(List("d1", "d3"))) shouldBe all - "d2"
        names(schemaHandler().domains(List("d1"), List("b"))) shouldBe Map("d1" -> List("b"))
        // a domain without any of the tables is dropped
        names(schemaHandler().domains(Nil, List("a"))) shouldBe
        Map("d1" -> List("a"), "d2" -> List("a"))
        schemaHandler().domains(List("unknown")) shouldBe Nil
        names(schemaHandler().domains()) shouldBe all
      }

      check(() => settings.schemaHandler(reload = true))
      val cached = validated()
      check(() => cached)
      // the filters of a call are not kept for the next one
      val shared = settings.schemaHandler(reload = true)
      check(() => shared)
      names(shared.domains(List("d2"), reload = true)) shouldBe Map("d2" -> List("a"))
      names(shared.domains()) shouldBe all
    }
  }
}
