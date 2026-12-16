package ai.starlake.job.site

import ai.starlake.config.Settings
import ai.starlake.integration.IntegrationTestBase
import better.files.File

import ai.starlake.schema.model.{AutoTaskInfo, Freshness, TableAttribute}

import scala.util.{Failure, Success, Try}

class ModelBuilderSpec extends IntegrationTestBase with SiteFixture {

  private def build(
    compile: Boolean = true,
    taskDeps: Option[AutoTaskInfo => Try[List[String]]] = None
  )(implicit settings: Settings): SiteModel = {
    val schemaHandler = settings.schemaHandler()
    new ModelBuilder(
      schemaHandler,
      _ => if (compile) Success("SELECT 1") else Failure(new Exception("boom")),
      _ => Success(None),
      taskDeps.getOrElse(ModelBuilder.defaultTaskDeps(schemaHandler))
    ).build()
  }

  "ModelBuilder" should "build load and transform nodes" in withFixture { implicit settings =>
    val model = build()
    model.schemaVersion shouldBe 1
    model.nodes.keySet should contain allOf (
      "load:sales.customers",
      "load:sales.orders",
      "transform:kpi.revenue",
      "external:refdata.fx_rates"
    )
    val customers = model.nodes("load:sales.customers")
    customers.description shouldBe Some("**Customers** master data.")
    customers.tags shouldBe List("pii")
    customers.columns.map(_.name) shouldBe List("id", "email")
    customers.columns.head.primaryKey shouldBe true
    customers.columns.head.required shouldBe true
    customers.acl shouldBe List(SiteAcl("roles/viewer", List("user:a@example.com")))
    customers.rls.map(_.name) shouldBe List("fr_only")
    customers.expectations shouldBe List(SiteExpectation("is_unique('id')", true))
    customers.pattern shouldBe Some("customers.*.csv")
    customers.dag shouldBe Some("airflow_load")
    customers.connectionRef shouldBe Some("duckdb")
    customers.engine shouldBe Some("duckdb")
    customers.filePath shouldBe Some("load/sales/customers.sl.yml")
  }

  it should "warn on unknown doc blocks and resolve foreign keys" in withFixture {
    implicit settings =>
      val orders = build().nodes("load:sales.orders")
      orders.warnings should contain("Unknown doc block 'missing_block'")
      orders.columns.find(_.name == "customer_id").flatMap(_.foreignKeyNode) shouldBe
      Some("load:sales.customers")
  }

  it should "describe transforms with raw and compiled SQL" in withFixture { implicit settings =>
    val model = build()
    val revenue = model.nodes("transform:kpi.revenue")
    revenue.description shouldBe Some("Revenue per customer")
    revenue.sql.flatMap(_.raw).get should include("FROM sales.orders")
    revenue.sql.flatMap(_.compiled) shouldBe Some("SELECT 1")
    revenue.dag shouldBe Some("airflow_transform")
    revenue.filePath shouldBe Some("transform/kpi/revenue.sl.yml")
    model.edges should contain(SiteEdge("load:sales.orders", "transform:kpi.revenue", "lineage"))
    model.edges should contain(SiteEdge("load:sales.orders", "load:sales.customers", "fk"))
  }

  it should "locate task files in the job folder, python relative to metadata" in withFixture {
    implicit settings =>
      val report = build().nodes("transform:reporting.fx_report")
      report.filePath shouldBe Some("transform/finance/fx_report.sl.yml")
      report.python shouldBe Some("transform/finance/fx_report.py")
  }

  it should "record a warning when SQL compilation fails" in withFixture { implicit settings =>
    val revenue = build(compile = false).nodes("transform:kpi.revenue")
    revenue.sql.flatMap(_.compiled) shouldBe None
    revenue.warnings.exists(_.startsWith("SQL compilation failed")) shouldBe true
  }

  it should "build groups, docs and project overview" in withFixture { implicit settings =>
    val model = build()
    model.groups.domains shouldBe List(
      SiteGroup(
        "sales",
        Some("The **sales** domain."),
        List("load:sales.customers", "load:sales.orders")
      )
    )
    model.groups.jobs.map(j => j.name -> j.nodes) shouldBe List(
      "finance" -> List("transform:reporting.fx_report"),
      "kpi"     -> List("transform:kpi.revenue")
    )
    model.groups.jobs.map(j => j.name -> j.description) shouldBe List(
      "finance" -> None,
      "kpi"     -> Some("KPIs built from the sales domain")
    )
    settings.schemaHandler().jobs().find(_.name == "kpi").flatMap(_.comment) shouldBe
    Some("KPIs built from the sales domain")
    model.groups.dags.map(d => d.name -> d.comment) shouldBe List(
      "airflow_load"      -> "Scheduled **load** DAG.",
      "airflow_transform" -> "transform dag"
    )
    model.nodes("load:sales.customers").rls.map(_.description) shouldBe
    List("Only **French** rows.")
    model.groups.dags.map(d => d.name -> d.nodes) shouldBe List(
      "airflow_load"      -> List("load:sales.customers", "load:sales.orders"),
      "airflow_transform" -> List("transform:kpi.revenue", "transform:reporting.fx_report")
    )
    model.docs.keySet shouldBe Set(
      "customers_desc",
      "sales_desc",
      "fr_only_desc",
      "load_dag_desc",
      "fx_rates_desc",
      "__overview__"
    )
    model.project.overview shouldBe Some("# Fixture project")
    model.project.defaultConnection shouldBe "duckdb"
  }

  it should "turn failed table lineage into warnings" in {
    val (deps, warnings) = ModelBuilder.extractTaskDeps(
      List(
        "transform:a.ok"  -> Success(List("load:x.y")),
        "transform:a.bad" -> Failure(new Exception("kaboom"))
      )
    )
    deps shouldBe Map("transform:a.ok" -> List("load:x.y"))
    warnings shouldBe Map("transform:a.bad" -> List("Table lineage failed: kaboom"))
  }

  it should "type the columns of a transform on its sink connection engine" in {
    val root = File.newTemporaryDirectory("sl-site-sink-")
    try {
      File("src/test/resources/site/fixture").copyTo(root)(File.CopyOptions(overwrite = true))
      val app = root / "metadata" / "application.sl.yml"
      app.overwrite(
        app.contentAsString + "    pg:\n      type: jdbc\n      options:\n" +
        "        url: \"jdbc:postgresql://localhost:5432/db\"\n" +
        "        driver: \"org.postgresql.Driver\"\n"
      )
      val dir = (root / "metadata" / "transform" / "sinkpg").createDirectories()
      (dir / "sunk.sl.yml").overwrite(
        """version: 1
          |task:
          |  domain: "sinkpg"
          |  sink:
          |    connectionRef: "pg"
          |  attributes:
          |    - name: "id"
          |      type: "long"
          |    - name: "label"
          |      type: "string"
          |""".stripMargin
      )
      (dir / "sunk.sql").overwrite("SELECT 1 AS id, 'a' AS label")
      withEnvs("SL_ROOT" -> root.pathAsString, "SL_ENV" -> "") {
        val node = build()(settings).nodes("transform:sinkpg.sunk")
        node.engine shouldBe Some("duckdb")
        node.connectionRef shouldBe Some("duckdb")
        node.columns.map(c => c.name -> c.sqlType) shouldBe
        List("id" -> Some("BIGINT"), "label" -> Some("TEXT"))
      }
    } finally root.delete(swallowIOExceptions = true)
  }

  it should "turn a task that cannot be built into a table lineage warning" in withFixture {
    implicit settings =>
      val model = build(taskDeps = Some(_ => Failure(new Exception("cannot build task"))))
      model.nodes("transform:kpi.revenue").warnings should contain(
        "Table lineage failed: cannot build task"
      )
      model.edges.filter(_.kind == "lineage") shouldBe Nil
  }

  it should "build each task in its own Try" in {
    val deps = ModelBuilder.taskDependencies(
      AutoTaskInfo(name = "bad", sql = None, database = None, domain = "kpi", table = "bad"),
      _ => throw new IllegalStateException("no engine"),
      throw new IllegalStateException("streams must not be read")
    )
    deps.failed.get.getMessage shouldBe "no engine"
  }

  it should "read column lineage inputs from declared tables only" in withFixture {
    implicit settings =>
      val tables = ModelBuilder.declaredTablesWithColumns(
        settings.schemaHandler(),
        List("sales.orders", "refdata.fx_rates", "refdata.undeclared", "customers")
      )
      tables.map { case (database, domain, t) => s"$database.$domain.${t.name}" } shouldBe
      List(".sales.orders", ".refdata.fx_rates", "..customers")
      tables.head._3.attrs.map(_._1) shouldBe List("amount", "customer_id", "id")
  }

  it should "build with the production defaults" in withFixture { implicit settings =>
    val model = ModelBuilder(settings.schemaHandler()).build()
    model.nodes.keySet should contain("transform:kpi.revenue")
    model.nodes.keySet should not contain "external:fx"
    model.nodes.keySet should contain("external:refdata.fx_rates")
    model.columnEdges.exists(_.to.startsWith("transform:kpi.revenue#")) shouldBe true
    model.columnEdges should contain(
      SiteColumnEdge(
        "external:refdata.fx_rates#rate",
        "transform:kpi.revenue#revenue",
        "transform:kpi.revenue"
      )
    )
  }

  it should "document declared externals like load tables" in withFixture { implicit settings =>
    val model = build()
    val fx = model.nodes("external:refdata.fx_rates")
    (fx.kind, fx.name, fx.domain, fx.table) shouldBe ("external", "fx_rates", "refdata", "fx_rates")
    fx.undeclared shouldBe None
    fx.description shouldBe Some("Daily **FX rates**, one row per currency.")
    fx.tags shouldBe List("reference")
    fx.filePath shouldBe Some("external/refdata/fx_rates.sl.yml")
    fx.connectionRef shouldBe Some("duckdb")
    fx.engine shouldBe Some("duckdb")
    fx.columns.map(c => (c.name, c.`type`, c.required, c.sqlType)) shouldBe List(
      ("currency", "string", true, Some("VARCHAR")),
      ("rate", "decimal", false, Some("DECIMAL(38,9)")),
      ("rate_date", "date", false, Some("DATE"))
    )
    fx.pattern shouldBe None
    fx.writeStrategy shouldBe None
    fx.dag shouldBe None
    fx.schedule shouldBe None
    fx.metadata shouldBe None
    fx.warnings shouldBe Nil
    model.groups.externals shouldBe List(
      SiteGroup(
        "refdata",
        Some("Reference data maintained outside the pipeline."),
        List("external:refdata.fx_rates")
      )
    )
    model.groups.domains.map(_.name) shouldBe List("sales")
    model.groups.dags.flatMap(_.nodes) should not contain "external:refdata.fx_rates"
  }

  it should "build declared externals with the load column, connection and doc rules" in {
    val root = File.newTemporaryDirectory("sl-site-ext-")
    try {
      File("src/test/resources/site/fixture").copyTo(root)(File.CopyOptions(overwrite = true))
      val app = root / "metadata" / "application.sl.yml"
      app.overwrite(
        app.contentAsString + "    pg:\n      type: jdbc\n      options:\n" +
        "        url: \"jdbc:postgresql://localhost:5432/db\"\n" +
        "        driver: \"org.postgresql.Driver\"\n"
      )
      val dir = (root / "metadata" / "external" / "crm").createDirectories()
      (dir / "_config.sl.yml").overwrite(
        """version: 1
          |load:
          |  name: "crm"
          |  database: "lake"
          |  comment: '{{ doc("sales_desc") }}'
          |  metadata:
          |    sink:
          |      connectionRef: "pg"
          |""".stripMargin
      )
      (dir / "accounts.sl.yml").overwrite(
        """version: 1
          |table:
          |  name: "accounts"
          |  pattern: "accounts.*"
          |  comment: "Accounts, see {{ doc('no_such_block') }}"
          |  primaryKey: ["id"]
          |  acl:
          |    - role: "roles/viewer"
          |      grants: ["user:b@example.com"]
          |  expectations:
          |    - expect: "is_unique('id')"
          |      failOnError: false
          |  attributes:
          |    - name: "id"
          |      type: "long"
          |    - name: "acct_label"
          |      rename: "label"
          |      type: "string"
          |    - name: "customer_id"
          |      type: "long"
          |      foreignKey: "sales.customers"
          |    - name: "raw"
          |      type: "string"
          |      ignore: true
          |""".stripMargin
      )
      withEnvs("SL_ROOT" -> root.pathAsString, "SL_ENV" -> "") {
        val model = build()(settings)
        val acc = model.nodes("external:crm.accounts")
        acc.database shouldBe Some("lake")
        acc.connectionRef shouldBe Some("pg")
        acc.engine shouldBe Some("postgresql")
        acc.filePath shouldBe Some("external/crm/accounts.sl.yml")
        acc.primaryKey shouldBe List("id")
        acc.acl shouldBe List(SiteAcl("roles/viewer", List("user:b@example.com")))
        acc.expectations shouldBe List(SiteExpectation("is_unique('id')", false))
        acc.warnings shouldBe List("Unknown doc block 'no_such_block'")
        acc.columns.map(c => (c.name, c.rename, c.sqlType, c.primaryKey, c.ignore)) shouldBe List(
          ("id", None, Some("BIGINT"), true, None),
          ("acct_label", Some("label"), Some("TEXT"), false, None),
          ("customer_id", None, Some("BIGINT"), false, None),
          ("raw", None, Some("TEXT"), false, Some(true))
        )
        acc.columns.find(_.name == "customer_id").flatMap(_.foreignKeyNode) shouldBe
        Some("load:sales.customers")
        model.edges should contain(SiteEdge("external:crm.accounts", "load:sales.customers", "fk"))
        model.groups.externals.map(g => g.name -> g.description) shouldBe List(
          "crm"     -> Some("The **sales** domain."),
          "refdata" -> Some("Reference data maintained outside the pipeline.")
        )
      }
    } finally root.delete(swallowIOExceptions = true)
  }

  it should "expose the freshness of declared externals from table and domain metadata" in {
    val root = File.newTemporaryDirectory("sl-site-ext-fresh-")
    try {
      File("src/test/resources/site/fixture").copyTo(root)(File.CopyOptions(overwrite = true))
      val dir = (root / "metadata" / "external" / "fresh").createDirectories()
      (dir / "_config.sl.yml").overwrite(
        """version: 1
          |load:
          |  name: "fresh"
          |  metadata:
          |    freshness:
          |      warn: "1 day"
          |      error: "2 days"
          |""".stripMargin
      )
      (dir / "inherits.sl.yml").overwrite(
        """version: 1
          |table:
          |  name: "inherits"
          |  pattern: "inherits.*"
          |  attributes:
          |    - name: "id"
          |      type: "long"
          |""".stripMargin
      )
      (dir / "own.sl.yml").overwrite(
        """version: 1
          |table:
          |  name: "own"
          |  pattern: "own.*"
          |  metadata:
          |    freshness:
          |      warn: "3 hours"
          |      error: "6 hours"
          |  attributes:
          |    - name: "id"
          |      type: "long"
          |""".stripMargin
      )
      withEnvs("SL_ROOT" -> root.pathAsString, "SL_ENV" -> "") {
        val model = build()(settings)
        model.nodes("external:fresh.inherits").freshness shouldBe
        Some(Freshness(Some("1 day"), Some("2 days")))
        model.nodes("external:fresh.own").freshness shouldBe
        Some(Freshness(Some("3 hours"), Some("6 hours")))
        model.nodes("external:refdata.fx_rates").freshness shouldBe None
      }
    } finally root.delete(swallowIOExceptions = true)
  }

  "declaredSqlType" should "use the Spark JDBC dialect type on postgresql and redshift" in withFixture {
    implicit settings =>
      val sh = settings.schemaHandler()
      def sqlType(tpe: String, engine: String) =
        ModelBuilder.declaredSqlType(TableAttribute("c", tpe), engine, sh)
      // The built-in types map `postgres`, not `postgresql`: core falls back to Spark's dialect
      sqlType("long", "postgresql") shouldBe Some("BIGINT")
      sqlType("int", "postgresql") shouldBe Some("BIGINT")
      sqlType("string", "postgresql") shouldBe Some("TEXT")
      sqlType("decimal", "postgresql") shouldBe Some("NUMERIC(38,9)")
      sqlType("double", "postgresql") shouldBe Some("FLOAT8")
      sqlType("boolean", "postgresql") shouldBe Some("BOOLEAN")
      sqlType("date", "postgresql") shouldBe Some("DATE")
      // Spark 3.5's PostgresDialect has no timestamp mapping and falls back to the common
      // TIMESTAMP (Spark 4 maps it to TIMESTAMP WITH TIME ZONE)
      sqlType("timestamp", "postgresql") shouldBe Some("TIMESTAMP")
      sqlType("long", "redshift") shouldBe Some("BIGINT")
      sqlType("string", "redshift") shouldBe Some("TEXT")
  }

  it should "use the Spark SQL type on spark" in withFixture { implicit settings =>
    val sh = settings.schemaHandler()
    def sqlType(tpe: String) = ModelBuilder.declaredSqlType(TableAttribute("c", tpe), "spark", sh)
    sqlType("long") shouldBe Some("BIGINT")
    sqlType("string") shouldBe Some("STRING")
    sqlType("decimal") shouldBe Some("DECIMAL(38,9)")
    sqlType("timestamp") shouldBe Some("TIMESTAMP")
    sqlType("date") shouldBe Some("DATE")
  }

  it should "keep the ddlMapping of the engine on duckdb, bigquery and snowflake" in withFixture {
    implicit settings =>
      val sh = settings.schemaHandler()
      def sqlType(tpe: String, engine: String) =
        ModelBuilder.declaredSqlType(TableAttribute("c", tpe), engine, sh)
      sqlType("long", "duckdb") shouldBe Some("BIGINT")
      sqlType("decimal", "duckdb") shouldBe Some("DECIMAL(38,9)")
      sqlType("long", "bigquery") shouldBe Some("INT64")
      sqlType("string", "snowflake") shouldBe Some("STRING")
  }

  it should "preserve decimal fractional digits in DuckDB" in withFixture { implicit settings =>
    val sqlType = ModelBuilder
      .declaredSqlType(TableAttribute("amount", "decimal"), "duckdb", settings.schemaHandler())
      .get
    scala.util.Using.resource(java.sql.DriverManager.getConnection("jdbc:duckdb:")) { connection =>
      scala.util.Using.resource(connection.createStatement()) { statement =>
        statement.execute(s"CREATE TABLE amounts (amount $sqlType)")
        statement.execute("INSERT INTO amounts VALUES (0.123456789)")
        scala.util.Using.resource(statement.executeQuery("SELECT amount FROM amounts")) { result =>
          result.next() shouldBe true
          result.getBigDecimal(1).compareTo(new java.math.BigDecimal("0.123456789")) shouldBe 0
        }
      }
    }
  }

  "column" should "flag ignored attributes only" in withFixture { implicit settings =>
    val builder = ModelBuilder(settings.schemaHandler())
    def col(attr: TableAttribute) =
      builder.column(attr, Nil, Some("duckdb"), DocBlocks(Map.empty))._1
    col(TableAttribute("raw", "string", ignore = Some(true))).ignore shouldBe Some(true)
    col(TableAttribute("kept", "string", ignore = Some(false))).ignore shouldBe None
    col(TableAttribute("plain", "string")).ignore shouldBe None
  }

  it should "leave the SQL type of an array leaf unknown except on Spark" in withFixture {
    implicit settings =>
      val builder = ModelBuilder(settings.schemaHandler())
      def sqlType(attr: TableAttribute, engine: String) =
        builder.column(attr, Nil, Some(engine), DocBlocks(Map.empty))._1.sqlType
      val tags = TableAttribute("tags", "string", array = Some(true))
      List("duckdb", "bigquery", "snowflake", "postgresql", "redshift").foreach { engine =>
        withClue(engine) { sqlType(tags, engine) shouldBe None }
      }
      sqlType(tags, "spark") shouldBe Some("ARRAY<STRING>")
      sqlType(TableAttribute("name", "string"), "duckdb") shouldBe Some("VARCHAR")
  }
}
