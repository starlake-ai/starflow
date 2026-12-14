package ai.starlake.job.transform

import ai.starlake.config.{DatasetArea, Settings}
import ai.starlake.core.utils.StringUtils
import ai.starlake.extract.{
  ExtractBigQuerySchema,
  ExtractSchemaCmd,
  ExtractSchemaConfig,
  TablesExtractConfig
}
import ai.starlake.job.metrics.{
  BigQueryExpectationAssertionHandler,
  ExpectationAssertionHandler,
  ExpectationReport,
  ExpectationsFailedBeforeCommitException
}
import ai.starlake.job.sink.bigquery.*
import ai.starlake.schema.handlers.{SchemaHandler, StorageHandler}
import ai.starlake.schema.model.*
import ai.starlake.sql.SQLUtils
import ai.starlake.utils.Formatter.RichFormatter
import ai.starlake.utils.conversion.{BigQueryNativeSchema, BigQueryUtils}
import ai.starlake.utils.{JobResult, Utils}
import com.google.cloud.bigquery.{
  Field,
  LegacySQLTypeName,
  Schema as BQSchema,
  StandardTableDefinition,
  Table,
  TableDefinition,
  TableId
}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.StructType

import java.sql.Timestamp
import java.time.Instant
import java.util.Locale
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try}

/** BigQueryAutoTask executes SQL transformations natively on Google BigQuery.
  *
  * ==Overview==
  * This task type executes SQL directly on BigQuery using the BigQuery API, without requiring a
  * Spark cluster. This is more efficient for:
  *   - Large-scale transformations on BigQuery data
  *   - MERGE/SCD2 operations (native BigQuery MERGE is faster)
  *   - Interactive queries with pagination
  *
  * ==Key Features==
  *   - Native BigQuery SQL execution (no Spark overhead)
  *   - Support for all BigQuery write strategies (APPEND, OVERWRITE, MERGE, SCD2)
  *   - Row-Level Security (RLS) policy management
  *   - Schema synchronization with YAML definitions
  *   - Dry-run mode for cost estimation
  *   - Pagination for interactive query results
  *
  * ==Write Strategies==
  *   - '''APPEND''': INSERT INTO ... SELECT ...
  *   - '''OVERWRITE''': CREATE OR REPLACE TABLE ... AS SELECT ...
  *   - '''MERGE''': MERGE INTO ... USING ... ON ... WHEN MATCHED/NOT MATCHED
  *   - '''SCD2''': Slowly Changing Dimension Type 2 with start/end timestamps
  *
  * ==Authentication==
  * Supports OAuth access tokens for user-context authentication, or uses default service account
  * credentials when no token is provided.
  *
  * @param dryRun
  *   If true, validates the query without executing (for cost estimation)
  */
class BigQueryAutoTask(
  appId: Option[String],
  taskDesc: AutoTaskInfo,
  commandParameters: Map[String, String],
  interactive: Option[String],
  truncate: Boolean,
  test: Boolean,
  logExecution: Boolean,
  accessToken: Option[String] = None,
  resultPageSize: Int,
  resultPageNumber: Int,
  dryRun: Boolean,
  scheduledDate: Option[String],
  syncSchema: Boolean
)(implicit settings: Settings, storageHandler: StorageHandler, schemaHandler: SchemaHandler)
    extends AutoTask(
      appId,
      taskDesc,
      commandParameters,
      interactive,
      test,
      logExecution,
      truncate,
      resultPageSize,
      resultPageNumber,
      accessToken,
      None,
      scheduledDate,
      syncSchema
    ) {

  private lazy val bqSink: BigQuerySink = taskDesc.sink
    .map(_.getSink())
    .getOrElse(BigQuerySink(connectionRef = Some(sinkConnectionRef))) match {
    case bq: BigQuerySink => bq
    case other =>
      throw new IllegalStateException(
        s"BigQueryAutoTask requires BigQuerySink but got ${other.getClass.getSimpleName}"
      )
  }

  private lazy val originalTargetTableId = BigQueryJobBase
    .extractProjectDatasetAndTable(
      taskDesc.getDatabase(),
      taskDesc.domain,
      taskDesc.table,
      sinkOptions.get("projectId").orElse(settings.appConfig.getDefaultDatabase())
    )

  private lazy val dataBranch: Option[String] = schemaHandler.dataBranch(sinkConnection.options)

  private lazy val targetTableId: TableId =
    dataBranch match {
      case Some(branchName) =>
        val projectId = Option(originalTargetTableId.getProject)
          .getOrElse(
            BigQueryJobBase.projectId(sinkOptions.get("projectId"), taskDesc.getDatabase())
          )
        val branchTableId = TableId.of(projectId, branchName, originalTargetTableId.getTable)
        logger.info(
          s"Branch '$branchName' active: redirecting target from ${BigQueryJobBase
              .getBqTableForNative(originalTargetTableId)} to ${BigQueryJobBase.getBqTableForNative(branchTableId)}"
        )
        branchTableId
      case None => originalTargetTableId
    }

  lazy val fullTableName: String = BigQueryJobBase.getBqTableForNative(targetTableId)

  /** Prepare branch context with source table cloning. Called from runBQ() when the SQL is
    * available.
    */
  private def prepareBranchContext(sql: String): Option[BigQueryBranchHandler.BranchContext] =
    dataBranch.map { branchName =>
      val bqService = BigQueryJobBase.bigquery(
        connectionRef = Some(sinkConnectionRef),
        accessToken = accessToken,
        outputDatabase = taskDesc.getDatabase()
      )
      val location = sinkConnection.options.getOrElse(
        "location",
        throw new Exception("location is required for BigQuery branching")
      )
      BigQueryBranchHandler.prepareBranch(
        branchName,
        bqService,
        originalTargetTableId,
        sql,
        location,
        sinkConnection.options
      )
    }

  /** The target table's actual column names, or Nil when the table cannot be described. Used only
    * to enrich error messages; never throws.
    */
  private def bqTargetColumns(): List[String] =
    Try {
      bqNativeJob(bigQuerySinkConfig, "ignore sql", Some(settings.appConfig.shortJobTimeoutMs))
        .getBQSchema(targetTableId)
        .getFields
        .asScala
        .map(_.getName)
        .toList
    }.getOrElse(Nil)

  private def targetTableExists: Boolean =
    bqNativeJob(bigQuerySinkConfig, "ignore sql", Some(settings.appConfig.shortJobTimeoutMs))
      .tableExists(
        taskDesc.getDatabase(),
        taskDesc.domain,
        taskDesc.table
      )

  override def tableExists: Boolean = {
    val tableExists = targetTableExists

    if (!tableExists && taskDesc._auditTableName.isDefined) {
      createAuditTable()
    } else
      tableExists
  }

  def createAuditTable(): Boolean = {
    // Table not found and it is an table in the audit schema defined in the reference-connections.conf file  Try to create it.
    logger.info(s"Table ${taskDesc.table} not found in ${taskDesc.domain}")
    val entry = taskDesc._auditTableName.getOrElse(
      throw new Exception(
        s"audit table for output ${taskDesc.table} is not defined in engine $jdbcSinkEngineName"
      )
    )
    val scriptTemplate = jdbcSinkEngine.tables(entry).createSql

    val script = scriptTemplate.richFormat(
      Map("table" -> fullTableName, "writeFormat" -> settings.appConfig.defaultWriteFormat),
      Map.empty
    )
    val thisSettings = settings
    val bqJob = new BigQueryJobBase {
      val settings: Settings = thisSettings
      override def cliConfig: BigQueryLoadConfig = new BigQueryLoadConfig(
        connectionRef = Some(taskDesc.getRunConnectionRef()(settings)),
        outputDatabase = None,
        accessToken = accessToken
      )
    }
    bqJob.getOrCreateDataset(None, Some(taskDesc.domain))
    // Processes starting together all create the table: the rate limit of table updates can refuse
    // the statement of one of them once another has created it
    bqNativeJob(bigQuerySinkConfig, script, Some(settings.appConfig.shortJobTimeoutMs))
      .runBigQueryJob()
      .isSuccess || targetTableExists
  }

  private val bigQuerySinkConfig: BigQueryLoadConfig = {
    BigQueryLoadConfig(
      connectionRef = Some(sinkConnectionRef),
      outputTableId = Some(targetTableId),
      createDisposition = createDisposition,
      writeDisposition = if (truncate) "WRITE_TRUNCATE" else writeDisposition,
      outputPartition = bqSink.getPartitionColumn(),
      outputClustering = bqSink.clustering.getOrElse(Nil),
      days = bqSink.days,
      requirePartitionFilter = bqSink.requirePartitionFilter.getOrElse(false),
      rls = taskDesc.rls,
      engine = Engine.BQ,
      acl = taskDesc.acl,
      materialization = taskDesc.sink
        .flatMap(_.getSink() match {
          case bq: BigQuerySink => bq.materialization
          case _                => None
        })
        .getOrElse(Materialization.TABLE),
      enableRefresh = bqSink.enableRefresh,
      refreshIntervalMs = bqSink.refreshIntervalMs,
      attributesDesc = taskDesc.attributes,
      outputTableDesc = taskDesc.comment,
      outputDatabase = taskDesc.getDatabase(),
      accessToken = accessToken
    )
  }

  private[transform] def bqNativeJob(
    config: BigQueryLoadConfig,
    sql: String,
    jobTimeoutMs: Option[Long] = None
  ): BigQueryNativeJob = {
    val toUpperSql = sql.toUpperCase()
    new BigQueryNativeJob(
      config,
      sql,
      this.resultPageSize,
      jobTimeoutMs.orElse(taskDesc.taskTimeoutMs)
    )
  }

  private def runSqls(sqls: List[String]): List[Try[BigQueryJobResult]] = {
    sqls.map { req =>
      bqNativeJob(bigQuerySinkConfig, req).runBigQueryJob()
    }
  }
  def runOnDFOnLoad(loadedDF: DataFrame, sparkSchema: Option[StructType]): Try[JobResult] = {
    runBQ(Some(loadedDF), sparkSchema)
  }

  def runNative(): Try[JobResult] = {
    runBQ(None, None)
  }

  def build(): Map[String, Any] = {
    Map.empty
  }

  def runNativeOnLoad(sparkSchema: StructType): Try[JobResult] = {
    runBQ(None, Some(sparkSchema))
  }

  /** True when one of the task's own presql statements creates its target table, so that the main
    * SQL must be planned against an existing table whatever the state before the script (#1803).
    * Views, materialized views, audit tables, unparsed SQL and data branches keep the probe-based
    * plan.
    */
  private def presqlCreatesTarget: Boolean = {
    val userPresql = preSql.drop(testInitSqls.length)
    val createsTarget =
      userPresql.nonEmpty &&
      dataBranch.isEmpty && // presql and main SQL may then be rewritten to different tables
      BigQueryAutoTask.plannedFromPresql(
        taskDesc.parseSQL.getOrElse(true),
        taskDesc._auditTableName.isDefined,
        resolveMaterializedView()
      ) && BigQueryAutoTask.presqlCreatesTable(
        userPresql,
        Option(originalTargetTableId.getProject),
        originalTargetTableId.getDataset,
        originalTargetTableId.getTable
      )
    if (createsTarget)
      logger.info(s"Presql creates $fullTableName: main SQL planned against an existing table")
    createsTarget
  }

  private def runPrePostSql(prePostSql: List[String]): Option[Failure[JobResult]] = {
    val sqlResult: List[Try[JobResult]] = runSqls(prePostSql)
    sqlResult.foreach(Utils.logFailure(_, logger))
    sqlResult.find(_.isFailure).map(_.asInstanceOf[Failure[JobResult]])

  }

  /** Main BigQuery execution method.
    *
    * ==Execution Modes==
    *   1. '''Native Mode''' (loadedDF = None): Builds and executes SQL entirely in BigQuery 2.
    *      '''Spark Mode''' (loadedDF = Some): Uses Spark DataFrame, writes via BQ connector
    *
    * ==Processing Flow==
    *   1. Build the main SQL (with variable substitution and transpilation) 2. Execute pre-SQL
    *      statements 3. Handle sharding if configured (multi-partitioning) 4. Execute main SQL or
    *      write DataFrame 5. Apply schema updates if needed 6. Execute post-SQL statements 7. Apply
    *      Row-Level Security policies
    *
    * @param loadedDF
    *   Optional Spark DataFrame (None for native BQ execution)
    * @param sparkSchema
    *   Optional Spark schema for type mapping
    */
  private def runBQ(
    loadedDF: Option[DataFrame],
    sparkSchema: Option[StructType]
  ): Try[JobResult] = {

    // Builds the main SQL statement, handling both native and Spark modes
    def mainSql(
      tableExistsForcedValue: Option[Boolean] = None,
      templateVariables: Map[String, Any] = Map.empty
    ): String = {
      val targetSQL =
        if (loadedDF.isEmpty) {
          // We are in native mode (no Spark Dataframe)
          // We build the query
          // This will not return  alter table to add/remove columns if needed + the main sql transpiled to insert/update/create/merge
          buildAllSQLQueriesMerged(
            None,
            tableExistsForcedValue,
            forceNative = true,
            templateVariables
          )
        } else {
          // We are in Spark mode, we just need to substitute the variables in the main SQL
          // We do not rewrite it with insert/update/create/merge as we will use the spark dataframe write capabilities
          val mainSql: String = sqlSubst()
          mainSql
        }
      val trimmedSQL = targetSQL.trim()
      // Because if we have two ';' BQ fails
      if (trimmedSQL.endsWith(";")) trimmedSQL.dropRight(1) else trimmedSQL
    }

    val config = bigQuerySinkConfig

    Utils.printOut(s"""
     |Table: $fullTableName
     |Connection: ${sinkConnectionRef}(${taskDesc.getSinkConnectionType()})
     |""".stripMargin)

    val start = Timestamp.from(Instant.now())
    if (truncate) {
      // nothing to do, config is created with write_truncate in that case
    }

    // The expectations that the script checked before its commit, with their reports (#1976)
    var checkedBeforeCommit: List[(ExpectationItem, ExpectationReport)] = Nil

    val jobResult: Try[JobResult] =
      interactive match {
        case None =>
          // It's a batch job not a interactive query,
          // we need to transpile the query into and insert/update/create / merge statement
          val jobResult: Try[JobResult] =
            loadedDF match {
              case Some(df) => // We are running Spark to load/transform the dataframe
                val presqlResultError = runPrePostSql(preSql)
                val runResult =
                  presqlResultError match {
                    case Some(fail) => fail
                    case None =>
                      bqSink.sharding match {
                        case Some(shardColumns) =>
                          // We are sharding the data ((Multi partitioning in BigQuery)
                          // We run the presql once before sharding
                          // presql succeeded or empty
                          val allResult =
                            // We apply the schema on each shard
                            df.select(shardColumns.head, shardColumns.tail: _*)
                              .distinct()
                              .collect()
                              .map { row =>
                                val shard =
                                  row.toSeq
                                    .map(Option(_).map(_.toString).getOrElse("null"))
                                    .mkString("_")
                                logger.info(s"Processing shard $shard")
                                // We update the schema for each shard in case the schema evolved (each shard => different table)
                                updateBigQueryTableSchema(
                                  incomingSparkSchema = sparkSchema,
                                  createIfAbsent = true,
                                  sharding = Some(shard)
                                )
                                val shardHead = shardColumns.head
                                val shardTail = shardColumns.tail
                                val conditions = shardTail
                                  .map { shardColumn =>
                                    df(shardColumn) === row.getAs(shardColumn)
                                  }
                                  .foldLeft(df(shardHead) === row.getAs(shardHead))(_ && _)

                                // We save the dataframe filtered on the shard values
                                val result = saveDF(df.filter(conditions), Some(shard))
                                logger.info(s"Finished processing shard $shard with result $result")
                                result
                              }
                          val failure = allResult.find(_.isFailure)
                          // All writes should succeed otherwise we return the first failure
                          failure.getOrElse(allResult.head)
                        case None =>
                          // No sharding, we need to update a single table schema
                          updateBigQueryTableSchema(
                            incomingSparkSchema = sparkSchema,
                            createIfAbsent = true,
                            sharding = None
                          )
                          // No shard just a single table to update
                          val saveResult = saveDF(df, None)
                          saveResult
                      }
                  }
                runResult match {
                  case Failure(_) =>
                    runResult
                  case Success(_) =>
                    val postSqlResultError = runPrePostSql(postSql)
                    postSqlResultError.getOrElse(runResult)
                }

              case None =>
                // We are in native mode (no Spark Dataframe)
                bqSink.sharding match {
                  case Some(shardColumns) =>
                    val presqlResultError = runPrePostSql(preSql)
                    presqlResultError match {
                      case Some(fail) => fail
                      case None       => // presql succeeded or empty
                        // We are sharding the data ((Multi partitioning in BigQuery) using native bigquery job
                        // TODO Check that we are in the second step of the load
                        val shardsQuery =
                          "SELECT DISTINCT " +
                          shardColumns.mkString(", ") +
                          " FROM (" + taskDesc.sql + ")"
                        val res = bqNativeJob(
                          config,
                          shardsQuery
                        ).runBigQueryJob(dryRun = dryRun, pageSize = Some(1000))

                        // We get all the distinct values for the shard columns
                        val uniqueValues =
                          res.map { bqRes =>
                            val uniqueValues =
                              bqRes.tableResult
                                .map { rows =>
                                  val values = rows.iterateAll().asScala.toList.map { row =>
                                    row
                                      .iterator()
                                      .asScala
                                      .toList
                                      .map(x =>
                                        Option(x.getValue())
                                          .map(it =>
                                            StringUtils
                                              .replaceNonAlphanumericWithUnderscore(it.toString)
                                          )
                                          .getOrElse("null")
                                      )
                                  }
                                  values
                                }
                                .getOrElse(Nil)
                            uniqueValues
                          }
                        val runResult =
                          uniqueValues match {
                            case Success(values) =>
                              val allResult = values.map { shardValue =>
                                logger.info(s"Processing shard $shardValue")
                                val shardHead = shardColumns.head
                                val sharValueHead = shardValue.head
                                val shardValueTail = shardValue.tail
                                val shardTail = shardColumns.tail
                                val conditions = shardTail.zipWithIndex
                                  .map { case (shardColumn, index) =>
                                    s"$shardColumn = '${shardValueTail(index)}'"
                                  }
                                  .foldLeft(s"$shardHead = '$sharValueHead'")(_ + " AND " + _)
                                val shardSql = s"SELECT * FROM (${taskDesc.sql}) WHERE $conditions"
                                // We get the table names from the shard values and
                                // we update the schema for each shard in case the schema evolved (each shard => different table)
                                // The code below means that we do not support schema evolution in native mode since we assume that
                                // the incoming schema is provided by the caller
                                updateBigQueryTableSchema(
                                  incomingSparkSchema = sparkSchema,
                                  createIfAbsent = true,
                                  sharding = Some(shardValue.mkString("_"))
                                )
                                val resultApplyCLS = saveNative(config, shardSql)
                                logger.info(
                                  s"Finished processing shard $shardValue with result $resultApplyCLS"
                                )
                                resultApplyCLS
                              }
                              allResult.find(_.isFailure).getOrElse(allResult.head)
                            case Failure(e) =>
                              Failure(e)
                          }
                        runResult match {
                          case Failure(_) =>
                            runResult
                          case Success(_) =>
                            val postSqlResultError = runPrePostSql(postSql)
                            postSqlResultError.getOrElse(runResult)
                        }
                    }

                  case None =>
                    // No Spark, No shard just native SQL job in bigquery
                    // We need to infer the incoming schema from the sql query if the schema is not specified
                    // We have the schema only in load mode.
                    // For transform, this is done in the main() function during the call to buildALlSQLQueries
                    updateBigQueryTableSchema(
                      incomingSparkSchema = sparkSchema,
                      createIfAbsent = true,
                      sharding = None
                    )
                    // The presql runs inside the same script as the main SQL, so an existence probe
                    // taken before the script is stale when the presql creates the target: the CTAS
                    // it plans collides with the presql's CREATE (#1803). Plan against the table the
                    // presql is about to create instead.
                    val tableExistsForcedValue = if (presqlCreatesTarget) Some(true) else None
                    val beforeCommit = scriptExpectations()
                    beforeCommit.flatMap(_.renderFailures) match {
                      case Some(reports) =>
                        // Checked before anything is written
                        Failure(failedBeforeCommit(reports, "Nothing is written."))
                      case None =>
                        val targetExists =
                          beforeCommit.map(_ => tableExistsForcedValue.getOrElse(tableExists))
                        val main = mainSql(
                          targetExists.orElse(tableExistsForcedValue),
                          beforeCommit
                            .map(BigQueryAutoTask.ExpectationsCheckVariable -> _.check)
                            .toMap
                        )
                        val checked = for {
                          expectations <- beforeCommit
                          exists       <- targetExists
                          script       <- withExpectationsCheck(main, expectations.check, exists)
                        } yield {
                          markCheckedBeforeCommit(expectations.expectations)
                          expectations -> script
                        }
                        val allSql = BigQueryAutoTask.nativeScript(
                          preSql,
                          checked.map { case (_, script) => script }.getOrElse(main),
                          postSql
                        )
                        val finalSql = prepareBranchContext(taskDesc.getSql()) match {
                          case Some(ctx) =>
                            logger.info(
                              s"Branch: rewriting native SQL with ${ctx.tableMappings.size} table mappings"
                            )
                            BigQueryBranchHandler.rewriteSql(allSql, ctx.tableMappings)
                          case None => allSql
                        }
                        (saveNative(config, finalSql), checked) match {
                          case (Success(result), Some((expectations, _))) =>
                            checkedBeforeCommit = expectations.passed
                            Success(result)
                          case (Failure(error), Some((expectations, _))) =>
                            expectations.failed(error) match {
                              case Some(reports) =>
                                val undone = !BigQueryAutoTask.writeNotUndone(error)
                                // The presql statements of the script are not rolled back
                                if (undone && preSql.isEmpty) markTargetNotWritten()
                                val outcome =
                                  (undone, targetExists.contains(false)) match {
                                    case (true, true)  => "The table that it created is dropped."
                                    case (true, false) => "The write is rolled back."
                                    case (false, true) =>
                                      "The table that it created could not be dropped."
                                    case (false, false) => "The write could not be rolled back."
                                  }
                                Failure(failedBeforeCommit(reports, outcome, Some(error)))
                              case None => Failure(error)
                            }
                          case (result, None) => result
                        }
                    }
                }
            }

          jobResult.recover { case e =>
            Utils.logException(logger, e)
            throw e
          }

          // We execute assertions only on success
          val checkedResult = jobResult.map { result =>
            // A dry run has written nothing
            if (!dryRun) checkExpectations(checkedBeforeCommit)
            result
          }
          checkedResult match {
            case Success(_) =>
              // Neither the result of a Spark write, which has no count, nor an audit row that
              // cannot be written fails a task that wrote its table
              checkedResult map { jobResult =>
                val end = Timestamp.from(Instant.now())
                val jobResultCount =
                  jobResult.asInstanceOf[BigQueryJobResult].tableResult.map(_.getTotalRows)
                if (logExecution)
                  jobResultCount.foreach(logAuditSuccess(start, end, _, test))
              }
              Try {
                val isTableInAuditDomain =
                  taskDesc.domain == settings.appConfig.audit.getDomain()
                if (isTableInAuditDomain) {
                  logger.info(
                    s"Table ${taskDesc.domain}.${taskDesc.table} is in audit domain, skipping schema extraction"
                  )
                } else {
                  if (settings.appConfig.autoExportSchema) {
                    val config = ExtractSchemaConfig(
                      external = true,
                      outputDir = Some(DatasetArea.external.toString),
                      tables = s"${taskDesc.domain}.${taskDesc.table}" :: Nil,
                      connectionRef = Some(sinkConnectionRef),
                      accessToken = accessToken
                    )
                    ExtractSchemaCmd.run(config, schemaHandler)
                  }
                }
              } match {
                case Success(_) =>
                  logger.info(
                    s"Successfully wrote domain ${taskDesc.domain}.${taskDesc.table} to ${DatasetArea.external}"
                  )
                case Failure(e) =>
                  logger.warn(
                    s"Failed to write domain ${taskDesc.domain} to ${DatasetArea.external}"
                  )
                  logger.warn(Utils.exceptionAsString(e))
              }
              checkedResult
            case Failure(err) =>
              val end = Timestamp.from(Instant.now())
              // After a successful write, a failure comes from an expectation, not from the schema
              val enriched = err match {
                case _ if jobResult.isSuccess                   => err
                case _: ExpectationsFailedBeforeCommitException => err
                case _ => enrichWithSchemaSyncHint(bqTargetColumns(), err)
              }
              logAuditFailure(start, end, enriched, test)
              Failure(enriched)
          }

        case Some(_) =>
          // interactive query, we limit the number of rows to maxInteractiveRecords
          val limitSql = limitQuery(mainSql(), resultPageSize, resultPageNumber)
          val res = bqNativeJob(
            config,
            limitSql
          ).runBigQueryJob(dryRun = dryRun, pageSize = Some(1000))

          res.foreach { _ =>
            if (settings.appConfig.autoExportSchema) {
              Try {
                if (!taskDesc.getSql().startsWith("DESCRIBE ")) {
                  SQLUtils.extractTableNames(sqlSubst()).foreach { domainAndTableName =>
                    val components =
                      SQLUtils.unquoteAgressive(domainAndTableName.split("\\.").toList)
                    if (components.size == 2) {
                      val domainName = components(0)
                      val tableName = components(1)
                      val slFile =
                        new Path(new Path(DatasetArea.external, domainName), s"$tableName.sl.yml")
                      if (!storageHandler.exists(slFile)) {
                        val config =
                          TablesExtractConfig(tables = Map(domainName -> List(tableName)))
                        ExtractBigQuerySchema.extractAndSaveToExternal(config, schemaHandler)
                      }
                    }
                  }
                }
              } match {
                case Success(_) =>
                case Failure(e) =>
                  logger.warn(Utils.exceptionAsString(e))
              }
            }
          }
          res
      }

    Utils.logFailure(jobResult, logger)

    // We execute the post statements even if the main statement failed
    // We may be doing some cleanup here.

  }

  override protected def expectationAssertionHandler: ExpectationAssertionHandler =
    new BigQueryExpectationAssertionHandler(
      bqNativeJob(
        bigQuerySinkConfig,
        "",
        taskDesc.taskTimeoutMs
      )
    )

  /** @return
    *   the expectations that the script of the task checks before its commit (#1976), if any: none
    *   on a dry run, which writes nothing, nor for a view or a task whose SQL is not parsed, whose
    *   statements cannot run in a transaction. Their expectations run after the write.
    */
  private def scriptExpectations(): Option[ScriptExpectations] =
    if (dryRun || expectationsBeforeCommit.isEmpty) None
    else if (
      resolveMaterializedView() != Materialization.TABLE || !taskDesc.parseSQL.getOrElse(true)
    ) {
      warnNotCheckedBeforeCommit("A view, or a task whose SQL is not parsed")
      None
    } else Some(new ScriptExpectations(expectationsBeforeCommit))

  private def warnNotCheckedBeforeCommit(reason: String): Unit =
    logger.warn(
      s"The write of $fullTableName cannot check its expectations before its commit: they run after it. $reason"
    )

  /** The expectations that the script of the task checks before its commit (#1976), with their
    * queries
    */
  private class ScriptExpectations(val expectations: List[ExpectationItem]) {
    private val job =
      expectationJob(expectations, expectationAssertionHandler, interactive = false)

    private val queries: List[Try[String]] = expectations.map(job.renderQuery)

    /** The reports of the expectations whose query cannot be rendered, if any */
    def renderFailures: Option[List[ExpectationReport]] =
      if (queries.forall(_.isSuccess)) None
      else
        Some(expectations.zip(queries).collect { case (expectation, Failure(error)) =>
          job.report(expectation, None, Failure(error))
        })

    lazy val check: String = BigQueryAutoTask.expectationsCheck(queries.map(_.get))

    /** The reports of the expectations, once the script committed: they all returned 0 */
    def passed: List[(ExpectationItem, ExpectationReport)] =
      expectations.zip(queries).map { case (expectation, query) =>
        expectation -> job.report(expectation, query.toOption, Success(0))
      }

    /** @return
      *   the reports of the expectations, from the error that the script raised when one of them
      *   failed, or None when the error does not come from them
      */
    def failed(error: Throwable): Option[List[ExpectationReport]] =
      BigQueryAutoTask.expectationResults(error).map { values =>
        if (values.size == expectations.size)
          expectations.zip(queries).zip(values).map { case ((expectation, query), value) =>
            val result =
              if (value.startsWith(BigQueryAutoTask.ExpectationQueryError))
                Failure(new Exception(value.stripPrefix(BigQueryAutoTask.ExpectationQueryError)))
              else
                // As the values that BigQueryExpectationAssertionHandler reads
                Success(
                  Try(ExpectationAssertionHandler.result(new java.math.BigDecimal(value)))
                    .getOrElse(Integer.MIN_VALUE)
                )
            job.report(expectation, query.toOption, result)
          }
        else
          expectations.zip(queries).map { case (expectation, query) =>
            job.report(expectation, query.toOption, Failure(error))
          }
      }
  }

  /** @return
    *   the script of the write with the check of the expectations before its commit, or None when
    *   the write cannot check them: a template that runs a transaction without the check. The
    *   expectations then run after the write.
    */
  private def withExpectationsCheck(
    mainSql: String,
    check: String,
    targetExists: Boolean
  ): Option[String] = {
    val script =
      BigQueryAutoTask.withExpectationsCheck(mainSql, check, fullTableName, !targetExists)
    if (script.isEmpty)
      warnNotCheckedBeforeCommit(
        s"Its write-strategy template runs a transaction without rendering the ${BigQueryAutoTask.ExpectationsCheckVariable} variable before its COMMIT TRANSACTION"
      )
    script
  }

  private def sqlSubst(): String = {
    val sql = taskDesc.getSql()
    val mainSql = schemaHandler.substituteRefTaskMainSQL(
      sql,
      taskDesc.getRunConnection(),
      allVars
    )
    mainSql
  }

  private def saveNative(config: BigQueryLoadConfig, mainSql: String) = {
    val bqJob = bqNativeJob(
      config,
      mainSql
    )
    val result = bqJob.runBigQueryJob(dryRun = dryRun)
    // Its statements may have written the table even when they failed, as a script does
    if (bqJob.mayHaveWritten) markTargetWritten()
    result.map { job =>
      // A dry run leaves the access policies of the table as they are (#2063)
      if (dryRun) job
      else
        bqJob.applyRLSAndCLS() match {
          case Success(_) =>
            job
          case Failure(e) =>
            throw e
        }
    }
  }

  private def saveDF(source: DataFrame, shard: Option[String]): Try[JobResult] = {
    val sparkTargetTableId = BigQueryJobBase.extractProjectDatasetAndTable(
      this.taskDesc.getDatabase(),
      targetTableId.getDataset,
      targetTableId.getTable + shard
        .map("_" + StringUtils.replaceNonAlphanumericWithUnderscore(_))
        .getOrElse(""),
      sinkOptions.get("projectId").orElse(settings.appConfig.getDefaultDatabase())
    )
    dataBranch.foreach { branchName =>
      logger.info(
        s"Branch '$branchName' active: Spark writing to ${BigQueryJobBase.getBqTableForNative(sparkTargetTableId)}"
      )
    }
    val bqLoadConfig =
      BigQueryLoadConfig(
        connectionRef = Some(sinkConnectionRef),
        source = Right(source),
        outputTableId = Some(sparkTargetTableId),
        sourceFormat = settings.appConfig.defaultWriteFormat,
        createDisposition = createDisposition,
        writeDisposition = writeDisposition,
        outputPartition = bqSink.getPartitionColumn(),
        outputClustering = bqSink.clustering.getOrElse(Nil),
        days = bqSink.days,
        requirePartitionFilter = bqSink.requirePartitionFilter.getOrElse(false),
        rls = this.taskDesc.rls,
        acl = this.taskDesc.acl,
        starlakeSchema = None,
        // outputTableDesc = action.taskDesc.comment.getOrElse(""),
        attributesDesc = this.taskDesc.attributes,
        outputDatabase = this.taskDesc.database,
        accessToken = accessToken
      )
    val bqSparkJob =
      new BigQuerySparkJob(bqLoadConfig, None, this.taskDesc.comment, this.taskDesc.attributes)
    val result = bqSparkJob.run()
    if (bqSparkJob.rowsSaved) markTargetWritten()
    result.map { job =>
      bqSparkJob.applyRLSAndCLS() match {
        case Success(_) =>
          job
        case Failure(e) =>
          throw e
      }
    }
  }

  override def run(): Try[JobResult] = {
    runNative()
  }

  private def bqSchemaWithSCD2(
    incomingTableSchema: BQSchema,
    existingTableSchema: Option[BQSchema] = None
  ): BQSchema =
    BigQueryAutoTask.withSCD2Columns(incomingTableSchema, writeStrategy, existingTableSchema)

  /** Whether the target table requires a partition filter, for the OVERWRITE (#1938) and
    * OVERWRITE_BY_PARTITION templates, which turn the filter off around the statements that read
    * the table without filtering its partitions, and on again after them, failed or not (#1880). It
    * is read before the run, so that a retry of the script, after a failure to turn it on again,
    * still knows it. Absent when the table cannot be read: the templates then go by the sink.
    */
  override protected def strategyTemplateVariables(): Map[String, Any] =
    if (
      !Set(WriteStrategyType.OVERWRITE, WriteStrategyType.OVERWRITE_BY_PARTITION)
        .contains(writeStrategy.getEffectiveType())
    )
      Map.empty
    else {
      val job =
        bqNativeJob(bigQuerySinkConfig, "ignore sql", Some(settings.appConfig.shortJobTimeoutMs))
      // The table of the branch is cloned after the SQL is built
      List(targetTableId, originalTargetTableId).distinct.view
        .flatMap(tableId => job.getTable(tableId).toOption.flatMap(Option(_)))
        .headOption
        .map(table =>
          "tableRequirePartitionFilter" -> BigQueryAutoTask.requiresPartitionFilter(table).toString
        )
        .toMap
    }

  def buildACLQueries(): List[String] = {
    val tableId = BigQueryJobBase.extractProjectDatasetAndTable(
      taskDesc.getDatabase(),
      taskDesc.domain,
      taskDesc.table,
      sinkOptions.get("projectId").orElse(settings.appConfig.getDefaultDatabase())
    )
    BigQueryJobBase.buildACLQueries(tableId, taskDesc.acl)
  }

  override def buildConnection(): Map[String, String] = {
    val result = sinkConnection.asMap()
    taskDesc.getDatabase() match {
      case Some(db) =>
        result.updated("projectId", db)
      case None =>
        sinkConnection.options.get("projectId") match {
          case Some(db) =>
            result.updated("projectId", db)
          case None =>
            result
        }
    }
  }

  /** In BigQuery this function not only build the table schema SQL but also update the table schema
    * if the table already exists This is because we do not user later table creation statements in
    * BigQuery
    */
  override def buildTableSchemaSQL(
    incomingSchema: StructType,
    attributes: List[TableAttribute],
    tableName: String,
    syncStrategy: TableSync,
    createIfAbsent: Boolean
  ): (List[String], Boolean) = {
    updateBigQueryTableSchemaWith(
      Some(BigQueryUtils.bqSchema(incomingSchema)),
      createIfAbsent,
      attributes = attributes
    )
    (Nil, true)
  }

  /** Builds Row-Level Security (RLS) policy queries for BigQuery.
    *
    * ==RLS in BigQuery==
    * Row-Level Security allows restricting which rows users can see based on their identity. This
    * is implemented using BigQuery's ROW ACCESS POLICY.
    *
    * ==Processing Flow==
    *   1. CREATE OR REPLACE a policy for each RLS definition in the task, atomically. The policies
    *      that are no longer declared are dropped when they are applied to the table
    *      (`BigQueryJobBase.applyRLSAndCLS`)
    *
    * ==Grantee Types==
    *   - SA (Service Account): serviceAccount:name@project.iam.gserviceaccount.com
    *   - USER: user:email@domain.com
    *   - GROUP: group:group@domain.com
    *   - DOMAIN: domain:domain.com
    *
    * @return
    *   List of SQL statements to execute (CREATE OR REPLACE for each policy)
    */
  override def buildRLSQueries(): List[String] =
    BigQueryJobBase.buildRLSQueries(targetTableId, taskDesc.rls)

  def updateBigQueryTableSchema(
    incomingSparkSchema: Option[StructType],
    createIfAbsent: Boolean,
    sharding: Option[String] = None
  ): Unit =
    updateBigQueryTableSchemaWith(
      incomingSparkSchema.map(BigQueryUtils.bqSchema),
      createIfAbsent,
      sharding
    )

  /** Updates the schema of the target table to the incoming one, or creates the table. An update
    * that BigQuery refuses is logged as a warning. A dry run, as which a task is also compiled,
    * writes neither the dataset nor the table: it logs the columns that a run adds (#2063).
    * @param incomingSchema
    *   the BigQuery schema of the incoming data. An existing column that is nullable stays
    *   nullable, and one without type parameters stays without any.
    * @param attributes
    *   the attributes whose Spark types gave the incoming schema, to take the BigQuery types of
    *   their `ddlMapping` (#2063). Empty to keep the types of the incoming schema. The columns of
    *   those declared `ignore: true` are left as they are.
    */
  def updateBigQueryTableSchemaWith(
    incomingSchema: Option[BQSchema],
    createIfAbsent: Boolean,
    sharding: Option[String] = None,
    attributes: List[TableAttribute] = Nil
  ): Unit = {

    val bigqueryJob = bqNativeJob(bigQuerySinkConfig, "ignore sql")
    val dataset =
      if (dryRun) Success(())
      else bigqueryJob.getOrCreateDataset(taskDesc._dbComment).map(_ => ())
    dataset match {
      case Failure(exception) =>
        throw exception
      case Success(_) => // Dataset exists or created
        val tableId =
          BigQueryJobBase.extractProjectDatasetAndTable(
            taskDesc.getDatabase(),
            targetTableId.getDataset,
            taskDesc.table + sharding.map("_" + _).getOrElse(""),
            sinkOptions.get("projectId").orElse(settings.appConfig.getDefaultDatabase())
          )
        val tableName = BigQueryJobBase.getBqTableForNative(tableId)

        val tableExists = bigqueryJob.tableExists(tableId)
        incomingSchema.foreach { incomingSchema =>
          def finalSchema(existingSchema: BQSchema): BQSchema = {
            val synced = BigQueryAutoTask.syncedSchema(
              incomingSchema,
              attributes,
              existingSchema,
              schemaHandler
            )
            logger.whenInfoEnabled {
              logger.info("Final target table schema")
              logger.info(synced.toString)
            }
            bqSchemaWithSCD2(synced, Some(existingSchema))
          }
          if (tableExists && dryRun) {
            val dryRunMessage = s"Dry run: the schema of table $tableName is not updated"
            bigqueryJob
              .getTable(tableId)
              .flatMap(BigQueryAutoTask.addedColumns(_)(finalSchema)) match {
              case Success(Nil) => logger.info(dryRunMessage)
              case Success(columns) =>
                logger.info(
                  s"$dryRunMessage. A run would add the columns ${columns.mkString(", ")}"
                )
              case Failure(exception) =>
                logger.warn(
                  s"$dryRunMessage, and its update could not be built: ${exception.getMessage}"
                )
            }
          } else if (tableExists) {
            val updated = bigqueryJob.getTable(tableId).flatMap { table =>
              BigQueryAutoTask.updateSchema(table)(finalSchema)
            }
            updated.failed.foreach { exception =>
              // The task goes on with the table as it is
              logger.warn(
                s"The schema of table $tableName is not updated, neither with the new columns nor with the descriptions: ${exception.getMessage}"
              )
              logger.debug("Schema update failure", exception)
            }
          } else if (createIfAbsent && dryRun) {
            logger.info(s"Dry run: table $tableName is not created")
          } else if (createIfAbsent) {
            val sink = bqSink

            val partitionField = sink.getPartitionColumn().map { partitionField =>
              FieldPartitionInfo(
                partitionField,
                sink.days,
                sink.requirePartitionFilter.getOrElse(false)
              )
            }
            val clusteringFields = sink.clustering.flatMap { fields =>
              Some(ClusteringInfo(fields.toList))
            }
            val newSchema = bqSchemaWithSCD2(
              BigQueryAutoTask.createdSchema(incomingSchema, attributes, schemaHandler)
            )
            val tableInfo = TableInfo(
              tableId,
              taskDesc.comment,
              Some(newSchema),
              partitionField,
              clusteringFields
            )
            val targetTableId = sharding.map(_ => tableId)
            bigqueryJob.getOrCreateTable(tableInfo, None, targetTableId)
          }
        }
    }
  }
}

object BigQueryAutoTask {

  private val CreateTablePattern =
    """(?isU)^CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?((?:`[^`]+`|[\w\-]+)(?:\s*\.\s*(?:`[^`]+`|[\w\-]+))*)""".r.unanchored

  // BigQuery string literals ('...', "...", triple-quoted, with r/b prefixes) never hold a statement
  private val StringLiteral =
    "(?s)'''.*?'''|\"\"\".*?\"\"\"|'(?:\\\\.|[^'\\\\])*'|\"(?:\\\\.|[^\"\\\\])*\"".r

  private val HashComment = "#[^\\n]*".r

  private val BlockStart =
    """(?is)(?:BEGIN(?!\s+TRANSACTION\b)|IF|WHILE|LOOP|REPEAT|FOR|CASE)\b.*""".r

  private val BlockEnd = """(?is)(?:END|UNTIL)\b.*""".r

  /** Whether a task may have its main SQL planned from its presql: only when Starlake parses its
    * SQL and writes a table itself. Views and materialized views are always (re)created by the main
    * SQL, and audit tables are created from the engine's own DDL.
    */
  def plannedFromPresql(
    parseSQL: Boolean,
    isAuditTable: Boolean,
    materialization: Materialization
  ): Boolean =
    parseSQL && !isAuditTable &&
    materialization != Materialization.VIEW &&
    materialization != Materialization.MATERIALIZED_VIEW

  /** The top-level statements of the presql, with comments and string literals removed. Statements
    * nested in a scripting block (BEGIN, IF, LOOP, ...) are left out: they may not run.
    */
  private def topLevelStatements(presql: List[String]): List[String] = {
    val statements = presql
      .flatMap { entry =>
        val code = StringLiteral.replaceAllIn(SQLUtils.stripComments(entry), "''")
        HashComment.replaceAllIn(code, "").split(';').toList
      }
      .map(_.trim)
      .filter(_.nonEmpty)
    statements
      .foldLeft((0, List.empty[String])) { case ((depth, topLevel), statement) =>
        statement match {
          case BlockEnd()      => (math.max(depth - 1, 0), topLevel)
          case BlockStart()    => (depth + 1, topLevel)
          case _ if depth == 0 => (depth, statement :: topLevel)
          case _               => (depth, topLevel)
        }
      }
      ._2
      .reverse
  }

  /** True when a top-level presql statement is a `CREATE [OR REPLACE] TABLE [IF NOT EXISTS]` of
    * `[project.]domain.table`, backticked or not. Dataset and table names are case-sensitive, as in
    * BigQuery. TEMP, EXTERNAL and SNAPSHOT tables never match: their keyword sits before TABLE.
    *
    * @param project
    *   the project the target table resolves to, which a fully qualified name must equal
    */
  def presqlCreatesTable(
    presql: List[String],
    project: Option[String],
    domain: String,
    table: String
  ): Boolean = {
    def isTarget(name: String): Boolean =
      name.replace("`", "").split('.').map(_.trim).toList match {
        case List(ds, tbl) =>
          ds == domain && tbl == table
        case List(prj, ds, tbl) =>
          project.exists(prj.equalsIgnoreCase) && ds == domain && tbl == table
        case _ => false
      }
    topLevelStatements(presql).exists {
      case CreateTablePattern(name) => isTarget(name)
      case _                        => false
    }
  }

  /** The schema of the table of an SCD2 strategy, with the validity columns of the strategy:
    * `startTs` and `endTs`, or the global `scd2StartTimestamp` and `scd2EndTimestamp`. Each one is
    * added as a nullable column of its type, DATE or TIMESTAMP (#1885), when the schema does not
    * have it (#1878). Other strategies keep the schema.
    *
    * @param existingSchema
    *   the schema of the existing table. Its validity columns keep their definition, whatever the
    *   type that the strategy now gives them: a schema update cannot change the type of a column.
    *   Its global validity columns, which earlier versions added next to those of the strategy, are
    *   kept: a schema update cannot drop a column.
    */
  def withSCD2Columns(
    schema: BQSchema,
    strategy: WriteStrategy,
    existingSchema: Option[BQSchema] = None
  )(implicit settings: Settings): BQSchema =
    if (strategy.getEffectiveType() != WriteStrategyType.SCD2)
      schema
    else {
      val fields = schema.getFields.asScala.toList
      def lacks(fields: List[Field], column: String): Boolean =
        !fields.exists(_.getName.equalsIgnoreCase(column))
      val existingFields = existingSchema.toList.flatMap(_.getFields.asScala)
      val (startTs, endTs) = strategy.validityColumns()
      val (startType, endType) = strategy.validityColumnTypes()
      val validity = List(startTs -> startType, endTs -> endType)
        .filter(_._1.nonEmpty)
        .distinctBy(_._1.toLowerCase)
        .filter { case (column, _) => lacks(fields, column) }
        .map { case (column, primitiveType) =>
          existingFields.find(_.getName.equalsIgnoreCase(column)).getOrElse {
            val columnType =
              if (primitiveType == PrimitiveType.date) LegacySQLTypeName.DATE
              else LegacySQLTypeName.TIMESTAMP
            Field
              .newBuilder(column, columnType)
              .setMode(Field.Mode.NULLABLE)
              .build()
          }
        }
      val globals = List(settings.appConfig.scd2StartTimestamp, settings.appConfig.scd2EndTimestamp)
      val earlier = existingFields
        .filter(field => globals.exists(_.equalsIgnoreCase(field.getName)))
        .filter(field => lacks(fields ++ validity, field.getName))
      if (validity.isEmpty && earlier.isEmpty)
        schema
      else
        BQSchema.of((fields ++ validity ++ earlier).asJava)
    }

  /** The schema derived from the Spark types of the attributes of a task, with the BigQuery types
    * of their `ddlMapping`, as a native load has (#2063)
    * @param attributes
    *   the attributes of the schema, empty to keep it
    * @param existingSchema
    *   the schema of the table when it exists: a column that has the derived type or the mapped one
    *   keeps it
    */
  def typedSchema(
    schema: BQSchema,
    attributes: List[TableAttribute],
    existingSchema: Option[BQSchema],
    schemaHandler: SchemaHandler
  )(implicit settings: Settings): BQSchema =
    if (attributes.isEmpty)
      schema
    else
      BigQueryNativeSchema.patch(
        schema,
        attributes,
        _.getFinalName(),
        existingSchema,
        schemaHandler,
        settings.appConfig.bigqueryNativeSchemaFromDdlMapping,
        // It would log at each run that a column keeps its type, and to recreate it: the SELECT of
        // the task gives its type to the column
        log = false
      )

  /** The schema to update an existing table with: the incoming one, typed as its attributes and
    * made compatible with the existing one. The column of an ignored attribute is left as it is:
    * not added when the table lacks it, unchanged when the table has it.
    */
  def syncedSchema(
    incomingSchema: BQSchema,
    attributes: List[TableAttribute],
    existingSchema: BQSchema,
    schemaHandler: SchemaHandler
  )(implicit settings: Settings): BQSchema =
    withIgnoredColumns(
      BigQueryUtils.compatibleSchema(
        typedSchema(incomingSchema, attributes, Some(existingSchema), schemaHandler),
        existingSchema
      ),
      attributes,
      Some(existingSchema)
    )

  /** The schema to create a table with: the incoming one, typed as its attributes, without the
    * columns of the ignored ones
    */
  def createdSchema(
    incomingSchema: BQSchema,
    attributes: List[TableAttribute],
    schemaHandler: SchemaHandler
  )(implicit settings: Settings): BQSchema =
    withIgnoredColumns(
      typedSchema(incomingSchema, attributes, None, schemaHandler),
      attributes,
      None
    )

  /** The schema with the columns of the ignored attributes as the table has them, or without them
    * when it has not (#2063)
    */
  private def withIgnoredColumns(
    schema: BQSchema,
    attributes: List[TableAttribute],
    existingSchema: Option[BQSchema]
  ): BQSchema = {
    val ignored = AutoTask.ignoredColumns(attributes)
    if (ignored.isEmpty)
      schema
    else {
      def key(field: Field): String = field.getName.toLowerCase(Locale.ROOT)
      val existing = existingSchema.toList.flatMap(fieldsOf).map(field => key(field) -> field).toMap
      BQSchema.of(fieldsOf(schema).flatMap { field =>
        if (ignored.contains(key(field))) existing.get(key(field)) else Some(field)
      }.asJava)
    }
  }

  private def fieldsOf(schema: BQSchema): List[Field] =
    Option(schema.getFields).map(_.asScala.toList).getOrElse(Nil)

  /** The columns that an update of the schema of a table adds to it, the fields of its structs as
    * `struct.field`, none to a view: a dry run logs them (#2063)
    * @param newSchema
    *   the new schema, from the current one
    */
  def addedColumns(table: Table)(newSchema: BQSchema => BQSchema): Try[List[String]] =
    Try {
      table.getDefinition[TableDefinition] match {
        case definition: StandardTableDefinition =>
          addedFields(fieldsOf(definition.getSchema), fieldsOf(newSchema(definition.getSchema)))
        case _ => Nil
      }
    }

  private def addedFields(
    existingFields: List[Field],
    newFields: List[Field],
    prefix: String = ""
  ): List[String] = {
    def key(field: Field): String = field.getName.toLowerCase(Locale.ROOT)
    def subFieldsOf(field: Field): List[Field] =
      Option(field.getSubFields).map(_.asScala.toList).getOrElse(Nil)
    val existing = existingFields.map(field => key(field) -> field).toMap
    newFields.flatMap { field =>
      existing.get(key(field)) match {
        case None => List(prefix + field.getName)
        case Some(existingField) =>
          addedFields(subFieldsOf(existingField), subFieldsOf(field), s"$prefix${field.getName}.")
      }
    }
  }

  /** Updates the schema of an existing table. A view has the schema of its query: it is left as it
    * is.
    * @param newSchema
    *   the new schema, from the current one
    * @return
    *   the failure of the update, such as the one of a type change that BigQuery refuses
    */
  def updateSchema(table: Table)(newSchema: BQSchema => BQSchema): Try[Unit] =
    Try {
      table.getDefinition[TableDefinition] match {
        case definition: StandardTableDefinition =>
          table.toBuilder
            .setDefinition(definition.toBuilder.setSchema(newSchema(definition.getSchema)).build())
            .build()
            .update()
        case _ =>
      }
    }

  /** Whether a table requires a partition filter: an option of the table, or of its time
    * partitioning in the tables that older clients created
    */
  def requiresPartitionFilter(table: com.google.cloud.bigquery.TableInfo): Boolean =
    Option(table.getRequirePartitionFilter)
      .orElse(
        Option(table.getDefinition[TableDefinition])
          .collect { case definition: StandardTableDefinition => definition }
          .flatMap(definition => Option(definition.getTimePartitioning))
          .flatMap(partitioning => Option(partitioning.getRequirePartitionFilter))
      )
      .exists(_.booleanValue())

  /** The single multi-statement script submitted on the native, unsharded path. Every presql
    * statement carries its own terminator: presql entries have theirs stripped at load time
    * (#1792).
    */
  def nativeScript(preSql: List[String], mainSql: String, postSql: List[String]): String =
    preSql.map(_ + ";\n").mkString + mainSql + ";\n" + postSql.mkString(";\n")

  /** The beginning of the message of the error that the script of a task raises when an expectation
    * that it checks before its commit fails (#1976)
    */
  val ExpectationsFailedBeforeCommit = "Starlake expectations failed before the commit: "

  /** The beginning of the message of the error that the script of a task raises when it cannot undo
    * its write after an expectation failed: its rollback or the drop of the table that it created
    * failed. The message of the error of the expectations follows.
    */
  val WriteNotUndone = "Starlake could not undo the write: "

  /** The value that the block of [[expectationsCheck]] keeps for a query that fails, followed by
    * the beginning of its error
    */
  val ExpectationQueryError = "ERROR: "

  /** The variable of the write-strategy templates that holds the check of the expectations: the
    * templates that write in a transaction render it before their `COMMIT TRANSACTION` (#1976)
    */
  val ExpectationsCheckVariable = "expectationsBeforeCommit"

  private val BeginTransaction = "(?i)\\bBEGIN\\s+TRANSACTION\\b".r

  /** @param queries
    *   the queries of the expectations, each returning one value, which is 0 when it passes
    * @return
    *   a block of a BigQuery script that runs the queries and raises an error when one of them does
    *   not return 0: its message holds the values that they returned, in their order, as a JSON
    *   array of strings (see [[expectationResults]]). A query that fails gets the beginning of its
    *   error as its value, after [[ExpectationQueryError]]: BigQuery keeps the transaction open,
    *   which the error then rolls back.
    */
  def expectationsCheck(queries: List[String]): String = {
    val values = queries.map { query =>
      List(
        "BEGIN",
        "  SET sl_expectation_results = ARRAY_CONCAT(sl_expectation_results, [IFNULL(CAST((",
        // On lines of their own: a query may end with a line comment
        withoutTerminator(query),
        "  ) AS STRING), 'NULL')]);",
        "EXCEPTION WHEN ERROR THEN",
        s"  SET sl_expectation_results = ARRAY_CONCAT(sl_expectation_results, [CONCAT('$ExpectationQueryError', SUBSTR(@@error.message, 1, 200))]);",
        "END;"
      ).mkString("\n")
    }
    (List(
      "-- The expectations declared failOnError, on the new content of the table (#1976)",
      "BEGIN",
      "DECLARE sl_expectation_results ARRAY<STRING> DEFAULT [];"
    ) ++ values ++ List(
      "IF EXISTS (",
      "  SELECT 1 FROM UNNEST(sl_expectation_results) AS sl_result",
      "  WHERE IFNULL(SAFE_CAST(sl_result AS BIGNUMERIC) != 0, TRUE)",
      ") THEN",
      s"  RAISE USING MESSAGE = CONCAT('$ExpectationsFailedBeforeCommit', TO_JSON_STRING(sl_expectation_results));",
      "END IF;",
      "END;"
    )).mkString("\n")
  }

  /** The last terminator of a query, with the spaces and the line comment that follow it */
  private val Terminator = "(?s)^(.*);[ \\t]*(--[^\\n]*)?\\s*$".r

  private def withoutTerminator(sql: String): String =
    sql.trim match {
      case Terminator(query, _) => withoutTerminator(query)
      case query                => query
    }

  /** @param mainSql
    *   the statements of the write strategy of a task
    * @param check
    *   the block of [[expectationsCheck]], which the transactional templates render before their
    *   commit
    * @param tableFullName
    *   the table of the task
    * @param createsTable
    *   true when the statements create the table, which does not exist
    * @return
    *   the statements that check the expectations before the commit of their write:
    *   - those of a template that renders the check, in its transaction;
    *   - those of a template without a transaction, run in one, which the check ends before its
    *     commit: a failure rolls it back;
    *   - those that create the table, which cannot run in a transaction: the check follows them,
    *     and its failure drops the table, absent before the run.
    *
    * A rollback or a drop that fails raises the error of the check after [[WriteNotUndone]]. None
    * for the statements of a template that runs a transaction without rendering the check, such as
    * an older project template.
    */
  def withExpectationsCheck(
    mainSql: String,
    check: String,
    tableFullName: String,
    createsTable: Boolean
  ): Option[String] =
    if (mainSql.contains(ExpectationsFailedBeforeCommit)) Some(mainSql)
    else if (BeginTransaction.findFirstIn(mainSql).nonEmpty) None
    else if (createsTable)
      Some(
        List(
          // The terminator on a line of its own, after statements that may end with a comment, and
          // without theirs: BigQuery rejects an empty statement
          withoutTerminator(mainSql),
          ";",
          "BEGIN",
          // In the enclosing block: an EXCEPTION handler cannot see the variables of its own block
          "DECLARE sl_error STRING;",
          "BEGIN",
          check,
          "EXCEPTION WHEN ERROR THEN",
          "  SET sl_error = @@error.message;",
          "  -- The table did not exist before the run",
          "  BEGIN",
          s"    DROP TABLE IF EXISTS $tableFullName;",
          "  EXCEPTION WHEN ERROR THEN",
          s"    RAISE USING MESSAGE = CONCAT('$WriteNotUndone', sl_error);",
          "  END;",
          "  -- The error of the check, as it was raised",
          "  RAISE;",
          "END;",
          "END"
        ).mkString("\n")
      )
    else
      Some(
        List(
          "BEGIN",
          // In the enclosing block: an EXCEPTION handler cannot see the variables of its own block
          "DECLARE sl_rollback_failed BOOL DEFAULT FALSE;",
          "DECLARE sl_error STRING;",
          "BEGIN",
          "BEGIN TRANSACTION;",
          // A block of its own: the statements may start with a DECLARE
          "BEGIN",
          withoutTerminator(mainSql),
          ";",
          "END;",
          check,
          "COMMIT TRANSACTION;",
          "EXCEPTION WHEN ERROR THEN",
          "  SET sl_error = @@error.message;",
          "  -- The transaction may be over already, after a failed COMMIT for example",
          "  BEGIN",
          "    ROLLBACK TRANSACTION;",
          "  EXCEPTION WHEN ERROR THEN",
          "    SET sl_rollback_failed = TRUE;",
          "  END;",
          "  IF sl_rollback_failed THEN",
          s"    RAISE USING MESSAGE = CONCAT('$WriteNotUndone', sl_error);",
          "  END IF;",
          "  -- The error of the run, as it was raised",
          "  RAISE;",
          "END;",
          "END"
        ).mkString("\n")
      )

  /** @return
    *   the values that the queries of expectations returned, in their order, from the error that
    *   the block of [[expectationsCheck]] raised, or None when the error does not come from it or
    *   when its values cannot be read
    */
  def expectationResults(error: Throwable): Option[List[String]] =
    messages(error).iterator
      .flatMap { message =>
        // The marker is followed by the values, unless the message quotes the script
        Iterator
          .iterate(message.indexOf(ExpectationsFailedBeforeCommit))(index =>
            message.indexOf(ExpectationsFailedBeforeCommit, index + 1)
          )
          .takeWhile(_ >= 0)
          .map(index => message.substring(index + ExpectationsFailedBeforeCommit.length))
      }
      // The message may be quoted in the JSON of an error
      .flatMap(values => readStrings(values).orElse(readStrings(values.replace("\\\"", "\""))))
      .nextOption()

  /** @return
    *   true when the error says that the script could not undo its write
    */
  def writeNotUndone(error: Throwable): Boolean = messages(error).exists(_.contains(WriteNotUndone))

  private def messages(error: Throwable): List[String] =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .flatMap(exception => Option(exception.getMessage))
      .toList

  /** @return
    *   the JSON array of strings at the beginning of a text, followed by anything
    */
  private def readStrings(text: String): Option[List[String]] =
    Try {
      val parser = new com.fasterxml.jackson.databind.ObjectMapper().getFactory.createParser(text)
      try {
        val node = parser.readValueAsTree[com.fasterxml.jackson.databind.JsonNode]()
        require(node != null && node.isArray)
        node.elements().asScala.map(_.asText()).toList
      } finally parser.close()
    }.toOption
}
