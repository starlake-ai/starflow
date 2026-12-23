/*
 *
 *  * Licensed to the Apache Software Foundation (ASF) under one or more
 *  * contributor license agreements.  See the NOTICE file distributed with
 *  * this work for additional information regarding copyright ownership.
 *  * The ASF licenses this file to You under the Apache License, Version 2.0
 *  * (the "License"); you may not use this file except in compliance with
 *  * the License.  You may obtain a copy of the License at
 *  *
 *  *    http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing, software
 *  * distributed under the License is distributed on an "AS IS" BASIS,
 *  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  * See the License for the specific language governing permissions and
 *  * limitations under the License.
 *
 *
 */
/*
 *
 *  * Licensed to the Apache Software Foundation (ASF) under one or more
 *  * contributor license agreements.  See the NOTICE file distributed with
 *  * this work for additional information regarding copyright ownership.
 *  * The ASF licenses this file to You under the Apache License, Version 2.0
 *  * (the "License"); you may not use this file except in compliance with
 *  * the License.  You may obtain a copy of the License at
 *  *
 *  *    http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing, software
 *  * distributed under the License is distributed on an "AS IS" BASIS,
 *  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  * See the License for the specific language governing permissions and
 *  * limitations under the License.
 *
 *
 */

package ai.starlake.schema.handlers

import ai.starlake.config.Settings.{latestSchemaVersion, ConnectionInfo}
import ai.starlake.config.{DatasetArea, Settings}
import ai.starlake.extract.{ExtractSchema, JdbcDbUtils}
import ai.starlake.job.ingest.{AuditLog, RejectedRecord}
import ai.starlake.job.site.DocBlocks
import ai.starlake.job.metrics.ExpectationReport
import ai.starlake.lineage.InheritedDescriptions
import ai.starlake.schema.model.*
import ai.starlake.schema.model.Severity.*
import ai.starlake.sql.SQLUtils
import ai.starlake.transpiler.diff.Attribute
import ai.starlake.transpiler.schema.{JdbcColumn, JdbcMetaData}
import ai.starlake.utils.Formatter.*
import ai.starlake.utils.conversion.BigQueryType
import ai.starlake.utils.{
  IncrementalVariable,
  StarlakeConfigException,
  StarlakeNotFoundException,
  Utils,
  YamlSerde
}
import better.files.Resource
import org.apache.spark.sql.execution.datasources.xml.XSDToSchema
import com.typesafe.scalalogging.LazyLogging
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap

import java.time.format.DateTimeFormatter
import java.time.{LocalDateTime, ZonedDateTime}
import java.util.concurrent.atomic.AtomicReference
import java.util.regex.Pattern
import scala.jdk.CollectionConverters.*
import scala.util.matching.Regex
import scala.util.{Failure, Success, Try}

case class TableWithNameAndType(name: String, attrs: List[(String, String, Option[String])]) {
  def schemaString(fullName: Option[String] = None): String = {
    val schemaName = fullName.getOrElse(name)
    val schema = attrs
      .map { case (attrName, attrType, comment) =>
        val commentStr = comment.map(c => s" COMMENT '$c'").getOrElse("")
        s"$attrName $attrType$commentStr"
      }
      .mkString(",\n")
    s"CREATE TABLE $schemaName (\n$schema\n)"
  }
}

case class DomainWithNameOnly(name: String, tables: List[TableWithNameAndType]) {
  def asSchemaDefinition(jdbcMetadata: JdbcMetaData): Unit = {
    tables.foreach { table =>
      val jdbcColumns = table.attrs.map { case (attrName, attrType, comment) =>
        new JdbcColumn(attrName)
      }
      jdbcMetadata.addTable("", name, table.name, jdbcColumns.asJava)
      jdbcMetadata.addTable("", "", table.name, jdbcColumns.asJava)
    }
  }
}

/** A task .sl.yml or a job _config.sl.yml that refers to `sl_incremental` and does not read once
  * the variable is deferred: the tags that depend on it are written back into the YAML
  */
final class IncrementalYamlException(file: String, cause: Throwable)
    extends Exception(
      s"$file refers to ${IncrementalVariable.Name} and could not be read once rendered: " +
      s"${cause.getMessage}. ${IncrementalVariable.Name} is only known when the task runs, so its " +
      "tags stay in the YAML until then: keep them inside double-quoted or block scalars, with no " +
      "Jinja loops or sets at YAML level",
      cause
    )

object IncrementalYamlException {

  /** The IncrementalYamlException in the causes of `e`, if any */
  def in(e: Throwable): Option[IncrementalYamlException] =
    Iterator
      .iterate(e)(_.getCause)
      .takeWhile(_ != null)
      .take(20)
      .collectFirst { case i: IncrementalYamlException => i }
}

object SchemaHandler {

  /** The `sl_*` date variables (sl_date, sl_datetime, sl_epoch_milli ...) as of `now`, the calendar
    * fields in the zone of `now`.
    */
  def slDateVars(now: ZonedDateTime): Map[String, String] = {
    val today = now.toLocalDateTime
    val dateFormatter = DateTimeFormatter.ofPattern("yyyyMMdd")
    val dateTimeFormatter = DateTimeFormatter.ofPattern("yyyyMMddHHmmss")
    val yearFormatter = DateTimeFormatter.ofPattern("yyyy")
    val monthFormatter = DateTimeFormatter.ofPattern("MM")
    val dayFormatter = DateTimeFormatter.ofPattern("dd")
    val hourFormatter = DateTimeFormatter.ofPattern("HH")
    val minuteFormatter = DateTimeFormatter.ofPattern("mm")
    val secondFormatter = DateTimeFormatter.ofPattern("ss")
    val milliFormatter = DateTimeFormatter.ofPattern("SSS")
    val epochMillis = now.toInstant.toEpochMilli
    Map(
      "sl_date"         -> today.format(dateFormatter),
      "sl_datetime"     -> today.format(dateTimeFormatter),
      "sl_year"         -> today.format(yearFormatter),
      "sl_month"        -> today.format(monthFormatter),
      "sl_day"          -> today.format(dayFormatter),
      "sl_hour"         -> today.format(hourFormatter),
      "sl_minute"       -> today.format(minuteFormatter),
      "sl_second"       -> today.format(secondFormatter),
      "sl_milli"        -> today.format(milliFormatter),
      "sl_epoch_second" -> (epochMillis / 1000).toString,
      "sl_epoch_milli"  -> epochMillis.toString
    )
  }

  /** The `sl_*` date variables as of now, in the `timezone` setting (UTC by default), the session
    * time zone of Spark: a variable compared with a timestamp in Spark SQL means the same time. It
    * is not the zone of the machine.
    */
  def slDateVarsNow()(implicit settings: Settings): Map[String, String] =
    slDateVars(ZonedDateTime.now(settings.appConfig.timezone.toZoneId))

  private val watcherMap: scala.collection.concurrent.TrieMap[String, Settings] =
    scala.collection.concurrent.TrieMap.empty

  private def loadResourceTypes(resource: String): List[Type] =
    Resource.asString(resource) match {
      case Some(value) =>
        YamlSerde.deserializeYamlTypes(value, s"resource:$resource")
      case None =>
        Nil
    }

  /** The built-in types added after the types of default.sl.yml, appended after the project types
    */
  lazy val extraTypes: List[Type] = loadResourceTypes("types/extra.sl.yml")

  /** The built-in types: those of default.sl.yml, then those of extra.sl.yml */
  lazy val builtInTypes: List[Type] = loadResourceTypes("types/default.sl.yml") ++ extraTypes

  /** @return
    *   true if the type is the base type with a BigQuery mapping that has parameters, and maybe a
    *   zone of its own: a type that extract-bq-schema generates for the parameters of a column
    */
  def isParameterizedCopy(tpe: Type, base: Type): Boolean =
    tpe.primitiveType == base.primitiveType && tpe.pattern == base.pattern &&
    tpe.ddlMapping.map(_ - "bigquery") == base.ddlMapping.map(_ - "bigquery") &&
    tpe.getDdlMappingForDB("bigquery").flatMap(BigQueryType.parse).exists(_.hasParameters)

  /** The table `tableName` of the domain, job or external domain `domainName` among the declared
    * objects, names compared case-insensitively.
    *
    * A load domain, a job and an external domain may share a name, each with its own tables, and
    * `objectNames` lists them as separate entries, in no guaranteed order: every entry of that name
    * is searched. A task is listed under the name of its job, even when it declares another
    * `domain`. When several entries declare the table, see `preferListedColumns`.
    */
  private[starlake] def findDeclaredTable(
    objects: List[DomainWithNameOnly],
    domainName: String,
    tableName: String
  ): Option[TableWithNameAndType] =
    preferListedColumns(
      objects
        .filter(_.name.equalsIgnoreCase(domainName))
        .flatMap(_.tables)
        .filter(_.name.equalsIgnoreCase(tableName))
    )

  /** Among the declarations of one table, as a task that writes the load table of the same name,
    * the first one that lists columns, since a task often lists none; when several of them list
    * columns, the winner depends on the order of `objectNames`.
    */
  private[starlake] def preferListedColumns(
    declarations: List[TableWithNameAndType]
  ): Option[TableWithNameAndType] =
    declarations.find(_.attrs.nonEmpty).orElse(declarations.headOption)

  /** The declaration of the table that the column lineage uses. A declaration without columns gives
    * no lineage: unless the lineage keeps to the declared tables, as the site does, it is left
    * aside, and `col-lineage` reads the table from the warehouse, as it does for a table that is
    * not declared.
    */
  /** True when the value holds a Jinja expression or statement: `{{ ... }}` or `{% ... %}`. */
  private[starlake] def isJinjaExpression(value: String): Boolean =
    value.contains("{{") || value.contains("{%")

  private[starlake] def declarationForLineage(
    objects: List[DomainWithNameOnly],
    domainName: String,
    tableName: String,
    declaredOnly: Boolean
  ): Option[TableWithNameAndType] =
    findDeclaredTable(objects, domainName, tableName).filter(t => declaredOnly || t.attrs.nonEmpty)
}

/** Handles access to datasets metadata, eq. domains / types / schemas.
  *
  * @param storage
  *   : Underlying filesystem manager
  */
class SchemaHandler(storage: StorageHandler, cliEnv: Map[String, String] = Map.empty)(implicit
  settings: Settings
) extends LazyLogging {

  private def forceJobPrefixRegex: Regex = settings.appConfig.forceJobPattern.r
  private def forceTaskPrefixRegex: Regex = settings.appConfig.forceTablePattern.r

  @throws[Exception]
  private def checkTypeDomainsJobsValidity(
    domainNames: List[String] = Nil,
    tableNames: List[String] = Nil,
    reload: Boolean = false
  )(implicit storage: StorageHandler): List[ValidationMessage] = {

    val domainStructureValidity = DomainInfo.checkFilenamesValidity()(storage, settings)
    val types = this.types(reload)
    if (types.isEmpty) {
      throw new Exception(
        "No types defined. Please define types in metadata/types/default.sl.yml"
      )
    }

    val typesValidity = types.map(_.checkValidity()) ++
      replacedExtraTypes().map { case (extraType, projectType) =>
        Left(
          List(
            ValidationMessage(
              Severity.Warning,
              "Type.name",
              replacedExtraTypeMessage(extraType, projectType)
            )
          )
        )
      }
    val loadedDomains = this.domains(domainNames, tableNames, reload)
    val loadedDomainsValidity = loadedDomains.map(_.checkValidity(this))
    val domainsValidity =
      domainStructureValidity ++ loadedDomainsValidity
    val domainsVarsValidity = checkDomainsVars()
    val jobsVarsValidity = checkJobsVars() // job vars may be defined at runtime.
    val loadedJobs = this.jobs(reload)
    val jobsValidity = loadedJobs.map(_.checkValidity(this))
    val (targetOrchestrator, dagsValidity) = checkDagsValidity()
    val allErrors = typesValidity ++ domainsValidity ++ jobsValidity ++ dagsValidity

    val errs = allErrors.flatMap {
      case Left(values) => values
      case Right(_)     => Nil
    }
    errs ++ domainsVarsValidity ++ jobsVarsValidity
  }

  def orchestratorName(): Option[String] = {
    val (targetOrchestrator, _) = checkDagsValidity()
    targetOrchestrator
  }

  def checkDagsValidity(): (Option[String], List[Either[List[ValidationMessage], Boolean]]) = {
    val dagConfigs = this.loadDagGenerationConfigs(instantiateVars = false)
    val domainDags =
      this
        .domains()
        .flatMap(dom =>
          dom.tables
            .flatMap { table =>
              val dagRef = table.metadata.flatMap(_.dagRef)
              dagRef.map((dom.name, table.name, _))
            }
        )
    val taskDags = this.tasks().flatMap { task =>
      task.dagRef.map((task.domain, task.name, _))

    }
    val appDags = settings.appConfig.dagRef
      .map { dagRef =>
        val load =
          dagRef.load match {
            case Some(dag) =>
              Some("application", "load", dag)
            case None =>
              None
          }
        val transform =
          dagRef.transform match {
            case Some(dag) =>
              Some("application", "transform", dag)
            case None =>
              None
          }
        List(load, transform).flatten
      }
      .getOrElse(Nil)

    val modelDagConfigNames = (domainDags ++ taskDags ++ appDags).map {
      case (dom, tbl, dagConfigPath) =>
        val index = dagConfigPath.lastIndexOf("/")
        val dagConfigName =
          if (index >= 0)
            dagConfigPath.substring(index + 1)
          else
            dagConfigPath
        if (dagConfigName.endsWith(".sl.yml"))
          (dom, tbl, dagConfigName.dropRight(".sl.yml".length))
        else
          (dom, tbl, dagConfigName)
    }.toSet

    var targetOrchestrator: Option[String] = None
    val errors =
      modelDagConfigNames.toList.flatMap { case (dom, tbl, dagConfigName) =>
        if (!dagConfigs.contains(dagConfigName))
          Some(
            ValidationMessage(
              severity = Error,
              target = dagConfigName,
              message = s"DAG config $dagConfigName in model ${dom}.${tbl} not found"
            )
          )
        else {
          val dagConfig = dagConfigs(dagConfigName)
          val filenamePartStartIndex = dagConfig.template.lastIndexOf("/")
          val dagConfigTemplate =
            if (filenamePartStartIndex >= 0)
              dagConfig.template.substring(filenamePartStartIndex + 1)
            else
              dagConfig.template

          val firstSeparatorIndex = dagConfigTemplate.indexOf("__")
          if (firstSeparatorIndex < 0) {
            Some(
              ValidationMessage(
                severity = Error,
                target = dagConfigName,
                message =
                  s"DAG config $dagConfigName in ${dom}.${tbl} is not valid. template name ${dagConfig.template} should contain __"
              )
            )
          } else {
            val usedOrchestrator = dagConfigTemplate.substring(0, firstSeparatorIndex)
            // usedOrchestrator should be the same for all DAGs
            targetOrchestrator match {
              case None =>
                targetOrchestrator = Some(usedOrchestrator)
                None
              case Some(orch) =>
                if (orch != usedOrchestrator)
                  Some(
                    ValidationMessage(
                      severity = Error,
                      target = dagConfigName,
                      message =
                        s"DAG config $dagConfigName in ${dom}.${tbl} is not valid. template name ${dagConfig.template} should start with ${orch}__ but $usedOrchestrator found. Only one orchestrator can be targeted."
                    )
                  )
                else
                  None
            }

          }
        }
      }

    val result =
      if (errors.isEmpty)
        Right(true)
      else
        Left(errors)
    (targetOrchestrator, List(result))
  }

  private def checkDomainsVars(): List[ValidationMessage] = {
    storage
      .list(
        DatasetArea.load,
        extension = ".sl.yml",
        recursive = true,
        exclude = Some(Pattern.compile("_.*"))
      )
      .map(_.path)
      .flatMap(checkVarsAreDefined)
  }

  def checkJobsVars(): List[ValidationMessage] = {
    val paths =
      storage.list(DatasetArea.transform, ".sl.yml", recursive = true).map(_.path)
    val ymlWarnings = paths.flatMap(checkVarsAreDefined)
    val sqlPaths =
      (storage.list(DatasetArea.transform, ".sql.j2", recursive = true) ++ storage.list(
        DatasetArea.transform,
        ".sql",
        recursive = true
      ) ++ storage.list(
        DatasetArea.transform,
        ".py",
        recursive = true
      )).map(_.path)
    val sqlWarnings = sqlPaths.flatMap { path =>
      val filename = path.getName()
      val prefix = if (filename.endsWith(".sql.j2")) {
        filename.dropRight(7)
      } else if (filename.endsWith(".sql")) {
        filename.dropRight(4)
      } else { // .py
        filename.dropRight(3)
      }
      val sqlPath = taskCommandPath(path.getParent(), prefix)
      sqlPath.map(checkVarsAreDefined).getOrElse(Nil)
    }

    ymlWarnings ++ sqlWarnings
  }

  def checkValidity(
    config: ValidateConfig = ValidateConfig()
  ): Try[(List[ValidationMessage], Int, Int)] = Try {
    val envErrorsAndWarnings = EnvDesc.checkValidity(storage, settings)
    val settingsErrorsAndWarnings = settings.appConfig.checkValidity(storage, settings)
    val typesDomainsJobsErrorsAndWarnings =
      checkTypeDomainsJobsValidity(reload = config.reload)(storage)
    val deserErrors = deserializedDomains(DatasetArea.load)
      .filter { case (path, res) =>
        res.isFailure
      } map { case (path, err) =>
      ValidationMessage(
        severity = Error,
        target = path.toString,
        message = s"${path.toString} could not be deserialized"
      )
    }

    val allErrorsAndWarnings =
      envErrorsAndWarnings ++ settingsErrorsAndWarnings ++ typesDomainsJobsErrorsAndWarnings ++ deserErrors ++ this._domainErrors ++ this._jobErrors
    val (warnings, errors) = allErrorsAndWarnings.partition(_.severity == Warning)
    val errorCount = errors.length
    val warningCount = warnings.length

    (allErrorsAndWarnings, errorCount, warningCount)
  }

  def getDdlMapping(attributes: List[TableAttribute]): Map[String, Map[String, String]] = {
    attributes.flatMap { attr =>
      val ddlMapping = types().find(_.name == attr.`type`).map(_.ddlMapping)
      ddlMapping match {
        case Some(Some(mapping)) =>
          Some(attr.name -> mapping) // we found the primitive type and it has a ddlMapping
        case None       => None // we did not find the primitive type (should never happen)
        case Some(None) => None // we found the primitive type but it has no ddlMapping
      }
    }.toMap
  }

  def getAttributesWithDDLType(schema: SchemaInfo, dbName: String): List[(String, String)] = {
    schema.attributes.flatMap { attr =>
      val ddlMapping = types().find(_.name == attr.`type`).map(_.ddlMapping)
      ddlMapping match {
        case Some(Some(mapping)) =>
          Some(
            attr.name -> mapping.getOrElse(
              dbName,
              throw new Exception(
                s"${attr.name}: ${attr.`type`} DDL mapping not found for $dbName"
              )
            )
          ) // we found the primitive type and it has a ddlMapping
        case None if attr.`type` != "struct" =>
          // we did not find the primitive type (should never happen)
          throw new Exception(s"${attr.name}: ${attr.`type`} DDL mapping not found")
        case Some(None) if attr.`type` == "struct" =>
          // we found the primitive type but it has no ddlMapping
          None
        case Some(None) | None =>
          // we found the primitive type but it has no ddlMapping
          throw new Exception(s"${attr.name}: ${attr.`type`} DDL mapping not found (None)")
      }
    }
  }

  def loadTypes(filename: String): List[Type] = {
    val typesCometPath = new Path(DatasetArea.types, filename + ".sl.yml")
    if (storage.exists(typesCometPath)) {
      YamlSerde.deserializeYamlTypes(storage.read(typesCometPath), typesCometPath.toString)
    } else
      List.empty[Type]
  }

  def types(reload: Boolean = false): List[Type] =
    if (reload || _types == null) loadTypes() else _types

  // Do not load if not required (useful for the API)
  @volatile var _types: List[Type] = _

  /** @return
    *   the types used to find the type of a database column from its SQL type: the built-in types
    *   of types/extra.sl.yml, or a copy of them, are left out, so that a column keeps the type it
    *   had before they existed. For example, a Snowflake TIMESTAMP column is a TIMESTAMP_NTZ, the
    *   mapping of datetime. So are the types that extract-bq-schema generates from the built-in
    *   types for the parameters of a BigQuery column, such as binary_16, whose other mappings are
    *   those of their built-in type (#1853).
    */
  def typesForSqlTypeLookup(): List[Type] =
    types().filterNot(tpe =>
      SchemaHandler.extraTypes.contains(tpe) ||
      SchemaHandler.builtInTypes.exists(SchemaHandler.isParameterizedCopy(tpe, _))
    )

  /** @return
    *   the name of the type of the attributes of a primitive type, in infer-schema for example: the
    *   built-in type of the same name, unless the project replaced it with a type of another
    *   primitive type, then the first type of that primitive type
    */
  def typeNameOf(primitiveType: PrimitiveType): Option[String] = {
    val allTypes = types()
    allTypes
      .find(tpe => tpe.name == primitiveType.value && tpe.primitiveType == primitiveType)
      .orElse(allTypes.find(_.primitiveType == primitiveType))
      .map(_.name)
  }

  /** @return
    *   the built-in types of types/extra.sl.yml that a project type replaces with another primitive
    *   type, with that project type
    */
  def replacedExtraTypes(): List[(Type, Type)] = {
    val allTypes = types()
    SchemaHandler.extraTypes.flatMap { extraType =>
      allTypes
        .find(tpe => tpe.name == extraType.name && tpe.primitiveType != extraType.primitiveType)
        .map(extraType -> _)
    }
  }

  private def replacedExtraTypeMessage(extraType: Type, projectType: Type): String =
    s"The type ${projectType.name} of the project, of primitive type ${projectType.primitiveType}, replaces the built-in type ${extraType.name} of primitive type ${extraType.primitiveType}: the attributes of type ${extraType.name} use it, those written by infer-schema included"

  private def loadResourceTypes(resource: String): List[Type] =
    SchemaHandler.loadResourceTypes(resource)

  /** All defined types. Load all default types defined in the file default.sl.yml Types are located
    * in the only file "types.sl.yml" Types redefined in the file "types.sl.yml" supersede the ones
    * in "default.sl.yml"
    *
    * The built-in types of types/extra.sl.yml come last, unless the project defines a type with the
    * same name. Projects often hold a copy of the built-in default.sl.yml: types added to it would
    * come before the copy, and a search by primitive or SQL type would return them instead.
    */
  @throws[Exception]
  private def loadTypes(): List[Type] = {
    val resourceTypes = loadResourceTypes("types/default.sl.yml")
    val extraTypes = SchemaHandler.extraTypes
    val defaultTypes = loadTypes("default") :+ Type("struct", ".*", PrimitiveType.struct)
    val types = loadTypes("types")

    val redefinedResourceTypeNames = resourceTypes.map(_.name).intersect(defaultTypes.map(_.name))
    val defaultAndRedefinedTypes =
      resourceTypes.filter(resourceType =>
        !redefinedResourceTypeNames.contains(resourceType.name)
      ) ++ defaultTypes

    val redefinedTypeNames = defaultAndRedefinedTypes.map(_.name).intersect(types.map(_.name))

    val projectTypes = defaultAndRedefinedTypes.filter(defaultType =>
      !redefinedTypeNames.contains(defaultType.name)
    ) ++ types

    val appendedExtraTypes =
      extraTypes.filterNot(extraType => projectTypes.exists(_.name == extraType.name))
    this._types = projectTypes ++ appendedExtraTypes
    replacedExtraTypes().foreach { case (extraType, projectType) =>
      logger.warn(replacedExtraTypeMessage(extraType, projectType))
    }

    this._types
  }

  def expectationMacros: String = {
    val j2Files = storage.list(DatasetArea.expectations, ".j2", recursive = true).map(_.path)
    val macros = j2Files
      .map { path =>
        val content = storage.read(path)
        "\n" + content + "\n"
      }
    macros.mkString("\n")
  }

  def macros: String = {
    val j2Files = storage.list(DatasetArea.macros, ".j2", recursive = true).map(_.path)
    val macros = j2Files
      .map { path =>
        val content = storage.read(path)
        "\n" + content + "\n"
      }
    macros.mkString("\n")
  }

  /** Read once: a task asks for them several times. A reloaded schema handler reads them again. */
  lazy val allMacros: String = expectationMacros + "\n" + macros + "\n"

  private def viewName(sqlFile: Path) =
    if (sqlFile.getName().endsWith(".sql.j2"))
      sqlFile.getName().dropRight(".sql.j2".length)
    else
      sqlFile.getName().dropRight(".sql".length)

  private def loadSqlJ2File(sqlFile: Path): (String, String) = {
    val sqlExpr = storage.read(sqlFile)
    val sqlName = viewName(sqlFile)
    sqlName -> sqlExpr
  }

  private def loadSqlJ2File(path: Path, viewName: String): Option[String] = {
    val viewFile =
      listSqlj2Files(path).find(_.path.getName().startsWith(s"$viewName.sql")).map(_.path)
    viewFile.map { viewFile =>
      val (viewName, viewContent) = loadSqlJ2File(viewFile)
      viewContent
    }
  }

  private def listSqlj2Files(path: Path): List[FileInfo] = {
    val j2Files = storage.list(path, extension = ".sql.j2", recursive = true)
    val sqlFiles = storage.list(path, extension = ".sql", recursive = true)
    val allFiles = j2Files ++ sqlFiles
    allFiles
  }

  /** The `sl_*` date variables, as of the first use of this handler. */
  lazy val slDateVars: Map[String, String] = SchemaHandler.slDateVarsNow()

  def dataBranch(connectionOptions: Map[String, String] = Map.empty): Option[String] = {
    val envVars = this.activeEnvVars()
    envVars
      .get("sl_data_branch")
      .orElse(envVars.get("SL_DATA_BRANCH"))
      .orElse(connectionOptions.get("sl_data_branch"))
      .orElse(connectionOptions.get("SL_DATA_BRANCH"))
      .filter(v => v.nonEmpty && v != "None")
  }

  /*
  area {
  incoming = "incoming"
  incoming = ${?SL_AREA_INCOMING}
  incoming = ${?SL_INCOMING}
  stage = "stage"
  stage = ${?SL_AREA_STAGE}
  unresolved = "unresolved"
  unresolved = ${?SL_AREA_UNRESOLVED}
  archive = "archive"
  archive = ${?SL_AREA_ARCHIVE}
  ingesting = "ingesting"
  ingesting = ${?SL_AREA_INGESTING}
  replay = "replay"
  replay = ${?SL_AREA_REPLAY}
  hiveDatabase = "${domain}_${area}"
  hiveDatabase = ${?SL_AREA_HIVE_DATABASE}
}

   */

  def activeEnvVars(
    reload: Boolean = false,
    env: Option[String] = None,
    root: Option[String] = None
  ): Map[String, String] = {

    val currentEnv =
      env.orElse {
        settings.appConfig.env match {
          case e if e.nonEmpty && e != "None" => Some(e)
          case _                              => None
        }
      }
    if (reload || _activeEnvVars == null) loadActiveEnvVars(currentEnv, root)
    val withRootValue =
      root match {
        case Some(value) => _activeEnvVars + ("SL_ROOT" -> value)
        case None        => this._activeEnvVars
      }
    val pathEnvVars = Map(
      "SL_AREA_INCOMING"      -> settings.appConfig.area.incoming,
      "SL_INCOMING"           -> settings.appConfig.area.incoming,
      "SL_AREA_STAGE"         -> settings.appConfig.area.stage,
      "SL_AREA_UNRESOLVED"    -> settings.appConfig.area.unresolved,
      "SL_AREA_ARCHIVE"       -> settings.appConfig.area.archive,
      "SL_AREA_INGESTING"     -> settings.appConfig.area.ingesting,
      "SL_AREA_HIVE_DATABASE" -> settings.appConfig.area.hiveDatabase,
      "SL_DATASETS"           -> settings.appConfig.datasets,
      "SL_METADATA"           -> settings.appConfig.metadata,
      "SL_DAGS"               -> settings.appConfig.dags,
      "SL_TESTS"              -> settings.appConfig.tests,
      "SL_TYPES"              -> settings.appConfig.types,
      "SL_MACROS"             -> settings.appConfig.macros
    )
    val result = withRootValue ++ pathEnvVars
    result
  }

  def refs(reload: Boolean = false): RefDesc = {
    if (reload || _refs == null) loadRefs()
    this._refs
  }

  // Do not load if not required (useful for the API)
  @volatile private var _activeEnvVars: Map[String, String] = _
  @volatile private var _refs: RefDesc = _

  @throws[Exception]
  private def loadActiveEnvVars(
    env: Option[String] = None,
    root: Option[String]
  ): Map[String, String] = {
    val slVarsAsProperties =
      System
        .getProperties()
        .keySet()
        .iterator()
        .asScala
        .filter(_.toString.startsWith("SL_"))
        .map { key =>
          key.toString -> System.getProperties().get(key).toString
        }
        .toMap

    val externalProps =
      root match {
        case None => sys.env ++ slVarsAsProperties
        case Some(root) => // root is forced by the user
          sys.env ++ slVarsAsProperties ++ Map("SL_ROOT" -> root)
      }

    // We first load all variables defined in the common environment file.
    // variables defined here are default values.
    val globalsCometPath = DatasetArea.env()
    val globalEnv = EnvDesc.loadEnv(globalsCometPath)(storage)
    // System Env variables may be used as values for variables defined in the env files.
    val globalEnvVars =
      globalEnv
        .map(_.env)
        .getOrElse(Map.empty)
        .view
        .mapValues(
          _.richFormat(externalProps, slDateVars)
        )
        .toMap
    // will replace with sys.env

    val activeEnvName =
      env // passed as argument (by the API)
        .orElse(Option(System.getProperties.get("env"))) // passed as a system property
        .orElse(Option(System.getenv().get("SL_ENV"))) // passed as an environment variable
        .orElse(globalEnvVars.get("SL_ENV")) // defined in the default env file
        .getOrElse(settings.appConfig.env) // defined in the application.sl.yml
        .toString
    // The env var SL_ENV should be set to the profile under wich starlake is run.
    // If no profile is defined, only default values are used.

    val localEnvVars =
      if (activeEnvName.nonEmpty && activeEnvName != "None") {
        val envsCometPath = DatasetArea.env(activeEnvName)

        // We subsittute values defined in the current profile with variables defined
        // in the default env file
        val allVars = externalProps ++ globalEnvVars ++ slDateVars

        val localEnvDesc = EnvDesc
          .loadEnv(envsCometPath)(storage)
          .map(_.env)
          .getOrElse(Map.empty)

        val independentKeyValues = localEnvDesc.map { case (k, v) =>
          k -> v.richFormat(localEnvDesc.removed(k), Map.empty)
        }
        independentKeyValues.view
          .mapValues(
            _.richFormat(sys.env, allVars)
          )
          .toMap

      } else
        Map.empty[String, String]

    // Please note below how profile specific vars override default profile vars.
    val activeEnvVars = externalProps ++ slDateVars ++ globalEnvVars ++ localEnvVars ++ cliEnv
    val undefinedVars = EnvDesc.allEnvVars(settings.storageHandler(), settings)
    val emptyVars = undefinedVars.flatMap { key =>
      if (activeEnvVars.contains(key)) None
      else {
        logger.warn(s"Variable $key defined to empty string in current execution environment")
        Some(key -> "")
      }
    }
    this._activeEnvVars = activeEnvVars ++ emptyVars.toMap
    this._activeEnvVars
  }

  @throws[Exception]
  private def loadRefs(): RefDesc = {
    val refsPath = DatasetArea.refs()
    val refs = if (storage.exists(refsPath)) {
      val rawContent = storage.read(refsPath)
      val content = Utils.parseJinja(rawContent, activeEnvVars())
      YamlSerde.deserializeYamlRefs(content, refsPath.toString)
    } else
      RefDesc(latestSchemaVersion, settings.appConfig.refs)
    this._refs = refs
    this._refs
  }

  /** Fnd type by name
    *
    * @param tpe
    *   : Type name
    * @return
    *   Unique type referenced by this name.
    */
  def getType(tpe: String): Option[Type] = types().find(_.name == tpe)
  def deserializedDomains(
    domainPath: Path,
    domainNames: List[String] = Nil,
    raw: Boolean = false
  ): List[(Path, Try[DomainInfo])] = {
    val directories = storage.listDirectories(path = domainPath)
    val requestedDomainDirectories =
      if (domainNames.isEmpty)
        directories
      else {
        directories.filter(p => domainNames.contains(p.getName()))
      }
    val domainsOnly = requestedDomainDirectories
      .map { directory =>
        val configPath = new Path(directory, "_config.sl.yml")
        if (storage.exists(configPath)) {
          val configContent = storage.read(configPath)
          logger.info(
            "Loading domain config from " + configPath.toString + " ... in raw mode = " + raw
          )
          logger.info("Content:\n" + configContent)
          val domainOnly = YamlSerde
            .deserializeYamlLoadConfig(
              if (raw) configContent
              else Utils.parseJinja(configContent, activeEnvVars()),
              configPath.toString,
              isForExtract = false
            )
          val domainWithName = domainOnly
            .map { domainOnly =>
              val domainName = if (domainOnly.name.isEmpty) directory.getName else domainOnly.name
              if (domainName != domainOnly.name)
                logger.warn(
                  s"Domain name ${domainOnly.name} in ${configPath.toString} is different from the directory name ${directory.getName}"
                )
              val namedDomain =
                if (domainOnly.name.isEmpty) {
                  logger.info(
                    s"Setting domain name to ${domainName} in ${configPath.toString}"
                  )
                  val domainUpdated =
                    YamlSerde
                      .deserializeYamlLoadConfig(
                        configContent,
                        configPath.toString,
                        isForExtract = false
                      )
                      .getOrElse(
                        throw new StarlakeConfigException(
                          "Failed to deserialize domain: " + configPath
                        )
                      )
                      .copy(name = domainName)
                  YamlSerde.serializeToPath(configPath, domainUpdated)(storage)
                  domainUpdated
                } else
                  domainOnly
              namedDomain
            }
          (configPath, domainWithName)

        } else {
          (
            configPath,
            Success(
              DomainInfo(name = directory.getName, comment = Some(s"${directory.getName} domain"))
            )
          )
        }
      }
    val domains = domainsOnly.map { case (configPath, domainOnly) =>
      // grants list can be set a comma separated list in YAML , and transformed to a list while parsing
      val domainCompleted = domainOnly.map { domain =>
        {
          if (raw) {
            domain
          } else {
            val tables = domain.tables.map { table => table.normalize() }
            val metadata = domain.metadata.getOrElse(Metadata())
            // ideally the emptyNull field should set during object construction but the settings
            // object is not available in the Metadata object
            val enrichedMetadata = metadata
              .copy(emptyIsNull = metadata.emptyIsNull.orElse(Some(settings.appConfig.emptyIsNull)))

            // set domain name
            val domainName =
              if (domain.name == "") configPath.getParent().getName() else domain.name
            val domainResult =
              domain.copy(name = domainName, tables = tables, metadata = Some(enrichedMetadata))
            domainResult
          }
        }
      }
      (configPath, domainCompleted)
    }
    domains
  }

  def tableNames(): List[String] = {
    domains().flatMap { d =>
      d.tables.map { t =>
        s"${d.finalName}.${t.finalName}"
      }
    }
  }

  def taskTableNames(): List[String] = {
    jobs().flatMap { j =>
      j.tasks.map { t =>
        s"${j.getName()}.${t.getTableName()}"
      }
    }
  }

  def findTableNames(domainName: Option[String]): List[String] = {
    val tablesFromDomain =
      domainName match {
        case Some(domainName) => {
          domains()
            .filter(_.finalName.toLowerCase() == domainName.toLowerCase())
            .flatMap { d => d.tables.map(d.finalName + "." + _.finalName) }
        }
        case None =>
          domains().flatMap(d => d.tables.map(d.finalName + "." + _.finalName))
      }

    val tablesFromDomainOrTasks =
      if (tablesFromDomain.isEmpty) {
        domainName match {
          case Some(domainName) =>
            tasks().filter(_.domain.toLowerCase() == domainName.toLowerCase()).map(_.name)
          case None =>
            tasks().map(_.name)
        }
      } else
        tablesFromDomain

    tablesFromDomainOrTasks
  }

  /** Columns of the given tables, looked up in the declared domains and task outputs. A table that
    * is not declared is read from the warehouse, unless `declaredOnly` is set, in which case it is
    * left out.
    *
    * Each table comes with the database it is cited with, the first part of a three-part name, ""
    * otherwise: the column lineage registers the table under that catalog, which the SQL names
    * (#2039). The lookup itself ignores it, so a table cited with and without its database is the
    * same declared table, listed once per name.
    *
    * @return
    *   (database as cited, domain, table)
    */
  def getTablesWithColumnNames(
    tableNames: List[String],
    accessToken: Option[String],
    declaredOnly: Boolean = false
  ): List[(String, String, TableWithNameAndType)] = {
    val objects = objectNames()
    tableNames.flatMap { tableFullName =>
      val tableComponents = tableFullName.split('.')
      val (database, domainName, tableName) = tableComponents match {
        case Array(database, domainName, tableName) => (database, domainName, tableName)
        case Array(domainName, tableName)           => ("", domainName, tableName)
        case Array(tableName)                       => ("", null, tableName)
        case _ => throw new Exception(s"Invalid table name $tableFullName")
      }
      val domainNameAndTable =
        domainName match {
          case null =>
            SchemaHandler
              .preferListedColumns(
                objects.flatMap(_.tables).filter(_.name.equalsIgnoreCase(tableName))
              )
              .map {
                ("", _)
              }
          case _ =>
            SchemaHandler
              .declarationForLineage(objects, domainName, tableName, declaredOnly)
              .map { t =>
                (domainName, t)
              }
              .orElse {
                if (declaredOnly) None
                else {
                  val connectionInfo =
                    settings.appConfig.getConnection(settings.appConfig.connectionRef)
                  // getting metadata from snowflake is definitely too slow
                  if (connectionInfo.isSnowflake()) {
                    JdbcDbUtils
                      .extractColumnsUsingInformationSchema(
                        connectionInfo,
                        domainName,
                        tableName
                      )
                      .toOption
                      .map { colsAndTypes =>
                        val t = TableWithNameAndType(
                          tableName,
                          colsAndTypes
                            .map(it =>
                              (
                                it._1,
                                PrimitiveType
                                  .fromSQLType(
                                    connectionInfo.getJdbcEngineName().toString,
                                    it._2,
                                    this
                                  )
                                  .toString,
                                None
                              )
                            )
                        )
                        (domainName, t)
                      }
                  } else {

                    val attrs =
                      new ExtractSchema(this)
                        .extractTable(domainName, tableName, None, accessToken)
                        .toOption
                        .filter(_.tables.nonEmpty)
                        .map { it =>
                          logger.info(s"Extracted schema for $domainName.$tableName from DB source")
                          val attrs =
                            it.tables.head.attributes.map(attr => (attr.name, attr.`type`, None))
                          attrs
                        }
                        .getOrElse {
                          logger.warn(
                            s"Table $domainName.$tableNames not found in external schemas"
                          )
                          Nil
                        }

                    Some((domainName, TableWithNameAndType(tableName, attrs)))
                  }
                }
              }
        }
      domainNameAndTable.map { case (domain, table) => (database, domain, table) }
    }
  }

  def tableOnly(tableName: String): Try[TableDesc] =
    Try {
      val components = tableName.split('.')
      val domainName = components(0)
      val tablePartName = components(1)

      val folder = DomainInfo.path(domainName)
      val desc = loadTableRef(tablePartName + ".sl.yml", raw = false, folder)
      desc.copy(table = docResolver().table(desc.table))
    }

  /** The domains of the load area, limited to the given domains and tables, all of them when Nil.
    * The limits apply to the cached domains too, and a domain left without table is dropped.
    */
  def domains(
    domainNames: List[String] = Nil,
    tableNames: List[String] = Nil,
    reload: Boolean = false,
    raw: Boolean = false
  ): List[DomainInfo] = {
    _domains match {
      // raw is used only for special use cases so we force it to reload
      case Some(domains) if domains.nonEmpty && !reload && !raw =>
        val requestedDomains =
          if (domainNames.isEmpty) domains
          else domains.filter(domain => domainNames.contains(domain.name))
        if (tableNames.isEmpty) requestedDomains
        else
          requestedDomains
            .map(d => d.copy(tables = d.tables.filter(table => tableNames.contains(table.name))))
            .filter(_.tables.nonEmpty)
      case _ =>
        val (_, domains) = initDomains(domainNames, tableNames, raw)
        domains
    }
  }

  @volatile private[handlers] var _domainErrors: List[ValidationMessage] = Nil
  @volatile private[handlers] var _domains: Option[List[DomainInfo]] = None

  @volatile private var _docBlocks: Option[(List[(String, Long, Long)], DocBlocks)] = None

  /** Doc blocks read from the .md files under metadata/docs, reloaded when one of them changes. */
  def docBlocks(): DocBlocks = synchronized {
    val docsDir = new Path(DatasetArea.metadata, "docs")
    val fingerprint = filesFingerprint(docsDir, ".md")
    _docBlocks match {
      case Some((`fingerprint`, blocks)) => blocks
      case _ =>
        val (blocks, warnings) = DocBlocks.load(storage, docsDir)
        warnings.foreach(w => logger.warn(w))
        _docBlocks = Some(fingerprint -> blocks)
        blocks
    }
  }

  /** Resolves the doc references in the descriptions of a model loaded with Jinja applied. */
  private def docResolver() = new DocBlocks.Resolver(docBlocks(), w => logger.warn(w))

  /** Path, modification time and size of every file with the extension under folder. Listing is
    * cheap next to parsing, so it tells whether what was loaded from the folder is still current,
    * deleted files included.
    */
  private def filesFingerprint(folder: Path, extension: String): List[(String, Long, Long)] =
    if (storage.exists(folder))
      storage
        .list(folder, extension = extension, recursive = true)
        .map(f => (f.path.toString, f.modificationInstant.toEpochMilli, f.fileSizeInBytes))
        .sorted
    else
      Nil

  @volatile private var _externals = List.empty[DomainInfo]
  @volatile private var _externalsFingerprint: Option[List[(String, Long, Long)]] = None

  /** Names, lowercase, of the external domains whose `_config.sl.yml` writes their `database` with
    * a Jinja expression, read from the raw files when the externals are loaded.
    */
  @volatile private var _externalsWithVariableDatabase = Set.empty[String]

  private def externalsFingerprint(): List[(String, Long, Long)] =
    filesFingerprint(DatasetArea.external, ".sl.yml")

  @volatile private var _externalsCheckedAt = Long.MinValue

  /** How long externals() trusts its cache before listing the externals folder again. Callers look
    * tables up one at a time (findTableInObjects), so checking on every call would list the folder
    * once per table, which is slow on object storage.
    */
  @volatile private[handlers] var externalsRecheckIntervalMs: Long = 2000

  /** External domains, reloaded when a file under the externals folder was added, changed or
    * removed since the last load, so a long-running process such as starlake-api does not serve
    * stale externals. The folder is listed at most once per externalsRecheckIntervalMs.
    */
  def externals(): List[DomainInfo] = synchronized {
    val now = System.nanoTime()
    val recheck = _externalsFingerprint.isEmpty ||
      (now - _externalsCheckedAt) / 1000000 >= externalsRecheckIntervalMs
    if (recheck) {
      val fingerprint = externalsFingerprint()
      if (!_externalsFingerprint.contains(fingerprint)) loadExternals(fingerprint)
      _externalsCheckedAt = now
    }
    _externals
  }

  /** Reloads every external domain from disk. */
  def loadExternals(): List[DomainInfo] = synchronized {
    loadExternals(externalsFingerprint())
  }

  private def loadExternals(fingerprint: List[(String, Long, Long)]): List[DomainInfo] = {
    _externals =
      if (fingerprint.isEmpty) Nil
      else {
        val (valid, invalid) = loadDomains(DatasetArea.external, Nil, Nil, raw = false)
        invalid.foreach {
          case Failure(err) =>
            logger.warn(
              s"There is one or more invalid Yaml files in your externals folder:${Utils.exceptionAsString(err)}"
            )
          case Success(_) => // ignore
        }
        valid.collect { case Success(domain) => domain }
      }
    _externalsWithVariableDatabase =
      if (fingerprint.isEmpty) Set.empty
      else
        deserializedDomains(DatasetArea.external, Nil, raw = true).collect {
          case (_, Success(domain)) if domain.database.exists(SchemaHandler.isJinjaExpression) =>
            domain.name.toLowerCase
        }.toSet
    _externalsFingerprint = Some(fingerprint)
    _externalsCheckedAt = System.nanoTime()
    _externals
  }

  /** The external domains as the SQL of a task resolves them (#2038).
    *
    * The `database` of an external domain is kept only when its `_config.sl.yml` writes it with a
    * Jinja expression, such as `database: "{{producer_project_id}}"`, which selects the database of
    * each environment. A literal value is dropped: it is the project a table was extracted from, as
    * `extract-bq-schema --external` and `autoExportSchema` write it, and it would make every
    * environment read the database of the one it was extracted in; the table then gets the default
    * database, as before. An external domain cited in SQL with a literal database keeps being read
    * through a three-part name written in the SQL.
    *
    * The externals are left out when they cannot be read: the SQL of a task did not depend on them
    * before.
    */
  def externalsForSql(): List[DomainInfo] =
    Try(synchronized((externals(), _externalsWithVariableDatabase))) match {
      case Success((domains, withVariableDatabase)) =>
        domains.map { domain =>
          if (withVariableDatabase.contains(domain.name.toLowerCase)) domain
          else domain.copy(database = None)
        }
      case Failure(e) =>
        logger.warn(
          s"The external domains could not be read; table references are resolved without them: ${e.getMessage}"
        )
        Nil
    }

  def listDagNames(): List[String] =
    DagHandler.listDagNames(storage)

  def checkDagNameValidity(dagRef: String): Either[List[ValidationMessage], Boolean] =
    DagHandler.checkDagNameValidity(dagRef, storage)

  def deserializedDagGenerationConfigs(dagPath: Path): Map[String, DagInfo] =
    DagHandler.deserializedDagGenerationConfigs(dagPath, storage)

  /** Global dag generation config can only be defined in "dags" folder in the metadata folder.
    * Override of dag generation config can be done inside domain config file at domain or table
    * level.
    */
  def loadDagGenerationConfigs(instantiateVars: Boolean): Map[String, DagInfo] =
    DagHandler.loadDagGenerationConfigs(storage, instantiateVars)

  /** All defined domains Domains are defined under the "domains" folder in the metadata folder
    */
  @throws[Exception]
  private def initDomains(
    domainNames: List[String] = Nil,
    tableNames: List[String] = Nil,
    raw: Boolean = false
  ): (List[ValidationMessage], List[DomainInfo]) = {
    val area = DatasetArea.load
    val (validDomainsFile, invalidDomainsFiles) =
      loadDomains(area, domainNames, tableNames, raw)

    val domains = validDomainsFile
      .collect { case Success(domain) => domain }
      .map(domain => this.fromXSD(domain))

    val (nonEmptyDomains, emptyDomains) = domains.partition(_.tables.nonEmpty)
    emptyDomains.foreach { domain =>
      logger.warn(s"Domain ${domain.name} discarded because it's empty")
    }
    val nameErrors = Utils.duplicates(
      "Domain name",
      nonEmptyDomains.map(_.name),
      s"%s is defined %d times. A domain can only be defined once."
    ) match {
      case Right(_) => Nil
      case Left(errors) =>
        errors
    }
    val directoryErrors = checkDomainDirectories(nonEmptyDomains)
    if (nameErrors.isEmpty && directoryErrors.isEmpty && !raw) {
      // Only the whole project is cached: a part of it would hide the other domains and tables
      this._domains = if (domainNames.isEmpty && tableNames.isEmpty) Some(nonEmptyDomains) else None
      DatasetArea.initDomains(storage, nonEmptyDomains.map(_.name))
    }

    invalidDomainsFiles.foreach {
      case Failure(err) =>
        logger.error(
          s"There is one or more invalid Yaml files in your domains folder:${err.getMessage}"
        )
      case Success(_) => // ignore
    }
    this._domainErrors = nameErrors ++ directoryErrors
    this._domainErrors.foreach(err => logger.error(err.toString()))
    (this._domainErrors, nonEmptyDomains)
  }

  /** Several domains may share the same landing directory (managed file-receiver pattern: an
    * upstream system drops the files of many functional domains into a single directory) provided
    * routing a file to a table stays deterministic. Determinism is checked textually: a table
    * filename pattern declared verbatim by more than one table of the sharing domains is rejected.
    * Patterns that differ as strings but still match the same filenames (e.g. "clients-.*" vs ".*")
    * cannot be detected here; keeping the shared patterns effectively disjoint remains the user's
    * responsibility, hence the warning logged on the accept path.
    */
  private def checkDomainDirectories(
    domains: List[DomainInfo]
  ): List[ValidationMessage] = {
    val sharedDirectories =
      domains
        .flatMap(domain => domain.resolveDirectoryOpt().map(_ -> domain))
        .groupMap { case (directory, _) => directory } { case (_, domain) => domain }
        .filter { case (_, sharingDomains) => sharingDomains.size > 1 }
        .toList
        .sortBy { case (directory, _) => directory }
    sharedDirectories.flatMap { case (directory, sharingDomains) =>
      val declaringDomainsByPattern =
        sharingDomains
          .flatMap(domain => domain.tables.map(table => table.pattern.pattern() -> domain.name))
          .groupMap { case (pattern, _) => pattern } { case (_, domainName) => domainName }
      val duplicatedPatterns =
        declaringDomainsByPattern
          .filter { case (_, declaringDomains) => declaringDomains.size > 1 }
          .toList
          .sortBy { case (pattern, _) => pattern }
      if (duplicatedPatterns.isEmpty) {
        logger.warn(
          s"Domain directory $directory is shared by domains ${sharingDomains.map(_.name).sorted.mkString(", ")}. " +
          s"No table filename pattern is declared twice across them, but make sure their patterns are effectively disjoint: " +
          s"a file matching tables of several domains would make its routing non-deterministic."
        )
        Nil
      } else {
        duplicatedPatterns.map { case (pattern, declaringDomains) =>
          ValidationMessage(
            Error,
            "Domain directory",
            s"$directory is shared by domains ${sharingDomains.map(_.name).sorted.mkString(", ")} and the table pattern '$pattern' " +
            s"is declared by ${declaringDomains.size} tables (in domain(s) ${declaringDomains.distinct.sorted
                .mkString(", ")}). " +
            s"Domains may share a directory only when their table filename patterns are disjoint."
          )
        }
      }
    }
  }

  private def loadDomains(
    area: Path,
    domainNames: List[String] = Nil,
    tableNames: List[String] = Nil,
    raw: Boolean
  ): (List[Try[DomainInfo]], List[Try[DomainInfo]]) = {
    val resolver = docResolver()
    val (validDomainsFile, invalidDomainsFiles) =
      deserializedDomains(area, domainNames, raw)
        .map {
          case (path, Success(domain)) =>
            logger.info(s"Loading domain from $path")
            val folder = path.getParent()
            val schemaRefs = loadTableRefs(tableNames, raw, folder, LocalDateTime.MIN)
            val tables = Option(domain.tables).getOrElse(Nil) ::: schemaRefs
            val finalTables =
              if (raw) tables
              else
                tables.map { t =>
                  // Once merged, the metadata of the table no longer tells where it comes from
                  if (t.inheritsPositionHeader(domain.metadata))
                    logger.warn(
                      s"Table ${domain.name}.${t.name} inherits withHeader: true from its domain: the first line of each of its POSITION files is skipped. Set withHeader on the table to choose"
                    )
                  t.copy(metadata = Some(t.mergedMetadata(domain.metadata)))
                }
            logger.info(s"Successfully loaded Domain  in $path")
            val loaded = domain.copy(tables = finalTables)
            Success(if (raw) loaded else resolver.domain(loaded))
          case (path, Failure(e)) =>
            logger.error(s"Failed to load domain in $path")
            Utils.logException(logger, e)
            Failure(e)
        }
        .partition(_.isSuccess)
    (validDomainsFile, invalidDomainsFiles)
  }

  def loadTableRefs(
    tableNames: List[String] = Nil,
    raw: Boolean,
    folder: Path,
    lastUpdated: LocalDateTime
  ): List[SchemaInfo] = {
    val tableRefNames =
      storage
        .list(folder, extension = ".sl.yml", since = lastUpdated, recursive = true)
        .map(_.path.getName())
        .filter(!_.startsWith("_config."))

    val requestedTables =
      if (tableNames.isEmpty)
        tableRefNames
      else {
        tableRefNames.filter(tableNames.map(_ + ".sl.yml").contains(_))
      }

    val schemaRefs = requestedTables
      .map { tableRefName => loadTableRef(tableRefName, raw, folder) }
      .map(_.table)
    schemaRefs
  }

  def loadTableRef(
    tableRefName: String,
    raw: Boolean,
    folder: Path
  ): TableDesc = {
    val schemaPath = new Path(folder, tableRefName)
    logger.debug(s"Loading schema from $schemaPath")
    val tableDesc =
      YamlSerde
        .deserializeYamlTables(
          if (raw)
            storage.read(schemaPath)
          else
            Utils
              .parseJinja(storage.read(schemaPath), activeEnvVars()),
          schemaPath.toString
        )
        .head
    val namedTableDesc =
      if (tableDesc.table.name.isEmpty)
        tableDesc.copy(table = tableDesc.table.copy(name = tableRefName))
      else
        tableDesc
    if (namedTableDesc.table.name != tableRefName.dropRight(".sl.yml".length))
      logger.warn(
        s"Table name ${namedTableDesc.table.name} in ${schemaPath.toString} is different from the file name ${tableRefName}"
      )
    namedTableDesc
  }

  private def checkVarsAreDefined(path: Path): Set[ValidationMessage] = {
    val content = storage.read(path)
    checkVarsAreDefined(path, content)
  }

  private def checkVarsAreDefined(path: Path, content: String): Set[ValidationMessage] = {
    val vars = content.extractVars()
    val envVars = activeEnvVars().keySet
    val undefinedVars = vars.diff(envVars)
    undefinedVars.map(undefVar =>
      ValidationMessage(
        Warning,
        "Variable",
        s"""${path.getName} contains undefined var: ${undefVar}"""
      )
    )
  }

  def loadJobTasksFromFile(jobPath: Path, taskNames: List[String] = Nil): Try[AutoJobInfo] =
    for {
      jobDesc   <- loadJobDesc(jobPath)
      taskDescs <- loadAutoTasksInto(jobDesc, jobPath.getParent, taskNames)
    } yield taskDescs

  private def loadAutoTasksInto(
    jobDesc: AutoJobInfo,
    jobFolder: Path,
    taskNames: List[String] = Nil
  ): Try[AutoJobInfo] = {
    Try {
      // Load task refs and inject them in the job
      val autoTasksRefs = loadAutoTaskFiles(jobDesc, jobFolder, taskNames)

      val jobDescWithTaskRefs: AutoJobInfo =
        jobDesc.copy(tasks = Option(jobDesc.tasks).getOrElse(Nil) ::: autoTasksRefs)

      // set task name / domain / table and load sql/py file if any
      val tasks = jobDescWithTaskRefs.tasks.map { taskDesc =>
        buildAutoTaskInfo(jobDescWithTaskRefs, jobFolder, taskDesc)
      }
      val jobName = if (jobDesc.name.isEmpty) jobFolder.getName() else jobDesc.name
      // We do not check if task has a sql file associated with it, as it can be a python task

      val mergedTasks = jobDesc.default match {
        case Some(defaultTask) =>
          tasks.map { task =>
            defaultTask.merge(task)
          }
        case None =>
          tasks
      }
      // strip comments from SQL
      val mergedTasksWithStrippedComments = mergedTasks.map { task =>
        task.copy(
          presql = task.presql.map(sql => SQLUtils.stripComments(sql)),
          sql = task.sql.map(sql => SQLUtils.stripComments(sql)),
          postsql = task.postsql.map(sql => SQLUtils.stripComments(sql))
        )
      }
      // copy so that comment and any other field read from _config.sl.yml survive
      docResolver().job(jobDesc.copy(name = jobName, tasks = mergedTasksWithStrippedComments))
    } match {
      case Success(value) => Success(value)
      case Failure(exception) =>
        Failure(new Exception(s"Invalid Job file: $jobFolder(${exception.getMessage})", exception))
    }
  }

  /** Renders a task .sql file when the project is loaded. `sl_incremental` is only known when the
    * task runs: when the file, without its comments, refers to it, the tags that depend on it stay
    * in the output and the task renders them at run time.
    */
  private def parseTaskSqlJinja(content: String): String =
    if (IncrementalVariable.mentionedIn(List(SQLUtils.stripComments(content))))
      Utils.parseJinjaDeferringIncremental(content, activeEnvVars())
    else
      Utils.parseJinja(content, activeEnvVars())

  /** Reads a task .sl.yml or a job _config.sl.yml, rendered as [[parseTaskSqlJinja]] renders a .sql
    * file. The tags of `sl_incremental` are written back into the YAML: when it no longer reads,
    * the error names the file and the variable.
    */
  private def readTaskYaml[T](path: Path)(deserialize: String => T): T = {
    val content = storage.read(path)
    if (IncrementalVariable.mentionedIn(List(content))) {
      val rendered = Utils.parseJinjaDeferringIncremental(content, activeEnvVars())
      Try(deserialize(rendered)) match {
        case Success(value) => value
        case Failure(e)     => throw new IncrementalYamlException(path.toString, e)
      }
    } else
      deserialize(Utils.parseJinja(content, activeEnvVars()))
  }

  private def loadJobDesc(jobPath: Path): Try[AutoJobInfo] =
    Try {
      logger.info("Loading job " + jobPath)
      val jobDesc =
        if (storage.exists(jobPath)) {
          val autoJobDesc =
            readTaskYaml(jobPath)(YamlSerde.deserializeYamlTransform(_, jobPath.toString).get)
          if (autoJobDesc.getName().isEmpty)
            autoJobDesc.copy(name = jobPath.getParent.getName)
          else
            autoJobDesc
        } else {
          // no _config.sl.yml file. Dir name is the job name
          AutoJobInfo(name = jobPath.getParent.getName, tasks = Nil)
        }

      if (jobDesc.name != jobPath.getParent.getName)
        logger.warn(
          s"Job name ${jobDesc.name} in ${jobPath.toString} is different from the folder name ${jobPath.getParent.getName}"
        )

      jobDesc
    }

  def buildAutoTaskInfo(
    jobDesc: AutoJobInfo,
    jobFolder: Path,
    taskDesc: AutoTaskInfo
  ): AutoTaskInfo = {
    val (taskShortName, tableName) = (taskDesc.name, taskDesc.table) match {
      case ("", "") =>
        throw new Exception(
          s"Task name or table must be defined for $taskDesc in ${jobFolder}"
        )
      case ("", table) =>
        (table, table)
      case (name, "") =>
        (name, name)
      case (name, table) =>
        (name, table)
    }
    // Domain name may be set explicitly or else we use the folder name
    val domainName = if (taskDesc.domain.isEmpty) jobFolder.getName else taskDesc.domain

    val filenamePrefix =
      if (taskDesc._filenamePrefix.isEmpty) taskShortName else taskDesc._filenamePrefix

    // task name is set explicitly and we always prefix it with the domain name except if it is already prefixed.
    val taskWithName = taskDesc.copy(
      domain = domainName,
      table = tableName,
      name = taskShortName,
      _filenamePrefix = filenamePrefix
    )

    val taskCommandFile: Option[Path] =
      taskCommandPath(jobFolder, taskWithName._filenamePrefix)

    val taskWithCommand = taskCommandFile
      .map { taskFile =>
        if (taskFile.toString.endsWith(".py"))
          taskWithName.copy(
            python = Some(taskFile)
          )
        else {
          val sqlContentRaw = storage.read(taskFile)
          val sqlContent = parseTaskSqlJinja(sqlContentRaw)
          val sqlTask = SqlTaskExtractor(sqlContent)
          val preSql = sqlTask.presql ++ taskWithName.presql
          val postSql = taskWithName.postsql ++ sqlTask.postsql
          taskWithName.copy(
            presql = preSql,
            sql = Option(sqlTask.sql),
            postsql = postSql
          )
        }
      }
      .getOrElse(taskWithName)

    // grants list can be set to a comma separated list in YAML , and transformed to a list while parsing
    val taskFinal =
      taskWithCommand.copy(
        rls = taskWithName.rls.map(rls => {
          val grants = rls.grants.flatMap(_.replaceAll("\"", "").split(','))
          rls.copy(grants = grants)
        }),
        acl = taskWithName.acl.map(acl => {
          val grants = acl.grants.flatMap(_.replaceAll("\"", "").split(','))
          acl.copy(grants = grants)
        })
      )

    // We do not check if task has a sql file associated with it, as it can be a python task

    val mergedTask = jobDesc.default match {
      case Some(defaultTask) =>
        defaultTask.merge(taskFinal)
      case None =>
        taskFinal
    }

    // apply refs
    val outputRef =
      mergedTask.database match {
        case Some(db) =>
          refs().getOutputRef(db, mergedTask.domain, mergedTask.table)
        case None =>
          refs().getOutputRef(mergedTask.domain, mergedTask.table)
      }
    val withRefTask =
      outputRef match {
        case Some(ref) =>
          mergedTask.copy(
            database = if (ref.database.isEmpty) None else Some(ref.database),
            domain = ref.domain,
            table = ref.table
          )
        case None =>
          mergedTask
      }

    // strip comments from SQL
    val taskWithStrippedComments =
      withRefTask.copy(
        presql = withRefTask.presql.map(sql => SQLUtils.stripComments(sql)),
        sql = withRefTask.sql.map(sql => SQLUtils.stripComments(sql)),
        postsql = withRefTask.postsql.map(sql => SQLUtils.stripComments(sql))
      )

    taskWithStrippedComments
  }

  private def loadAutoTaskFiles(
    jobDesc: AutoJobInfo,
    folder: Path,
    taskNames: List[String] = Nil
  ): List[AutoTaskInfo] = {
    // List[(prefix, filename, extension)]
    val taskNamesPrefix =
      taskNames.map(taskName => taskName + ".") // we search for any .sl.yml or .sql or .py or .***
    val allFiles =
      storage
        .list(folder, recursive = true)
        .map(_.path.getName())
        .filter(name =>
          !name.startsWith("_config.") &&
          (taskNames.isEmpty || taskNamesPrefix
            .exists(t => name.toLowerCase().startsWith(t.toLowerCase())))
        )
        .flatMap { filename =>
          // improve the code below to handle more than one extension
          List("sl.yml", "sql", "sql.j2", "py")
            .find(ext => filename.endsWith(s".$ext"))
            .map { ext =>
              val taskFileNameWithoutExt = filename.substring(0, filename.length - s".$ext".length)
              (taskFileNameWithoutExt, filename, ext)
            }
        }
    val ymlFiles = allFiles.filter { case (taskName, filename, ext) => ext == "sl.yml" }
    val sqlPyFiles = allFiles.filter { case (taskName, filename, ext) =>
      (ext == "sql" || ext == "sql.j2" || ext == "py") &&
      !ymlFiles.exists(_._1.equalsIgnoreCase(taskName)) &&
      !jobDesc.tasks.exists(_.name.equalsIgnoreCase(taskName))
    }
    val autoTasksRefNames: List[(String, String, String)] = ymlFiles ++ sqlPyFiles
    val autoTasksRefs = autoTasksRefNames.flatMap {
      case (taskFileNameWithoutExt, taskFilename, extension) =>
        val taskFullName = jobDesc.name + "." + taskFileNameWithoutExt
        extension match {
          case "sl.yml" =>
            Try {
              val taskPath = new Path(folder, taskFilename)
              val taskDesc =
                readTaskYaml(taskPath)(YamlSerde.deserializeYamlTask(_, taskPath.toString))
                  .copy(name = taskFileNameWithoutExt)

              val finalDomain = if (taskDesc.domain.isEmpty) jobDesc.name else taskDesc.domain
              val finalTable =
                if (taskDesc.table.isEmpty) taskFileNameWithoutExt else taskDesc.table
              taskDesc.copy(
                _filenamePrefix = taskFileNameWithoutExt,
                domain = finalDomain,
                table = finalTable
              )
            } match {
              // the task asked for by name fails with its error instead of not being found
              case Failure(e: IncrementalYamlException) if taskNames.nonEmpty =>
                logger.error(e.getMessage, e)
                throw e
              case Failure(e) =>
                e.printStackTrace()
                logger.error(e.getMessage, e)
                None
              case Success(value) => Some(value)
            }
          case _ =>
            Some(
              AutoTaskInfo(
                name = taskFileNameWithoutExt,
                sql = None,
                database = None,
                domain = "",
                table = "",
                _filenamePrefix = taskFileNameWithoutExt,
                taskTimeoutMs = None
              )
            )
        }
    }
    autoTasksRefs
  }

  /** @param basePath
    * @param filePrefix
    * @param extensions
    * @return
    *   (path, prefix, extension)
    */
  def getTaskPathDetails(
    basePath: Path,
    filePrefix: String,
    extensions: List[String]
  ): Option[(Path, String, String)] = {
    extensions.flatMap { extension =>
      val path = new Path(basePath, s"$filePrefix.$extension")
      if (storage.exists(path)) {
        val prefix = path.getName.substring(0, path.getName.length - s".$extension".length)
        Some(path, prefix, extension)
      } else
        None
    }.headOption
  }

  /** @param basePath
    * @param sqlFilePrefix
    * @return
    *   (path, prefix, extension)
    */
  private def taskCommandPath(
    basePath: Path,
    sqlFilePrefix: String
  ): Option[Path] = {
    getTaskPathDetails(basePath, sqlFilePrefix, List("sql", "sql.j2", "py")).map {
      case (path, prefix, extension) => path
    }
  }

  def jobs(reload: Boolean = false): List[AutoJobInfo] = {
    if (_jobs.get().isEmpty || reload) {
      val (errors, validJobs) = loadJobs()
      _jobs.set(validJobs)
      this._jobErrors = errors
    }
    _jobs.get()
  }

  def iamPolicyTags(): Option[IamPolicyTags] = {
    val path = DatasetArea.iamPolicyTags()
    if (storage.exists(path))
      Some(YamlSerde.deserializeIamPolicyTags(storage.read(path)))
    else {
      Utils.printOut(s"Warning: No IAM policy tags found in $path")
      None
    }
  }

  def tasks(reload: Boolean = false): List[AutoTaskInfo] = {
    if (reload) {
      val (errors, validJobs) = loadJobs()
      _jobs.set(validJobs)
      this._jobErrors = errors
    }
    jobs().flatMap(_.tasks)
  }

  def taskByFullName(taskFullName: String): Try[AutoTaskInfo] = Try {
    val allTasks = tasks()
    allTasks
      .find(t => t.fullName().equalsIgnoreCase(taskFullName))
      .getOrElse(throw new StarlakeNotFoundException(s"Task $taskFullName not found"))
  }
  def taskByTableName(domain: String, table: String): Option[AutoTaskInfo] = {
    val allTasks = tasks()
    allTasks.find(t => t.domain.equalsIgnoreCase(domain) && t.table.equalsIgnoreCase(table))
  }

  def taskByTableName(tableFullName: String): Option[AutoTaskInfo] = {
    val components = tableFullName.split('.')
    val domain = components(components.length - 2)
    val table = components(components.length - 1)
    val allTasks = tasks()
    allTasks.find(t => t.domain.equalsIgnoreCase(domain) && t.table.equalsIgnoreCase(table))
  }

  def taskOnly(
    taskFullName: String,
    reload: Boolean = false
  ): Try[AutoTaskInfo] = {
    val refs = loadRefs()
    if (refs.refs.isEmpty) {
      val components = taskFullName.split('.')
      require(
        components.length == 2,
        s"Task name $taskFullName should be composed of domain and task name separated by a dot"
      )
      val domainName = components(0)
      val taskPartName = components(1)
      val loadedTask =
        if (reload)
          None
        else
          _jobs.get().flatMap(_.tasks).find(_.fullName().equalsIgnoreCase(taskFullName))
      loadedTask match {
        case Some(task) =>
          Success(task)
        case None =>
          val taskDesc =
            for {
              directory <- settings
                .storageHandler()
                .listDirectories(DatasetArea.transform)
                .find(_.getName().equalsIgnoreCase(domainName))
                .map(Success(_)) // convert Option to Try
                .getOrElse(Failure(new NoSuchElementException(s"Domain not found $domainName")))
              configPath = new Path(directory, "_config.sl.yml")
              jobDesc <- loadJobTasksFromFile(configPath, List(taskPartName))
              taskDesc = jobDesc.tasks
                .find(_.fullName().equalsIgnoreCase(taskFullName))
                .getOrElse(
                  throw new Exception(s"Task $taskFullName not found in $directory")
                )
            } yield {
              val mergedTask = jobDesc.default match {
                case Some(defaultTask) =>
                  defaultTask.merge(taskDesc)
                case None =>
                  taskDesc
              }
              mergedTask
            }

          // The task is replaced in one step, once loaded: other threads running tasks of this job
          // ask for it in the meantime. It only goes away if it can no longer be loaded.
          def otherTasks(job: AutoJobInfo) =
            job.tasks.filterNot(_.fullName().equalsIgnoreCase(taskFullName))
          taskDesc match {
            case Success(task) =>
              updateJob(domainName)(job => job.copy(tasks = otherTasks(job) :+ task))
            case Failure(_) if reload =>
              updateJob(domainName)(job => job.copy(tasks = otherTasks(job)))
            case Failure(_) =>
          }

          // because taskOnly can only handle task named after folder and file names; a task file
          // that does not read once sl_incremental is deferred keeps its error
          taskDesc.recoverWith {
            case e if IncrementalYamlException.in(e).isEmpty => taskByFullName(taskFullName)
          }
      }
    } else {
      taskByFullName(taskFullName)
    }
  }

  @volatile private var _jobErrors: List[ValidationMessage] = Nil

  // Tasks running concurrently read and reload their job. A change goes through updateJobs, which
  // applies it to the latest list, so that it cannot overwrite the change of another thread.
  private val _jobs = new AtomicReference[List[AutoJobInfo]](Nil)

  /** @param update
    *   may run several times, so it must only compute the new list
    */
  private def updateJobs(update: List[AutoJobInfo] => List[AutoJobInfo]): Unit = {
    _jobs.updateAndGet(jobs => update(jobs))
    ()
  }

  private def updateJob(name: String)(update: AutoJobInfo => AutoJobInfo): Unit =
    updateJobs { jobs =>
      jobs.find(_.getName().equalsIgnoreCase(name)) match {
        case Some(job) => jobs.filterNot(_.getName().equalsIgnoreCase(name)) :+ update(job)
        case None      => jobs
      }
    }

  /** All Jobs are defined under the "transform" folder in the metadata folder
    */
  @throws[Exception]
  private def loadJobs(): (List[ValidationMessage], List[AutoJobInfo]) = {
    if (storage.exists(DatasetArea.transform)) {
      val directories = storage.listDirectories(DatasetArea.transform)
      val (validJobsFile, invalidJobsFile) = directories
        .map { directory =>
          val configPath = new Path(directory, "_config.sl.yml")
          val result = loadJobTasksFromFile(configPath)
          result match {
            case Success(_) =>
              logger.info(s"Successfully loaded Job $configPath")
            case Failure(e) =>
              logger.error(s"Failed to load Job $configPath")
              e.printStackTrace()
          }
          result
        }
        .partition(_.isSuccess)

      val validJobs = validJobsFile
        .collect { case Success(job) => job }

      val namePatternErrors = validJobs.filter(_.name.nonEmpty).map(_.name).flatMap { name =>
        if (!forceJobPrefixRegex.pattern.matcher(name).matches())
          Some(
            ValidationMessage(
              Error,
              "Transform",
              s"Transform with name $name should respect the pattern ${forceJobPrefixRegex.regex}"
            )
          )
        else
          None
      }

      val taskNamePatternErrors =
        validJobs.flatMap(_.tasks.filter(_.name.nonEmpty).map(_.fullName())).flatMap { name =>
          val components = name.split('.')
          if (components.length != 2) {
            Some(
              ValidationMessage(
                Error,
                "Task",
                s"Tasks with name $name should be prefixed with the domain name"
              )
            )
          } else if (!forceTaskPrefixRegex.pattern.matcher(components(1)).matches())
            Some(
              ValidationMessage(
                Error,
                "Task",
                s"Tasks with name ${components(1)} in domain ${components(0)} should respect the pattern ${forceTaskPrefixRegex.regex}"
              )
            )
          else
            None
        }
      (namePatternErrors ++ taskNamePatternErrors, validJobs)
    } else {
      (Nil, Nil)
    }
  }

  /** Find domain by name
    *
    * @param name
    *   : Domain name
    * @return
    *   Unique Domain referenced by this name.
    */
  def getDomain(name: String, raw: Boolean = false): Option[DomainInfo] =
    domains(domainNames = List(name), raw = raw).find(_.name == name)

  /** Return all schemas for a domain
    *
    * @param domain
    *   : Domain name
    * @return
    *   List of schemas for a domain, empty list if no schema or domain is found
    */
  def tables(domain: String): List[SchemaInfo] = getDomain(domain).map(_.tables).getOrElse(Nil)

  /** Get schema by name for a domain
    *
    * @param domainName
    *   : Domain name
    * @param schemaName
    *   : Sceham name
    * @return
    *   Unique Schema with this name for a domain
    */
  def table(domainName: String, schemaName: String): Option[SchemaInfo] =
    for {
      domain <- getDomain(domainName)
      schema <- domain.tables.find(_.name == schemaName)
    } yield schema

  def tableByFinalName(domainName: String, schemaName: String): Option[SchemaInfo] =
    for {
      domain <- getDomain(domainName)
      schema <- domain.tables.find(_.finalName == schemaName)
    } yield schema

  def table(domainNameAndSchemaName: String): Option[SchemaInfo] = {
    val components = domainNameAndSchemaName.split('.')
    require(
      components.length >= 2,
      s"Table name $domainNameAndSchemaName should be composed of domain and table name separated by a dot"
    )
    val domainName = components(components.length - 2)
    val schemaName = components(components.length - 1)
    for {
      domain <- getDomain(domainName)
      schema <- domain.tables.find(_.name == schemaName)
    } yield schema
  }

  def fromXSD(domain: DomainInfo): DomainInfo = {
    val domainMetadata = domain.metadata
    val tables = domain.tables.map { table =>
      fromXSD(table, domainMetadata)
    }
    domain.copy(tables = tables)
  }

  def fromXSD(ymlSchema: SchemaInfo, domainMetadata: Option[Metadata]): SchemaInfo = {
    val metadata = ymlSchema.mergedMetadata(domainMetadata)
    metadata.getXsdPath() match {
      case None =>
        ymlSchema
      case Some(xsd) =>
        val xsdContent = storage.read(new Path(xsd))
        val sparkType = XSDToSchema.read(xsdContent)
        val topElement = sparkType.fields.map(field => TableAttribute(field))
        val (nonScripted, scripted) = topElement.head.attributes.partition(_.script.isEmpty)
        val xsdAttributes = nonScripted ++ scripted
        // val xsdAttributes = sordtedAttrs.head.attributes
        val merged = TableAttribute.mergeAll(
          xsdAttributes,
          ymlSchema.attributes,
          AttributeMergeStrategy(
            failOnContainerMismatch = true,
            failOnAttributesEmptinessMismatch = true,
            keepSourceDiffAttributesStrategy =
              DropAll, // Keep existing behavior but wonder if we should use KeepAllDiff
            attributePropertiesMergeStrategy = SourceFirst
          )
        )(this)
        ymlSchema.copy(attributes = merged)
    }
  }

  def getFullTableName(domain: DomainInfo, schema: SchemaInfo)(implicit
    settings: Settings
  ): String = {
    val databaseName = domain.database.orElse(settings.appConfig.getDefaultDatabase())
    databaseName match {
      case Some(db) =>
        s"$db.${domain.finalName}.${schema.finalName}"
      case None =>
        s"${domain.finalName}.${schema.finalName}"
    }
  }

  def getDatabase(domain: DomainInfo)(implicit settings: Settings): Option[String] =
    domain.database.orElse(settings.appConfig.getDefaultDatabase())
  // SL_DATABASE
  // default database

  def objects(): List[DomainInfo] = domains() ++ externals() ++ List(auditTables)

  def findTableInObjects(domain: String, table: String): Option[SchemaInfo] =
    objects()
      .find(_.name.equalsIgnoreCase(domain))
      .flatMap(_.tables.find(_.name.equalsIgnoreCase(table)))

  def objectJdbcDefinitions(): JdbcMetaData = {
    val jdbcMetadata = new JdbcMetaData("", "")
    objectNames().foreach(_.asSchemaDefinition(jdbcMetadata))
    jdbcMetadata
  }

  def objectsMap(): CaseInsensitiveMap[TableWithNameAndType] = {
    val map =
      objectNames().flatMap { domain =>
        domain.tables.map { table =>
          s"${domain.name}.${table.name}" -> table
        }
      }.toMap
    CaseInsensitiveMap(map)
  }

  def dependenciesAsSchemaString(query: String): List[String] = {
    val tables = SQLUtils.extractInputTableNamesWithFallback(query)

    val domainAndTables = tables.flatMap { table =>
      val components = table.split("\\.")
      if (components.length >= 2)
        Some((components.dropRight(1).last, components.last)) // domainName, tableName
      else
        None
    }

    val schemaHandler = settings.schemaHandler()
    val createTables =
      domainAndTables.flatMap { case (domainName, tableName) =>
        val createTable = schemaHandler.findTableInObjects(domainName, tableName).map { table =>
          val columns = table.attributes
            .map { col =>
              val colType =
                schemaHandler
                  .getType(col.`type`)
                  .map(_.primitiveType.toString)
                  .getOrElse(col.`type`)
              val commentStr = col.comment.map(c => s" COMMENT '$c'").getOrElse("")
              s"${col.name} $colType$commentStr"
            }
            .mkString(", ")
          s"CREATE TABLE $tableName ($columns)"
        }
        createTable
      }
    createTables
  }

  def dependenciesAsSchemaString(): List[String] = {
    val schemaHandler = settings.schemaHandler()
    val domainAndTables = objectsMap()
    val createTables =
      domainAndTables.flatMap { case (domainName, table) =>
        val createTable = schemaHandler.findTableInObjects(domainName, table.name).map { table =>
          val columns = table.attributes
            .map { col =>
              val colType =
                schemaHandler
                  .getType(col.`type`)
                  .map(_.primitiveType.toString)
                  .getOrElse(col.`type`)
              val commentStr = col.comment.map(c => s" COMMENT '$c'").getOrElse("")
              s"${col.name} $colType$commentStr"
            }
            .mkString(", ")
          s"CREATE TABLE ${table.name} ($columns)"
        }
        createTable
      }
    createTables.toList
  }

  /** List of all domain.table including tasks and externals
    *
    * @return
    *   List of all objects in the metadata
    */
  def objectNames(): List[DomainWithNameOnly] = {
    val domains = objects()
    val tableNames =
      domains.map { domain =>
        DomainWithNameOnly(
          domain.finalName,
          domain.tables
            .map { table =>
              TableWithNameAndType(
                table.finalName,
                table.attributes.map { attr =>
                  (attr.getFinalName(), attr.`type`, attr.comment)
                }.sorted
              )
            }
            .distinctBy(_.name.toLowerCase())
            .sortBy(_.name)
        )
      }
    val jobs = this.jobs()
    val taskNames =
      jobs
        .map { job =>
          DomainWithNameOnly(
            job.name,
            job.tasks
              .distinctBy(_.table.toLowerCase())
              .sortBy(_.table)
              .map { t =>
                val attrs = t.attributes.map { attr =>
                  (attr.getFinalName(), attr.`type`, attr.comment)
                }
                TableWithNameAndType(t.table, attrs)
              }
          )
        }
    val externalNames = this.externals().map { domain =>
      DomainWithNameOnly(
        domain.finalName,
        domain.tables
          .map { table =>
            TableWithNameAndType(
              table.finalName,
              table.attributes.map { attr =>
                (attr.getFinalName(), attr.`type`, attr.comment)
              }.sorted
            )
          }
          .sortBy(_.name)
      )
    }
    val all = merge(externalNames, tableNames, taskNames)
    val result = all.sortBy(_.name)
    result
  }

  def merge(tables: List[DomainWithNameOnly]*): List[DomainWithNameOnly] = {
    def toMap(list: List[DomainWithNameOnly]): Map[String, DomainWithNameOnly] = {
      list.flatMap { domain =>
        domain.tables.map { table =>
          s"${domain.name.toLowerCase()}.${table.name.toLowerCase()}" -> domain
        }
      }.toMap
    }
    var result = Map.empty[String, DomainWithNameOnly]
    tables.foreach { list =>
      val incoming = toMap(list)
      incoming.foreach { case (key, value) =>
        if (!result.keys.exists(k => k == key))
          result = result + (key -> value)
      }
    }
    result.values.toList
  }

  def saveToExternals(domains: List[DomainInfo]) = {
    saveTo(domains, DatasetArea.external)
    loadExternals()
  }

  def saveTo(domains: List[DomainInfo], outputPath: Path) = {
    domains.foreach { domain =>
      domain.writeDomainAsYaml(outputPath)(settings.storageHandler())
    }
  }

  lazy val auditTables: DomainInfo =
    DomainInfo(
      settings.appConfig.audit.getDomain(),
      tables = List(
        AuditLog.starlakeSchema,
        ExpectationReport.starlakeSchema,
        RejectedRecord.starlakeSchema
      )
    )

  def tableDeleted(domain: String, table: String): Unit = {
    domains().find(_.name.toLowerCase() == domain.toLowerCase()) match {
      case None =>
        logger.warn(s"Domain $domain not found")
      case Some(domain) =>
        val tablesToKeep = domain.tables.filterNot(_.name.toLowerCase() == table.toLowerCase())
        val updatedDomain = domain.copy(tables = tablesToKeep)
        _domains = Some(_domains.get.filterNot(_.name == domain.name) :+ updatedDomain)
    }
  }

  def taskDeleted(domain: String, task: String): Unit = {
    jobs().find(_.name.toLowerCase() == domain.toLowerCase()) match {
      case None =>
        logger.warn(s"Job $domain not found")
      case Some(job) =>
        updateJob(job.name) { current =>
          current.copy(tasks = current.tasks.filterNot(_.name.equalsIgnoreCase(task)))
        }
    }
  }

  def taskUpdated(
    domainName: String,
    taskName: String
  ): Try[Unit] = {
    taskDeleted(domainName, taskName)
    taskAdded(domainName, taskName)
  }

  def tableUpdated(
    domainName: String,
    tableName: String
  ): Try[Unit] = {
    tableDeleted(domainName, tableName)
    tableAdded(domainName, tableName)
  }

  def tableAdded(domain: String, table: String): Try[Unit] = {
    domains().find(_.name.toLowerCase() == domain.toLowerCase()) match {
      case None =>
        _domains = Some(_domains.getOrElse(Nil) :+ DomainInfo(domain))
      case Some(_) =>
      // do nothing
    }
    tableOnly(s"${domain}.${table}") match {
      case Success(tableDesc) =>
        _domains.getOrElse(Nil).find(_.name.toLowerCase() == domain.toLowerCase()) match {
          case None =>
            throw new Exception(s"Should not happen: Domain $domain not found")
          case Some(domain) =>
            val updatedTables =
              domain.tables.filterNot(_.name.equalsIgnoreCase(tableDesc.table.name))
            val updatedDomain = domain.copy(tables = updatedTables :+ tableDesc.table)
            _domains = Some(_domains.get.filterNot(_.name == domain.name) :+ updatedDomain)
            Success(())
        }
      case Failure(e) =>
        Failure(e)
    }
  }

  def taskAdded(domainName: String, taskName: String): Try[Unit] = {
    // Add the domain if it does not exist
    jobs().find(_.name.toLowerCase() == domainName.toLowerCase()) match {
      case None =>
        updateJobs { jobs =>
          if (jobs.exists(_.name.equalsIgnoreCase(domainName))) jobs
          else jobs :+ AutoJobInfo(domainName)
        }
      case Some(_) =>
      // do nothing
    }

    // Load the task and add it to the job, replace if it already exists
    taskOnly(s"${domainName}.${taskName}", reload = true) match {
      case Success(taskDesc) =>
        _jobs.get().find(_.name.toLowerCase() == domainName.toLowerCase()) match {
          case None =>
            throw new Exception(s"Should not happen: Job $domainName not found")
          case Some(job) =>
            updateJob(job.name) { current =>
              val updatedTasks = current.tasks.filterNot(_.name.equalsIgnoreCase(taskDesc.name))
              current.copy(tasks = updatedTasks :+ taskDesc)
            }
            Success(())
        }
      case Failure(e) =>
        Failure(e)
    }
  }

  def substituteRefTaskMainSQL(
    sql: String,
    connection: ConnectionInfo,
    allVars: Map[String, Any] = Map.empty
  ): String =
    SqlTransformations.substituteRefTaskMainSQL(
      sql,
      connection,
      refs(),
      domains(),
      tasks(),
      allVars,
      externalsForSql()
    )

  def transpileAndSubstituteSelectStatement(
    sql: String,
    connection: ConnectionInfo,
    allVars: Map[String, Any] = Map.empty,
    test: Boolean
  ): String =
    SqlTransformations.transpileAndSubstituteSelectStatement(
      sql,
      connection,
      refs(),
      domains(),
      tasks(),
      allVars,
      test,
      // `starlake test` runs on a local DuckDB that holds the test data of an external table under
      // "domain"."table": the database of the external domain must not be written there
      if (test) Nil else externalsForSql()
    )

  def deleteTablePK(
    domainName: String,
    tableName: String
  ): Try[Unit] =
    setTablePK(domainName, tableName, Nil)

  def setTablePK(
    domainName: String,
    tableName: String,
    pk: List[String]
  ): Try[Unit] = Try {
    val path = SchemaInfo.path(domainName, tableName)
    val content = storage.read(path)
    val tableDesc = YamlSerde.deserializeYamlTables(content, path.toString).head
    val table = tableDesc.table
    val tableWithPK = table.copy(primaryKey = pk)
    val updatedTableDesc = tableDesc.copy(table = tableWithPK)
    YamlSerde.serializeToPath(path, updatedTableDesc)(settings.storageHandler())
    tableUpdated(domainName, tableName)
  }

  def setTableFK(
    domainName: String,
    tableName: String,
    columnName: String,
    targetDomainName: String,
    targetTableName: String,
    targetColumnName: String
  ): Try[Unit] =
    setTableFK(
      domainName,
      tableName,
      columnName,
      Some(s"${targetDomainName}.${targetTableName}.${targetColumnName}")
    )

  def deleteTableFK(
    domainName: String,
    tableName: String,
    columnName: String
  ): Try[Unit] =
    setTableFK(domainName, tableName, columnName, None)

  def setTableFK(
    domainName: String,
    tableName: String,
    columnName: String,
    fk: Option[String]
  ): Try[Unit] = Try {
    val path = SchemaInfo.path(domainName, tableName)
    val content = storage.read(path)
    val tableDesc = YamlSerde.deserializeYamlTables(content, path.toString).head
    val table = tableDesc.table
    val tableWithFK = table.attributes.map { col =>
      if (col.name == columnName)
        col.copy(foreignKey = fk)
      else
        col
    }
    val updatedTable = table.copy(attributes = tableWithFK)
    val updatedTableDesc = tableDesc.copy(table = updatedTable)
    YamlSerde.serializeToPath(path, updatedTableDesc)(settings.storageHandler())
    tableUpdated(domainName, tableName)
  }

  def deleteTaskPK(
    domainName: String,
    tableName: String
  ): Try[Unit] =
    setTaskPK(domainName, tableName, Nil)

  def setTaskPK(
    domainName: String,
    tableName: String,
    pk: List[String]
  ): Try[Unit] = Try {
    val path = new Path(DatasetArea.transform, domainName + "/" + tableName + ".sl.yml")
    val content = storage.read(path)
    val taskInfo = YamlSerde.deserializeYamlTask(content, path.toString)

    val taskInfoWithPK = taskInfo.copy(primaryKey = pk)
    YamlSerde.serializeToPath(path, taskInfoWithPK)(settings.storageHandler())
    taskUpdated(domainName, tableName)
  }

  def streams(): CaseInsensitiveMap[String] =
    SchedulingQueries.streams(domains(), jobs())

  private def orderSchedules(orderBy: Option[String], schedules: List[ObjectSchedule]) =
    SchedulingQueries.orderSchedules(orderBy, schedules)

  def taskSchedules(orderBy: Option[String]): List[ObjectSchedule] =
    SchedulingQueries.taskSchedules(jobs(), orderBy)

  def tableSchedules(orderBy: Option[String]): List[ObjectSchedule] =
    SchedulingQueries.tableSchedules(domains(), orderBy)

  def allSchedules(orderBy: Option[String]): List[ObjectSchedule] =
    SchedulingQueries.allSchedules(jobs(), domains(), orderBy)

  def updateTableSchedule(obj: ObjectSchedule)(implicit settings: Settings) = {
    val domain = getDomain(obj.domain).getOrElse(
      throw new Exception(s"Domain ${obj.domain} not found")
    )
    val table = domain.tables
      .find(_.name.toLowerCase() == obj.table.toLowerCase())
      .getOrElse(
        throw new Exception(s"Table ${obj.table} not found in domain ${obj.domain}")
      )
    val metadata = table.metadata.getOrElse(
      Metadata()
    )
    val updatedMetadata = metadata.copy(schedule = obj.cron)
    val updatedTable = table.copy(metadata = Some(updatedMetadata))

    // Edit the file as written, so that only the schedule changes: the loaded table has its Jinja
    // applied, doc() references resolved and the domain metadata merged in.
    val path = SchemaInfo.path(domain.name, table.name)
    val tableToWrite =
      if (storage.exists(path)) {
        val raw = YamlSerde.deserializeYamlTables(storage.read(path), path.toString).head.table
        val rawMetadata = raw.metadata.getOrElse(Metadata())
        raw.copy(metadata = Some(rawMetadata.copy(schedule = obj.cron)))
      } else updatedTable
    YamlSerde.serializeToPath(path, tableToWrite)(settings.storageHandler())

    val updatedDomain = domain.copy(tables = domain.tables.map {
      case t if t.name.toLowerCase() == obj.table.toLowerCase() => updatedTable
      case t                                                    => t
    })
    _domains = _domains.map(ds =>
      ds.filterNot(_.name.toLowerCase() == domain.name.toLowerCase()) :+ updatedDomain
    )

  }
  def updateTaskSchedule(obj: ObjectSchedule)(implicit settings: Settings) = {
    val job = jobs()
      .find(_.name.toLowerCase() == obj.domain.toLowerCase())
      .getOrElse(
        throw new Exception(s"Job ${obj.domain} not found")
      )
    val task = job.tasks
      .find(_.getTableName().toLowerCase() == obj.table.toLowerCase())
      .getOrElse(
        throw new Exception(s"Task ${obj.table} not found in job ${obj.domain}")
      )
    val updatedTask = task.copy(schedule = obj.cron)

    // Edit the file as written when there is one, so that only the schedule changes
    val path = new Path(DatasetArea.transform, s"${job.name}/${obj.table}.sl.yml")
    val taskToWrite =
      if (storage.exists(path))
        YamlSerde.deserializeYamlTask(storage.read(path), path.toString).copy(schedule = obj.cron)
      else updatedTask
    YamlSerde.serializeToPath(path, taskToWrite)(settings.storageHandler())

    updateJob(job.name) { current =>
      current.copy(
        tasks = current.tasks.map {
          case t if t.getTableName().toLowerCase() == obj.table.toLowerCase() => updatedTask
          case t                                                              => t
        }
      )
    }
  }

  def external(domain: String, table: String): Option[SchemaInfo] = {
    externals().find(_.name.equalsIgnoreCase(domain)).flatMap { domainInfo =>
      domainInfo.tables.find(_.name.equalsIgnoreCase(table))
    }
    None
  }
  def attributesAsDiff(
    domain: String,
    table: String,
    accessToken: Option[String]
  ): List[Attribute] = {
    taskByTableName(domain, table).filter(it => it.attributes.nonEmpty) match {
      case Some(taskInfo) =>
        logger.info(s"Found task for $domain.$table from transform")
        taskInfo.attributes.map(_.toDiffAttribute())
      case None =>
        // If the task does not exist, we return undefined for all columns
        this.tableByFinalName(domain, table).filter(it => it.attributes.nonEmpty) match {
          case Some(schemaInfo) =>
            logger.info(s"Found schema for $domain.$table from load")
            schemaInfo.attributes.map(_.toDiffAttribute())
          case None =>
            external(domain, table).filter(it => it.attributes.nonEmpty) match {
              case Some(externalSchema) =>
                logger.info(s"Found external schema for $domain.$table from external")
                externalSchema.attributes.map(_.toDiffAttribute())
              case None =>
                val connectionInfo =
                  settings.appConfig.getConnection(settings.appConfig.connectionRef)
                if (
                  connectionInfo.isSnowflake()
                ) // getting metadata from snowflake is definitely too slow
                  JdbcDbUtils.extractColumnsUsingInformationSchema(
                    connectionInfo,
                    domain,
                    table
                  ) match {
                    case Success(cols) =>
                      logger.info(s"Extracted schema for $domain.$table from Snowflake source")
                      cols
                        .map { case (colName, colType) =>
                          TableAttribute(
                            name = colName,
                            `type` = PrimitiveType
                              .fromSQLType(
                                connectionInfo.getJdbcEngineName().toString,
                                colType,
                                this
                              )
                              .toString
                          )

                        }
                        .map(_.toDiffAttribute())
                    case Failure(exception) =>
                      logger.warn(
                        s"Table $domain.$table not found in Snowflake source",
                        exception
                      )
                      Nil
                  }
                else {
                  new ExtractSchema(this)
                    .extractTable(domain, table, None, accessToken)
                    .toOption
                    .filter(_.tables.nonEmpty)
                    .map { it =>
                      logger.info(s"Extracted schema for $domain.$table from DB source")
                      it.tables.head.attributes.map(_.toDiffAttribute())
                    }
                    .getOrElse {
                      logger.warn(s"Table $domain.$table not found in external schemas")
                      Nil
                    }
                }
            }
        }
    }
  }

  def syncApplySqlWithYaml(
    taskFullName: String,
    list: List[(TableAttribute, AttributeStatus)],
    optSql: Option[String]
  ): Unit = {
    settings.schemaHandler().taskByFullName(taskFullName) match {
      case Success(task) =>
        syncApplySqlWithYaml(task, list, optSql)
      case Failure(exception) =>
        logger.error(s"Failed to get task $taskFullName", exception)
        throw exception
    }
  }

  def syncApplySqlWithYaml(
    task: AutoTaskInfo,
    list: List[(TableAttribute, AttributeStatus)],
    optSql: Option[String]
  ): AutoTaskInfo = {
    logger.debug(s"Diff SQL attributes with YAML for task ${task.getName()}: $list")
    if (list.nonEmpty) {
      val incomingAttributes = list.filterNot(_._2 == AttributeStatus.REMOVED).map(_._1)
      // A SELECT returns at least one column: none means that its columns were not read (#1949)
      if (incomingAttributes.isEmpty && task.attributes.nonEmpty)
        throw new IllegalStateException(
          s"The sync of task ${task.fullName()} would remove all its attributes: its YAML is left unchanged"
        )
      val attributes = task.updateAttributes(incomingAttributes).attributes
      val folder = new Path(DatasetArea.transform, task.domain)
      val taskPath = new Path(folder, s"${task.name}.sl.yml")
      // The task is loaded rendered and merged with the job default: only its attributes are
      // written, into the file as written (#1953)
      val yaml =
        if (storage.exists(taskPath))
          TaskYamlAttributes.replace(
            storage.read(taskPath),
            attributes,
            Utils.parseJinja(_, activeEnvVars()),
            taskPath.toString
          )
        else if (declaredInJobConfig(folder, task.name))
          throw new IllegalStateException(
            s"Task ${task.fullName()} is declared in the _config.sl.yml of $folder: its attributes are left unchanged, update them there by hand"
          )
        else if (taskCommandPath(folder, task.name).isEmpty)
          throw new IllegalStateException(
            s"Neither the YAML file of task ${task.fullName()} nor its SQL or Python file is in $folder, the folder of its domain: its attributes are left unchanged"
          )
        else
          // A task that has only an SQL or Python file
          TaskYamlAttributes.create(attributes)
      storage.write(yaml, taskPath)
      // The SQL of the task is rendered too: the SQL file is written only from a given SQL text
      val sqlPath = new Path(DatasetArea.transform, s"${task.domain}/${task.name}.sql")
      optSql.foreach { sql =>
        storage.write(sql, sqlPath)
      }
      taskUpdated(task.domain, task.name)
      this.taskOnly(task.fullName()).getOrElse(throw new IllegalStateException("Should not happen"))
    } else {
      val sqlPath = new Path(DatasetArea.transform, s"${task.domain}/${task.name}.sql")
      optSql.foreach { sql =>
        storage.write(sql, sqlPath)
      }
      taskUpdated(task.domain, task.name)
      this.taskOnly(task.fullName()).getOrElse(throw new IllegalStateException("Should not happen"))
      task
    }
  }

  /** Whether the `_config.sl.yml` of a job folder declares the task among its `tasks` */
  private def declaredInJobConfig(folder: Path, taskName: String): Boolean = {
    val configPath = new Path(folder, "_config.sl.yml")
    storage.exists(configPath) && loadJobDesc(configPath).toOption.exists { jobDesc =>
      Option(jobDesc.tasks).getOrElse(Nil).exists { declared =>
        val name = Option(declared.name).filter(_.nonEmpty).getOrElse(declared.table)
        name.equalsIgnoreCase(taskName)
      }
    }
  }

  private def updateTypesIfNotDefined(attr: TableAttribute): TableAttribute = {
    if (attr.`type`.isEmpty) {
      attr.copy(`type` = "string")
    } else if (attr.`type`.contains('(')) {
      val components = attr.`type`.split('(')
      val typeName = components(0)
      val zone = components(1).trim.dropRight(1).trim
      attr.copy(`type` = typeName)
      /*
      this
        .types()
        .find(t => t.name == typeName)
        .map { typeInfo =>
          attr.copy(`type` = typeInfo.name)
        }
        .getOrElse {
          attr.copy(`type` = typeName)
        }*/
    } else
      attr
  }
  def syncPreviewSqlWithDb(
    taskFullName: String,
    query: Option[String],
    accessToken: Option[String]
  ): List[(TableAttribute, AttributeStatus)] = {
    settings.schemaHandler().taskByFullName(taskFullName) match {
      case Success(taskInfo) =>
        val list: List[(TableAttribute, AttributeStatus)] =
          taskInfo.diffSqlAttributesWithSQL(query, accessToken).map { it =>
            (updateTypesIfNotDefined(it._1), it._2)
          }

        logger.debug(
          s"Diff SQL attributes with YAML for task $taskFullName: ${list.length} attributes"
        )
        list.foreach { case (attribute, status) =>
          logger.info(s"\tAttribute: ${attribute.name}, Status: $status")
        }
        list
      case Failure(exception) =>
        logger.error("Failed to get task", exception)
        throw exception
    }
  }

  /** Puts into the attributes of a sync the descriptions that the columns of the task inherit
    * through their column lineage (#1948): for `transform --sync-preview` and `--sync-apply`, not
    * for the sync of a run. A column whose lineage cannot be read inherits nothing.
    * @param list
    *   the attributes of the sync and their status, Nil when nothing changes
    * @param query
    *   the SELECT read instead of the one of the task
    * @param refresh
    *   whether an inherited description replaces the one that an attribute has
    */
  def inheritDescriptions(
    taskFullName: String,
    list: List[(TableAttribute, AttributeStatus)],
    query: Option[String],
    refresh: Boolean
  ): InheritedDescriptions.Result = {
    val task = taskByFullName(taskFullName).get
    val inherited = new InheritedDescriptions(this, refresh).inheritedFor(task, query)
    inherited.failed.foreach { exception =>
      logger.warn(
        s"The column lineage of task $taskFullName is not read, its columns inherit no description: ${exception.getMessage}"
      )
    }
    InheritedDescriptions
      .merge(task.attributes, list, inherited.getOrElse(Map.empty), refresh)
      .copy(error = inherited.failed.toOption.map(Utils.exceptionMessagesChainAsString))
  }

  def findTableFromFilename(domainName: String, filename: String): Option[SchemaInfo] = {
    domains(List(domainName)).flatMap { domain =>
      domain.tables.find { table =>
        table.pattern.matcher(filename).matches()
      }
    }
  }.headOption

  // todo
  def upsertAttribute(
    domainName: String,
    tableName: String,
    columnName: String,
    columnType: String,
    columnDesc: Option[String]
  ) = ???

  def acls(): List[(String, List[AccessControlEntry])] =
    AccessControlQueries.acls(this.domains(), this.tasks())

  def rls(): List[(String, List[RowLevelSecurity])] =
    AccessControlQueries.rls(this.domains(), this.tasks())

  def cls(): List[IamPolicyTag] =
    AccessControlQueries.cls(this.iamPolicyTags())

  def accessPolicies(): CaseInsensitiveMap[String] =
    AccessControlQueries.accessPolicies(this.domains(), this.tasks())
}
