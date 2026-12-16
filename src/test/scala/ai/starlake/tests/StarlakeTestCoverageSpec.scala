package ai.starlake.tests

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class StarlakeTestCoverageSpec extends AnyFlatSpec with Matchers {
  private def result(task: String): StarlakeTestResult = StarlakeTestResult(
    testFolder = "",
    domainName = "sales",
    tableName = "orders",
    taskName = task,
    testName = "nominal",
    expectationName = "",
    missingColumns = Nil,
    notExpectedColumns = Nil,
    missingRecords = None,
    notExpectedRecords = None,
    success = true,
    exception = None,
    duration = 0,
    sql = None
  )

  "Transform coverage" should "count each tested task independently of its target table" in {
    val declared = List("sales" -> "daily", "sales" -> "monthly")
    val coverage = StarlakeTestData.testCoverage(List(result("daily"), result("monthly")), declared, load = false)
    coverage.testedTables shouldBe Set("sales.daily", "sales.monthly")
    coverage.untestedTables shouldBe empty
    coverage.getTableCoveragePercent() shouldBe 100
    StarlakeTestData.testCoverage(List(result("daily")), declared, load = false).untestedTables shouldBe List("sales.monthly")
  }

  it should "keep using table names for load coverage" in {
    val coverage = StarlakeTestData.testCoverage(List(result("other")), List("sales" -> "orders"), load = true)
    coverage.testedTables shouldBe Set("sales.orders")
    coverage.untestedTables shouldBe empty
  }
}
