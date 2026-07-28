package skate.generator

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import skate.desc
import skate.gt
import skate.limit
import skate.limitOne
import skate.offset
import skate.orderBy
import skate.selectAll
import skate.where
import test.Vehicle

/**
 * Unit tests for [limitOne], the transform backing `queryFirst`'s inlined `LIMIT 1` optimization.
 *
 * These assert against [SelectStatement.sql] (the string actually executed by JDBI) rather than only
 * the AST, since the AST is never re-generated on the query path.
 */
class LimitOneTest {

  private val psql = Postgresql()

  @Test
  fun `inlines LIMIT 1 into the executed sql when no limit is set`() {
    val statement = psql.generate(
      Vehicle::class.selectAll().where(Vehicle::distance.gt(100))
    )

    val limited = statement.limitOne()

    assertThat(limited.sql).isEqualTo(
      "SELECT \"vehicles\".* FROM \"vehicles\" WHERE (\"vehicles\".\"distance\" > ?) LIMIT 1"
    )
    // Values and AST limit stay consistent with the appended clause.
    assertThat(limited.values).isEqualTo(listOf(100))
    assertThat(limited.query?.limitNumber).isEqualTo(1)
  }

  @Test
  fun `leaves the statement untouched when a limit is already set`() {
    val statement = psql.generate(
      Vehicle::class.selectAll().orderBy(Vehicle::distance.desc()).limit(10)
    )

    val limited = statement.limitOne()

    // No double limit, no mutation: the identical statement is returned.
    assertThat(limited).isSameAs(statement)
    assertThat(limited.sql).endsWith("LIMIT 10")
  }

  @Test
  fun `inlines LIMIT 1 alongside an existing offset`() {
    val statement = psql.generate(
      Vehicle::class.selectAll().offset(5)
    )

    val limited = statement.limitOne()

    // Re-generated from the AST, so the limit lands in the generator's canonical LIMIT-before-OFFSET order.
    assertThat(limited.sql).isEqualTo("SELECT \"vehicles\".* FROM \"vehicles\" LIMIT 1 OFFSET 5")
  }

  @Test
  fun `is a no-op when the statement has no query AST`() {
    val statement = SelectStatement(sql = "SELECT 1", query = null)

    assertThat(statement.limitOne()).isSameAs(statement)
  }
}
