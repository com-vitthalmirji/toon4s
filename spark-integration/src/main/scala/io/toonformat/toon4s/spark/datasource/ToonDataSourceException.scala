package io.toonformat.toon4s.spark.datasource

import scala.jdk.CollectionConverters._

import org.apache.spark.{ErrorClassesJsonReader, SparkThrowable}

/**
 * Translate the connector's typed errors at the Spark boundary. Spark's central error catalogue
 * cannot be extended by third-party modules, so use a separate catalogue as its Kafka connector
 * does. Retain IllegalArgumentException compatibility for callers of the existing data source.
 */
final private[datasource] class ToonDataSourceException private (
    condition: String,
    parameters: Map[String, String],
    sqlState: String,
    message: String,
) extends IllegalArgumentException(message)
    with SparkThrowable {

  // Spark 3.5 requires getErrorClass; Spark 4 requires getCondition. The latter is not present in
  // Spark 3.5, so implement it without `override` to compile on both versions.
  override def getErrorClass(): String = condition

  def getCondition(): String = condition

  override def getSqlState(): String = sqlState

  override def getMessageParameters(): java.util.Map[String, String] = parameters.asJava

}

private[datasource] object ToonDataSourceException {

  import ToonDataSourceV2._

  private lazy val catalogue = new ErrorClassesJsonReader(
    Seq(getClass.getResource("/error/toon4s-error-conditions.json"))
  )

  def from(error: DataSourceError): ToonDataSourceException = {
    val (condition, parameters) = error match {
    case MissingRequiredOption(name) =>
      ("TOON4S_MISSING_OPTION", Map("option" -> name))
    case InvalidOption(name, reason) =>
      ("TOON4S_INVALID_OPTION", Map("option" -> name, "reason" -> reason))
    case InvalidEncoding(path) =>
      ("TOON4S_INVALID_ENCODING", Map("path" -> path))
    case CommitFailure(message) =>
      ("TOON4S_COMMIT_FAILURE", Map("reason" -> message))
    }
    new ToonDataSourceException(
      condition,
      parameters,
      catalogue.getSqlState(condition),
      catalogue.getErrorMessage(condition, parameters),
    )
  }

}
