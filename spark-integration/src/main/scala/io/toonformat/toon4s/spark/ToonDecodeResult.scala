package io.toonformat.toon4s.spark

import io.toonformat.toon4s.spark.error.SparkToonError
import org.apache.spark.sql.{DataFrame, Dataset}

/**
 * What `fromToonWithErrors` and `fromToonDatasetWithErrors` give back.
 *
 * @param rows
 *   The rows of all documents that could be decoded
 * @param errors
 *   One entry for each document that could not be decoded; such a document adds no rows
 */
final case class ToonDecodeResult(rows: DataFrame, errors: Dataset[ToonDocumentError])

/**
 * A TOON document that could not be decoded.
 *
 * It holds the document itself, because a position in a partition is not the same any more after a
 * repartition.
 *
 * @param document
 *   The text of the document, `None` if the dataset had a null there
 * @param error
 *   Why it could not be decoded
 */
final case class ToonDocumentError(document: Option[String], error: SparkToonError)
