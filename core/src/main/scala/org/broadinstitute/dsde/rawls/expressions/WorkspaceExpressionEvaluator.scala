package org.broadinstitute.dsde.rawls.expressions

import org.broadinstitute.dsde.rawls.RawlsException
import org.broadinstitute.dsde.rawls.dataaccess.slick.{DataAccess, ReadAction}
import org.broadinstitute.dsde.rawls.entities.base.ExpressionEvaluationSupport.LookupExpression
import org.broadinstitute.dsde.rawls.expressions.parser.antlr.AntlrTerraExpressionParser.toAttributeName
import org.broadinstitute.dsde.rawls.expressions.parser.antlr.TerraExpressionParser.{
  WorkspaceAttributeLookupContext,
  WorkspaceEntityLookupContext
}
import org.broadinstitute.dsde.rawls.expressions.parser.antlr.{
  AntlrTerraExpressionParser,
  InputExpressionValidationVisitor,
  TerraExpressionBaseVisitor
}
import org.broadinstitute.dsde.rawls.model._

import scala.concurrent.ExecutionContext
import scala.util.{Failure, Success, Try}

/**
  * Evaluates the workspace lookups (`workspace.<attribute>`) in an input expression, returning the value of each lookup
  * keyed by the lookup's text. Entity lookups (`this.<attribute>`) are evaluated by the entity provider, and the two
  * sets of results are reassembled into the final input values by the InputExpressionReassembler.
  */
class WorkspaceExpressionEvaluator(dataAccess: DataAccess, workspace: Workspace)(implicit
  executionContext: ExecutionContext
) {
  import dataAccess.driver.api._

  private type LookupResult = (LookupExpression, Try[Iterable[AttributeValue]])

  def evalWorkspaceExpressions(expression: String): ReadAction[Map[LookupExpression, Try[Iterable[AttributeValue]]]] =
    Try(AntlrTerraExpressionParser.getParser(expression).root()) match {
      case Success(parsedTree) => new WorkspaceLookupVisitor().visit(parsedTree).map(_.toMap)
      case Failure(regrets)    => DBIO.failed(regrets)
    }

  private class WorkspaceLookupVisitor extends TerraExpressionBaseVisitor[ReadAction[Seq[LookupResult]]] {
    override def defaultResult(): ReadAction[Seq[LookupResult]] = DBIO.successful(Seq.empty)

    override def aggregateResult(aggregate: ReadAction[Seq[LookupResult]],
                                 nextResult: ReadAction[Seq[LookupResult]]
    ): ReadAction[Seq[LookupResult]] =
      DBIO.sequence(Seq(aggregate, nextResult)).map(_.flatten)

    override def visitWorkspaceAttributeLookup(ctx: WorkspaceAttributeLookupContext): ReadAction[Seq[LookupResult]] =
      evalWorkspaceAttribute(toAttributeName(ctx.attributeName())).map(result => Seq(ctx.getText -> result))

    // input validation rejects these before evaluation
    override def visitWorkspaceEntityLookup(ctx: WorkspaceEntityLookupContext): ReadAction[Seq[LookupResult]] =
      DBIO.failed(new RawlsException(InputExpressionValidationVisitor.workspaceEntityLookupNotSupportedMessage))
  }

  private def evalWorkspaceAttribute(attrName: AttributeName): ReadAction[Try[Iterable[AttributeValue]]] = {
    val attributes =
      if (Attributable.reservedAttributeNames.exists(_.equalsIgnoreCase(attrName))) {
        Try(reservedAttribute(attrName.name)) match {
          case Success(attribute) => DBIO.successful(Seq(attribute))
          case Failure(regrets)   => DBIO.failed(regrets)
        }
      } else {
        dataAccess.getWorkspaceAttribute(workspace.workspaceIdAsUUID, attrName).map(_.toSeq)
      }
    attributes.map(toAttributeValues)
  }

  // the reserved attribute names match case-insensitively above but not here, so e.g. workspace.NAME is a MatchError
  private def reservedAttribute(attributeName: String): Attribute =
    attributeName match {
      case Attributable.nameReservedAttribute | Attributable.workspaceIdAttribute => AttributeString(workspace.name)
      case Attributable.entityTypeReservedAttribute => AttributeString(Attributable.workspaceEntityType)
    }

  private def toAttributeValues(attributes: Seq[Attribute]): Try[Iterable[AttributeValue]] =
    Try(attributes.collect {
      case AttributeNull               => Seq.empty
      case AttributeValueEmptyList     => Seq.empty
      case av: AttributeValue          => Seq(av)
      case avl: AttributeValueList     => avl.list
      case _: AttributeEntityReference =>
        throw new RawlsException("Attribute expression returned a reference to an entity.")
      case _: AttributeEntityReferenceList =>
        throw new RawlsException("Attribute expression returned a list of entities.")
      case AttributeEntityReferenceEmptyList =>
        throw new RawlsException("Attribute expression returned a list of entities.")
      case badType =>
        val message = s"unsupported type resulting from attribute expression: $badType: ${badType.getClass}"
        val MAX_ERROR_SIZE = 997
        val trimmed = if (message.length > MAX_ERROR_SIZE) {
          message.take(MAX_ERROR_SIZE) + "..."
        } else {
          message
        }
        throw new RawlsException(trimmed)
    }.flatten)
}
