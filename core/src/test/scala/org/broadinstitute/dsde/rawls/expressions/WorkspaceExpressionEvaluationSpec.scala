package org.broadinstitute.dsde.rawls.expressions

import org.broadinstitute.dsde.rawls.RawlsException
import org.broadinstitute.dsde.rawls.dataaccess.slick.TestDriverComponentWithFlatSpecAndMatchers
import org.broadinstitute.dsde.rawls.expressions.parser.antlr.InputExpressionValidationVisitor
import org.broadinstitute.dsde.rawls.model.{
  AttributeEntityReference,
  AttributeName,
  AttributeNumber,
  AttributeString,
  AttributeValue,
  Workspace
}

import scala.util.{Success, Try}

/**
  * Evaluation of workspace expressions (`workspace.<attr>`) during submission preparation, as done by
  * SubmissionsService.evaluateWorkspaceExpressions.
  */
class WorkspaceExpressionEvaluationSpec extends TestDriverComponentWithFlatSpecAndMatchers {

  import driver.api._

  private def evalWorkspaceExpression(workspace: Workspace,
                                      expression: String
  ): Map[String, Try[Iterable[AttributeValue]]] =
    runAndWait(new WorkspaceExpressionEvaluator(this, workspace).evalWorkspaceExpressions(expression))

  behavior of "WorkspaceExpressionEvaluator"

  it should "evaluate a workspace attribute" in withDefaultTestDatabase {
    evalWorkspaceExpression(testData.workspace, "workspace.string") shouldBe Map(
      "workspace.string" -> Success(Seq(AttributeString("yep, it's a string")))
    )
  }

  it should "evaluate a workspace attribute inside JSON" in withDefaultTestDatabase {
    evalWorkspaceExpression(testData.workspace, """{"a": workspace.string, "b": workspace.number}""") shouldBe Map(
      "workspace.string" -> Success(Seq(AttributeString("yep, it's a string"))),
      "workspace.number" -> Success(Seq(AttributeNumber(10)))
    )
  }

  it should "evaluate a missing workspace attribute to empty" in withDefaultTestDatabase {
    evalWorkspaceExpression(testData.workspace, "workspace.doesNotExist") shouldBe Map(
      "workspace.doesNotExist" -> Success(Seq.empty)
    )
  }

  it should "evaluate the workspace name reserved attribute" in withDefaultTestDatabase {
    evalWorkspaceExpression(testData.workspace, "workspace.name") shouldBe Map(
      "workspace.name" -> Success(Seq(AttributeString(testData.workspace.name)))
    )
  }

  it should "evaluate a workspace list attribute to its elements" in withDefaultTestDatabase {
    evalWorkspaceExpression(testData.workspace, "workspace.values") shouldBe Map(
      "workspace.values" -> Success(Seq(AttributeString("another string"), AttributeString("true")))
    )
  }

  it should "evaluate an empty workspace list attribute to empty" in withDefaultTestDatabase {
    evalWorkspaceExpression(testData.workspace, "workspace.empty") shouldBe Map(
      "workspace.empty" -> Success(Seq.empty)
    )
  }

  it should "evaluate the workspace_id reserved attribute to the workspace name" in withDefaultTestDatabase {
    evalWorkspaceExpression(testData.workspace, "workspace.workspace_id") shouldBe Map(
      "workspace.workspace_id" -> Success(Seq(AttributeString(testData.workspace.name)))
    )
  }

  it should "evaluate the entityType reserved attribute" in withDefaultTestDatabase {
    evalWorkspaceExpression(testData.workspace, "workspace.entityType") shouldBe Map(
      "workspace.entityType" -> Success(Seq(AttributeString("workspace")))
    )
  }

  it should "fail to evaluate a reserved attribute name in the wrong case" in withDefaultTestDatabase {
    intercept[MatchError] {
      evalWorkspaceExpression(testData.workspace, "workspace.NAME")
    }
  }

  // the lookup does not join the referenced entity, so a reference attribute unmarshals as AttributeNull
  it should "evaluate a workspace attribute that is an entity reference to empty" in withDefaultTestDatabase {
    val workspaceWithRef = testData.workspace.copy(attributes =
      testData.workspace.attributes + (AttributeName.withDefaultNS("ref") -> AttributeEntityReference(
        testData.sample1.entityType,
        testData.sample1.name
      ))
    )
    runAndWait(workspaceQuery.createOrUpdate(workspaceWithRef))

    evalWorkspaceExpression(workspaceWithRef, "workspace.ref") shouldBe Map("workspace.ref" -> Success(Seq.empty))
  }

  it should "return no results for an expression with no lookups" in withDefaultTestDatabase {
    evalWorkspaceExpression(testData.workspace, """"a literal"""") shouldBe Map.empty
  }

  it should "fail to evaluate an unparseable expression" in withDefaultTestDatabase {
    intercept[RawlsException] {
      evalWorkspaceExpression(testData.workspace, "this..wont.parse")
    }
  }

  // input validation rejects these before evaluation
  it should "fail to evaluate a lookup through a workspace attribute" in withDefaultTestDatabase {
    val workspaceWithRef = testData.workspace.copy(attributes =
      testData.workspace.attributes + (AttributeName.withDefaultNS("ref") -> AttributeEntityReference(
        testData.sample1.entityType,
        testData.sample1.name
      ))
    )
    runAndWait(workspaceQuery.createOrUpdate(workspaceWithRef))

    val ex = intercept[RawlsException] {
      evalWorkspaceExpression(workspaceWithRef, "workspace.ref.type")
    }
    ex.getMessage shouldBe InputExpressionValidationVisitor.workspaceEntityLookupNotSupportedMessage
  }
}
