from shrimpcrab.workflow.knowledge import (
    WorkflowKnowledgeEvidence,
    render_workflow_knowledge_source,
)


def test_knowledge_source_keeps_summary_and_labelled_node_evidence() -> None:
    rendered = render_workflow_knowledge_source(
        task="Investigate repeated payment callbacks",
        summary="Use paymentId as the idempotency key.",
        evidence=[
            WorkflowKnowledgeEvidence(
                activation_id="activation-1",
                node_id="investigate",
                ordinal=1,
                text="The provider retries webhook delivery.",
            ),
            WorkflowKnowledgeEvidence(
                activation_id="activation-2",
                node_id="implement",
                ordinal=2,
                text="The update now uses paymentId as its idempotency key.",
            ),
        ],
    )

    assert "<summary>\nUse paymentId as the idempotency key.\n</summary>" in rendered
    assert 'activation_id="activation-1"' in rendered
    assert 'id="investigate" ordinal="1"' in rendered
    assert "The provider retries webhook delivery." in rendered
    assert "The update now uses paymentId as its idempotency key." in rendered
