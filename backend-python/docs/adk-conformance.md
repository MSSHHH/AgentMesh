# Google ADK 2.x Conformance Boundary

The Python backend pins `google-adk==2.5.0`, the current stable 2.x release evaluated on Python 3.12. The project imports ADK only inside `shrimpcrab.workflow.adapters.google_adk`; product API, persistence, storage, DSL, and frontend contracts use project-owned types.

Verified behavior:

- function and custom nodes;
- conditional routes and default graph validation;
- fan-out with explicit `JoinNode`;
- bounded cycles when the project graph emits a terminating route;
- state deltas and ordered ADK events;
- async cancellation at node boundaries;
- request-input interrupts and replay-based resume;
- session-event reconstruction after a new Runner instance.

Known gaps and ownership:

- ADK 2.5.0 source still contains a `TODO` for resume from a dedicated checkpoint event. The product database therefore owns checkpoints and reconstructs the ADK session event stream; ADK session state is never authoritative.
- ADK does not enforce the Workflow DSL iteration policy. The project compiler inserts loop guards and the adapter enforces a maximum event count.
- Cancellation is cooperative for Python nodes. The project Agent harness separately owns operating-system process-tree termination and orphan recording.
- ADK event, node, context, and session classes do not cross the adapter boundary.
- An ADK upgrade is prohibited until the public-symbol, graph, replay, interrupt, cancellation, and isolation conformance suite passes against the candidate pin.
