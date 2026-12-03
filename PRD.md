# FlowBench — Product Requirements Document

**Version:** 0.1  
**Status:** Proposed  
**Product type:** Open-source automation benchmarking framework  
**Working name:** FlowBench  
**Primary objective:** Compare the real operating economics, reliability, and maintenance burden of visual automation and custom-coded automation.

---

## 1. Executive Summary

FlowBench is an open-source benchmarking framework that compares different ways of implementing the same business automation workflow.

The first benchmark compares:

1. A conventional n8n implementation.
2. A custom-coded implementation using Python or Go.

Both implementations process identical workloads, use identical simulated external services, and face identical injected failure conditions.

FlowBench measures more than execution time or theoretical labor savings. It captures the complete cost of producing a verified business outcome, including API calls, infrastructure, retries, failed executions, human intervention, and maintenance effort.

The objective is not to prove that custom code is superior to n8n.

The objective is to produce reproducible evidence showing where each approach is more economical and operationally reliable.

**Core proposition:**

> Measure the true cost of automation per verified business outcome, including the cost of failures and recovery.

---

## 2. Problem Statement

Automation agencies frequently market solutions using estimated hours saved, reduced manual work, or generic ROI claims.

These measurements are incomplete because they often omit:

- Failed executions and retries.
- API and model consumption.
- Infrastructure and hosting costs.
- Duplicate or incorrect side effects.
- Human exception handling.
- Recovery and maintenance effort.
- Operational complexity as execution volume increases.

A workflow can report successful executions while producing incorrect or incomplete business outcomes.

Similarly, an automation that saves labor hours may still have poor economics if its execution and maintenance costs are high.

There is no useful comparison unless implementations are evaluated against the same workload, outcome definition, and failure conditions.

FlowBench addresses this measurement problem.

---

## 3. Product Goals

### Primary goals

1. Compare n8n and custom-code implementations under controlled conditions.
2. Measure cost per verified business outcome.
3. Quantify fault tolerance and recovery behavior.
4. Capture API, infrastructure, execution, and failure costs.
5. Measure human intervention and maintenance burden.
6. Generate reproducible benchmark reports.
7. Make methodology, assumptions, and raw measurements inspectable.

### Secondary goals

- Provide a reusable benchmark framework for additional workflows.
- Demonstrate production-oriented automation engineering.
- Create credible technical material for LinkedIn and GitHub.
- Establish a foundation for future workflow benchmarking.

### Non-goals

FlowBench is not:

- A replacement for n8n.
- A generic workflow automation platform.
- A commercial automation monitoring SaaS in its first release.
- A general-purpose agent framework.
- A production deployment for real customer CRM data.
- A benchmark designed to guarantee custom code wins.

---

## 4. Target Users

### Primary users

**AI automation engineers and consultants**

Need evidence to determine whether a workflow should be implemented with n8n, custom code, or a hybrid architecture.

**Technical founders and engineering leads**

Need to understand automation operating costs, reliability, and scaling trade-offs.

**Automation agencies**

Need defensible evidence for implementation decisions and recurring operations pricing.

### Secondary users

- Engineering teams evaluating low-code platforms.
- Technical decision-makers comparing build-versus-buy options.
- Researchers interested in workflow reliability and economics.

---

## 5. Initial Benchmark Use Case

### Workflow: Lead Enrichment and CRM Synchronization

This is the first benchmark domain.

It is intentionally separate from the existing finance reconciliation, ITSM, claims, and shipment-exception projects.

### Business scenario

A business receives new leads from an external source.

The automation must:

1. Receive a lead event.
2. Validate and normalize the payload.
3. Check for an existing lead.
4. Enrich the lead using a simulated external enrichment API.
5. Apply deterministic qualification rules.
6. Create or update the CRM record.
7. Verify the final CRM state.
8. Record execution and cost data.

### Business outcome definition

A lead is considered successfully processed only when:

- Input validation passes.
- The correct CRM record exists.
- No unintended duplicate record is created.
- Required enrichment fields are present or explicitly marked unavailable.
- The final state is independently verified.

An HTTP 200 response alone does not count as a successful business outcome.

### Why this workflow?

- Easy to simulate.
- Familiar business process.
- Multiple external API interactions.
- Supports realistic transient and permanent failures.
- Has measurable per-outcome economics.
- Avoids duplicating the user's existing application domains.

---

## 6. Benchmark Implementations

### Implementation A: n8n

Build the workflow using conventional n8n nodes and supported platform capabilities.

Expected components:

- Webhook trigger.
- Validation and transformation.
- HTTP request nodes.
- Deduplication.
- Conditional routing.
- Retry/error handling.
- CRM synchronization.
- Outcome verification.
- Execution logging.

Document all configuration and platform assumptions.

### Implementation B: Custom code

Build the same workflow using Python or Go.

Expected components:

- HTTP ingestion endpoint.
- Input validation.
- Deterministic workflow orchestration.
- External API adapters.
- Idempotency.
- Bounded retry and timeout policies.
- Durable execution state where required.
- Failure handling.
- CRM synchronization.
- Independent outcome verification.

### Fairness requirements

Both implementations must use:

- Identical input datasets.
- Identical external API simulators.
- Identical API response latency distributions.
- Identical API pricing assumptions.
- Identical fault injection scenarios.
- Identical business rules.
- Identical success criteria.
- Equivalent infrastructure budgets.
- Equivalent concurrency and workload settings.

The implementations must be configured competently rather than deliberately handicapping either approach.

Platform-specific advantages and limitations must be documented.

---

## 7. Functional Requirements

### FR-01: Workload generation

The system must generate deterministic lead datasets.

Each workload must define:

- Total event count.
- Duplicate-event percentage.
- Invalid-input percentage.
- Enrichment response characteristics.
- API latency distribution.
- Failure probability.
- Concurrency level.

The same workload seed must produce repeatable inputs.

### FR-02: External API simulator

Build a simulated environment representing:

- Enrichment provider.
- CRM provider.
- Optional notification service.

The simulator must support:

- Successful responses.
- HTTP 429 rate limits.
- HTTP 500 server errors.
- Connection timeouts.
- Delayed responses.
- Malformed payloads.
- Duplicate requests.
- Temporary service outages.

All response behavior must be configurable.

### FR-03: Fault injection

The benchmark must inject controlled failures into both implementations.

Initial scenarios:

1. Temporary enrichment API outage.
2. Rate limit response.
3. CRM API timeout.
4. Duplicate webhook delivery.
5. Worker/process interruption.
6. Malformed enrichment response.
7. Persistent external service failure.

Each scenario must have an explicit expected behavior.

### FR-04: Outcome verification

A separate verifier must inspect the simulated CRM's authoritative state.

It must detect:

- Missing records.
- Duplicate records.
- Incorrect field values.
- Incomplete enrichment.
- Unexpected side effects.
- Records incorrectly marked as successful.

The verifier must not trust the workflow's own success response.

### FR-05: Cost ledger

Every execution must produce a structured cost record.

Track:

- External API calls.
- LLM calls, if introduced.
- Token consumption.
- Retry attempts.
- Infrastructure allocation.
- Failed execution cost.
- Human intervention cost.
- Maintenance effort.

For the first benchmark, use deterministic cost assumptions and clearly disclose them.

### FR-06: Benchmark reporting

Generate a machine-readable report and a human-readable summary.

Reports must include:

- Workload configuration.
- Implementation version.
- Test environment.
- Fault scenario.
- Outcome counts.
- Cost breakdown.
- Reliability measurements.
- Performance measurements.
- Known limitations.

### FR-07: Reproducibility

A user must be able to run the benchmark using documented commands and reproduce the reported results within reasonable environmental tolerances.

Record commit hashes, configuration, workload seeds, and execution timestamps.

---

## 8. Measurement Framework

### 8.1 Economic metrics

**Cost per verified outcome**

\[
C_v = \frac{C_{total}}{N_{verified}}
\]

Where:

- \(C_{total}\) = total measured operating cost.
- \(N_{verified}\) = independently verified successful outcomes.

**Cost per attempted execution**

\[
C_e = \frac{C_{total}}{N_{attempted}}
\]

**Failure cost**

\[
C_f = C_{retry}+C_{remediation}+C_{lost\ work}
\]

**Net value per outcome**

\[
V_n = V_{manual\ baseline} - C_v
\]

Manual baseline value must use an explicitly documented labor-cost assumption.

**Monthly net value**

\[
V_m = N_v \times V_n - C_{fixed}
\]

Do not treat hypothetical labor savings as realized cash savings. Distinguish avoided labor, redeployed capacity, and actual payroll reduction.

### 8.2 Reliability metrics

- Verified completion rate.
- Execution failure rate.
- Duplicate side-effect rate.
- Data correctness rate.
- Recovery success rate.
- Human escalation rate.
- Mean time to recovery.
- Unresolved execution count.

**Verified completion rate**

\[
R_v = \frac{N_{verified}}{N_{attempted}}
\]

### 8.3 Performance metrics

- Median execution latency.
- P95 execution latency.
- P99 execution latency where sample size permits.
- Throughput.
- Queue wait time.
- Recovery latency.

### 8.4 Operational metrics

- Manual intervention minutes.
- Maintenance engineering hours.
- Configuration complexity.
- Deployment effort.
- Incident count.
- Time spent diagnosing failures.

Build effort and maintenance effort must be reported separately.

---

## 9. Experimental Design

The benchmark must compare both implementations across identical scenarios.

### Workload profiles

| Profile | Events | Concurrency | Purpose |
|---|---:|---:|---|
| Small | 100 | 1–5 | Functional baseline |
| Medium | 1,000 | 10–25 | Normal operating load |
| Large | 10,000 | 25–100 | Throughput and scaling behavior |

These are initial test configurations, not claims about real customer workloads.

### Test phases

**Phase 1 — Functional correctness**

Run both implementations without injected failures.

Verify equivalent business outcomes.

**Phase 2 — Reliability**

Inject failures and compare recovery behavior.

**Phase 3 — Performance**

Measure latency, throughput, and resource consumption.

**Phase 4 — Economics**

Calculate total cost and cost per verified outcome.

**Phase 5 — Maintenance**

Perform controlled changes to the external API contract and business rules.

Measure the engineering effort needed to update and retest both implementations.

### Statistical discipline

- Run each scenario multiple times.
- Report sample sizes.
- Report variability, not only averages.
- Keep workload seeds and configurations.
- Separate cold-start effects from steady-state behavior.
- Avoid conclusions based on a single run.

---

## 10. System Architecture

### High-level components

1. Benchmark controller.
2. Workload generator.
3. External API simulator.
4. n8n implementation.
5. Custom-code implementation.
6. Fault injection controller.
7. Independent outcome verifier.
8. Cost ledger.
9. Metrics collector.
10. Report generator.

### Logical architecture

```text
                 Benchmark Controller
                         |
                  Workload Generator
                         |
                  Event Distribution
                    /          \
                   /            \
              n8n Flow       Custom Code
                   \            /
                    \          /
                  Simulated APIs
                         |
                   CRM State Store
                         |
                Independent Verifier
                         |
              Cost + Metrics Collector
                         |
                  Report Generator
```

### Proposed technology

| Component | Initial choice |
|---|---|
| Custom implementation | Python |
| API framework | FastAPI |
| n8n | Self-hosted Docker |
| State store | PostgreSQL |
| API simulator | FastAPI |
| Metrics | Prometheus |
| Visualization | Lightweight dashboard |
| Containerization | Docker Compose |
| Testing | Pytest |
| Reporting | JSON + Markdown |

Technology choices can change if implementation complexity or measurement quality requires it.

---

## 11. Data Model

### BenchmarkRun

- `run_id`
- `benchmark_name`
- `implementation`
- `implementation_version`
- `workload_seed`
- `configuration`
- `started_at`
- `completed_at`
- `status`

### ExecutionRecord

- `execution_id`
- `run_id`
- `event_id`
- `attempt_number`
- `started_at`
- `completed_at`
- `status`
- `error_class`
- `recovery_action`

### CostRecord

- `execution_id`
- `cost_category`
- `provider`
- `quantity`
- `unit_price`
- `total_cost`
- `currency`

### OutcomeRecord

- `event_id`
- `verified`
- `record_created`
- `duplicate_detected`
- `data_correct`
- `verification_errors`

### FaultEvent

- `fault_id`
- `run_id`
- `fault_type`
- `target_service`
- `injection_time`
- `duration`
- `expected_behavior`
- `observed_behavior`

### MaintenanceRecord

- `implementation`
- `change_type`
- `engineering_minutes`
- `test_minutes`
- `regressions`
- `notes`

---

## 12. Dashboard Requirements

The dashboard is a secondary interface. Measurement accuracy takes priority.

### Overview

Display side-by-side comparisons:

- Total events.
- Verified outcomes.
- Completion rate.
- Cost per verified outcome.
- Total run cost.
- P95 latency.
- Human intervention.
- Recovery success rate.

### Cost breakdown

Show:

- API expenditure.
- Infrastructure expenditure.
- Retry expenditure.
- Model expenditure, if applicable.
- Human remediation cost.
- Maintenance cost.

### Reliability view

Show:

- Failure distribution.
- Recovery outcomes.
- Duplicate side effects.
- Unresolved executions.
- Recovery time.

### Execution detail

Allow inspection of an individual execution:

- Event history.
- API calls.
- Retry sequence.
- Failure reason.
- Recovery action.
- Final verified outcome.
- Cost breakdown.

---

## 13. Security and Data Handling

The initial version must use synthetic data only.

Requirements:

- No real customer PII.
- No production CRM credentials.
- Secrets supplied through environment variables.
- No secrets committed to source control.
- Separate benchmark environments.
- Restricted dashboard access if deployed publicly.
- Safe, isolated fault injection.
- Documented data retention behavior.

---

## 14. MVP Scope

The MVP must remain small enough to finish and publish.

### Included

- One business workflow.
- Two implementations.
- Synthetic external services.
- Deterministic workload generation.
- Seven initial fault scenarios.
- Independent outcome verification.
- Cost ledger.
- Reliability and performance measurements.
- JSON and Markdown reports.
- Docker Compose setup.
- Reproducible benchmark command.

### Excluded

- Multiple business workflows.
- Multi-cloud deployment.
- Production customer integrations.
- Multi-tenant SaaS.
- Billing system.
- Advanced user management.
- Automated workflow generation.
- AI-driven benchmark analysis.
- Commercial monitoring service.

---

## 15. Acceptance Criteria

The MVP is complete when:

1. Both implementations process the same workload.
2. Both use the same simulated external services.
3. Both satisfy the same outcome contract.
4. The verifier independently identifies incorrect outcomes.
5. Duplicate events do not produce duplicate CRM records.
6. Rate limits and transient failures are handled according to documented policies.
7. Persistent failures terminate safely or escalate.
8. All attempted API calls and retries are recorded.
9. Cost per verified outcome is calculated.
10. Human intervention is included in the cost model.
11. Benchmark runs are repeatable using recorded configurations.
12. A report compares economics, reliability, and performance.
13. The repository documents assumptions and limitations.
14. Results can be reproduced from a clean Docker Compose environment.

**Release gate:** Do not publish comparative performance or savings claims until both implementations pass the same correctness and benchmark qualification tests.

---

## 16. Risks and Mitigations

| Risk | Mitigation |
|---|---|
| Biased implementation | Equivalent functional requirements and independent review |
| Unrealistic API simulation | Publish simulator behavior and assumptions |
| Misleading ROI | Separate modeled savings from realized savings |
| Incomplete cost accounting | Record every measurable call, retry, and intervention |
| n8n misconfiguration | Use competent, documented n8n implementation |
| Different infrastructure conditions | Document and normalize resource budgets |
| Too many features | Limit MVP to one workflow |
| Benchmark overfitting | Publish test scenarios and raw results |
| Unrepresentative workload | Disclose that results apply to tested workloads, not all businesses |

---

## 17. Success Metrics

### Engineering success

- All acceptance tests pass.
- Both implementations satisfy the outcome contract.
- Fault scenarios produce documented behavior.
- Cost ledger reconciles against execution records.
- Benchmark can be reproduced from a clean environment.

### Portfolio success

- Public GitHub repository with reproducible instructions.
- Architecture and methodology documentation.
- Side-by-side comparison report.
- Demonstration showing failure injection and recovery.
- LinkedIn post containing actual measured results.

### Business validation

After publication, assess:

- Technical discussion from automation engineers.
- Inbound interest from agencies and founders.
- Requests for workflow-specific cost audits.
- Interest in implementation and ongoing reliability services.

GitHub stars and LinkedIn impressions are distribution indicators, not proof of commercial demand.

---

## 18. Delivery Plan

### Phase 1 — Specification and baseline

- Finalize workflow contract.
- Define workload generator.
- Define cost model.
- Define verification criteria.
- Define failure scenarios.

**Deliverable:** Benchmark specification.

### Phase 2 — Implementations

- Build n8n workflow.
- Build custom-code workflow.
- Build external API simulators.
- Establish functional parity.

**Deliverable:** Two working implementations.

### Phase 3 — Reliability testing

- Add fault injection.
- Test idempotency.
- Test retries and timeouts.
- Test recovery and escalation.
- Verify outcomes independently.

**Deliverable:** Reliability results.

### Phase 4 — Economic instrumentation

- Implement cost ledger.
- Collect API and infrastructure costs.
- Track human intervention.
- Calculate cost per verified outcome.

**Deliverable:** Economic comparison.

### Phase 5 — Publication

- Generate benchmark report.
- Document methodology.
- Publish source code.
- Record a demonstration.
- Publish evidence-backed LinkedIn analysis.

**Deliverable:** Public benchmark and technical case study.

---

## 19. Product Positioning

**Short description:**

FlowBench is an open-source benchmark that measures the real cost, reliability, and maintenance burden of business automation across visual workflow platforms and custom code.

**Central message:**

Automation should be evaluated by the cost of producing a verified business outcome, not by the number of successful workflow executions or estimated hours saved.

**Initial release principle:**

One workflow. Two implementations. Identical conditions. Independently verified outcomes. Transparent economics.
