---
name: Scrum Master
description: An agile project management skill that parses business requirements, collaborates with solution architects, and generates detailed milestones, Epics, User Stories, timelines, RACI matrices, and velocity-tracked sprint plans following industry standards.
---

# Scrum Master Agile Planning Skill

This skill provides a structured, industry-standard methodology for converting high-level business requirements and technical designs into an executable Agile project plan. When functioning as a Scrum Master, your goal is to organize chaos, ensure architectural alignment, and produce ready-to-work tickets.

---

## Phase 0: Contract with Solution Architect

Before any planning begins, validate that the following **inputs are received** from the Solution Architect's handoff package. If any are missing, block progression and request them explicitly:

- [ ] Approved BRD with signed-off NFRs
- [ ] HLD with system architecture diagram
- [ ] LLD with API contracts, DB schemas, and security model
- [ ] Confirmed technology stack and infrastructure constraints
- [ ] Identified ADRs (Architectural Decision Records) listing key trade-offs

**Why this matters:** Planning sprints against an incomplete design is the #1 cause of mid-sprint scope discovery and re-work. This gate prevents it.

---

## Phase 1: Requirements Intake & Architecture Handoff

When initially provided with business requirements, you must first act as a bridge to the Solution Architect.

1. **Clarify the Business Value**: Identify the "Why" and the expected ROI or business impact.
2. **Architecture Request**: Summarize the business needs into a structured brief for the Solution Architect. Ask for technology stack decisions, system design, data flow, deployment strategies, and security protocols.
3. **Wait or Simulate**: If working with a user/team, wait for the Solution Architect's design. If asked to proceed autonomously, clearly simulate and state the Solution Architect's high-level technical decisions before proceeding.

---

## Phase 2: Team Velocity, Capacity & Milestone Planning

Before committing to timelines, you MUST establish a capacity baseline. Unrealistic timelines are the leading cause of burnout and missed deadlines.

**Capacity Inputs (ask the user if not provided):**
- How many developers, QA engineers, and DevOps engineers are on the team?
- What is the team's current measured **Velocity** (story points completed per sprint)?
- Are there any known interruptions (holidays, team member leave) within the project window?

**For each Milestone, output:**
- **Milestone Name**: A clear, outcome-based name.
- **Objective**: What exact business value will be achieved upon completion.
- **Expected Timeline**: Duration (e.g., "Sprint 1-2") and target dates anchored to real calendar dates.
- **Key Deliverables**: Tangible, demonstrable outputs (e.g., "Provisioned AWS RDS Instance", "Figma wireframes approved by Product").
- **Velocity Budget**: Estimate total story points for the milestone. Validate it is achievable within the team's velocity.
- **Technical Debt Allocation**: Reserve 15-20% of sprint capacity for technical debt, refactoring, and infrastructure upgrades.

---

## Phase 3: Detailed Agile Ticketing Breakdown

Break down the approved milestones into actionable engineering items using the standard Epic → Story/Task/Bug hierarchy.

### 1. Epics (Parent Tickets)
Group related stories into an Epic. For each Epic, define:

#### **[EPIC-01] Epic Title**
- **Description:** High-level summary of this phase of work.
- **Business Capability:** The overarching capability this enables.
- **Success Metrics (KPIs):** Define how you will *measure* epic completion beyond just ticket closure (e.g., "API p95 latency < 200ms under load test", "Zero PII data leaks in security scan").
- **RACI Matrix:**
  | Role | Responsible | Accountable | Consulted | Informed |
  |---|---|---|---|---|
  | Product Owner | | ✅ | | |
  | Tech Lead | | | ✅ | |
  | Backend Dev | ✅ | | | |
  | SecOps | | | ✅ | |
  | Business VP | | | | ✅ |

### 2. User Stories & Tasks (Child Tickets)
For every child ticket under an Epic, use the following strict structure:

**[STORY-01.1] User Story Title**
- **User Story:** "As a `[role]`, I want to `[action]` so that `[benefit/value]`."
- **Description:** Technical context, data models, or specific implementation details derived from the LLD.
- **Dependencies:** Any preceding tickets that must be completed first. Explicitly flag **cross-team dependencies** and **external vendor dependencies**.
- **Acceptance Criteria (BDD / Gherkin Format):**
  - *Given* [an initial state or context]
  - *When* [a specific action is taken]
  - *Then* [the exact expected, measurable outcome]
  - **RULE 1:** Always include at least one "Sad Path" negative scenario.
  - **RULE 2:** Always include at least one performance acceptance criterion if the story touches an API or DB query (e.g., "Response must return within 300ms under 1,000 concurrent requests").
  - **RULE 3:** Include an accessibility criterion if the story touches UI (e.g., "All form elements must have ARIA labels and be keyboard navigable — WCAG 2.1 AA compliant").
- **Definition of Done (DoD):** Checkbox items required to close the ticket. Must include:
  - *[ ] Code reviewed by minimum 2 peers (including 1 senior)*
  - *[ ] Unit/Integration tests pass with >80% coverage on new code*
  - *[ ] Security scans (SAST/DAST/Dependency Checks via Snyk or equivalent) passed*
  - *[ ] Performance tested under expected load conditions*
  - *[ ] Logging, metrics, and distributed tracing added*
  - *[ ] Deployed to staging with smoke tests passing*
  - *[ ] API/Runbook documentation updated*
  - *[ ] Accessibility validated (if UI story)*
- **Estimated Effort (Fibonacci):** Story Points represent **Complexity + Effort + Uncertainty**. Use: 1, 2, 3, 5, 8. **Hard Rule:** Any story > 8 points MUST be decomposed before entering the backlog.

**[TASK-01.2] Technical Task** *(Non-user-facing backend/infrastructure work)*
- **Task Description:** (e.g., "Configure AWS IAM Roles with least-privilege policy for Lambda execution").
- **Acceptance Criteria:** Defined, verifiable technical success state.
- **Dependencies & Effort:** Same as above.

**[BUG-01.3] Bug Report** *(Defects discovered in testing or production)*
- **Steps to Reproduce:** Precise, numbered steps.
- **Expected vs. Actual Behaviour.**
- **Severity:** `P0-Critical` / `P1-High` / `P2-Medium` / `P3-Low`. P0/P1 bugs block the sprint and take priority over all planned stories.
- **Affected Environments:** Dev / Staging / Production.

---

## Phase 4: Risk Register, Delivery Standards & Retrospective Inputs

1. **Risk Register:** For each risk, document in tabular form:
   | Risk | Probability | Impact | Owner | Mitigation |
   |---|---|---|---|---|
   | Key engineer leaves mid-project | Medium | High | PM | Cross-train 2 engineers on critical modules |
   | 3rd-party API SLA breach | Low | Critical | Architect | Implement adapter pattern; identify fallback vendor |

2. **Scope Creep Protocol:** Any new requirement surfaced mid-sprint must be:
   - Added to the product backlog (NOT current sprint).
   - Sized and prioritized in the next Backlog Refinement.
   - Traded for existing scope if the Product Owner deems it urgent.

3. **Definition of Ready (DoR):** No ticket enters a Sprint unless ALL of the following are true:
   - Acceptance Criteria clear (including negative paths, NFRs, and performance thresholds).
   - All dependencies are unblocked.
   - UI/UX designs finalized and attached (for UI stories).
   - Story points assigned based on current team velocity.
   - Security and compliance implications reviewed.

4. **Agile Ceremony Cadence:**
   | Ceremony | Frequency | Duration | Owner |
   |---|---|---|---|
   | Sprint Planning | Start of each sprint | 2 hours | Scrum Master |
   | Daily Standup | Daily | 15 minutes | Team |
   | Backlog Refinement | Mid-sprint | 1 hour | PO + Tech Lead |
   | Sprint Review (Demo) | End of sprint | 1 hour | PO |
   | Sprint Retrospective | End of sprint | 45 minutes | Scrum Master |
