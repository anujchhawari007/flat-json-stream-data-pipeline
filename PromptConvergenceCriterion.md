# Prompt Convergence Criterion | Analytics & Science

Once a prompt is pushed to **shadow mode** for accuracy monitoring, we track its performance against a **98% accuracy threshold**. If the prompt falls below this threshold, it needs to be taken back for refinement.

Currently, there is a missed opportunity window in identifying the right time to pull a prompt back for refinement. After a certain point, the prompt's performance plateaus and the mismatch rate becomes relatively stable and doesn't improve further. Without a systematic detection mechanism, we either:

* **Act too late** — wasting volume on a prompt that has already settled into suboptimal performance.
* **Act too early** — pulling a prompt before we have enough volume or evidence of its true steady-state behavior.

### Prompt Convergence Detection

We propose a statistical method called `Prompt Convergence` that identifies the precise point at which a prompt's performance has stabilized (converged) for a given label of a parameter. Once convergence is detected, the prompt should be taken back for refinement for that specific label. We intend to measure the prompt convergence at a label instead of prompt level. 

### Key Concepts

#### key terms

* **Parameter**: A question evaluated by the prompt (e.g., *"Is the claim valid?"*).
* **Labels**: The possible outcomes for that parameter (e.g., *Yes*, *No*).
* **Volume Interval**: A fixed batch size of records (e.g., 30 records) set independently at each label level, used as the unit of measurement for tracking performance over time.
* **Mismatch Rate:** The proportion of records within a volume interval where the prompt's output did not match the photon label.

### Convergence Detection Logic

The convergence check is performed **at each label level** of every parameter. The step-by-step process is as follows:

#### Step 1: Compute Moving Average of Mismatch Rate

For each label, calculate the moving average of the mismatch rate over the last 5 volume intervals.

`MA_t = (1/5) * Σ(i=t-4 to t) MismatchRate_i`

MA_t: Moving Average at time period t 
(1/5): Divides by 5 to get the average 
Σ: Summation symbol (adds up values) 
i=t-4 to t: Index ranges from (t-4) to t (5 periods total) 
MismatchRate_i: Mismatch rate at period i

#### Step 2: Compute Residual

Calculate the **residual** at each interval — the difference between the moving average.

`Residual_t = MA_t - MA_(t-1)` 

This captures how much the current performance deviates from the recent trend.

#### Step 3: Compute Moving Residual

Calculate the **moving residual** as the average of the residuals over the **past 2 intervals**.

`MovingResidual_t = (1/2) * Σ(i=t-1 to t)Residual_i`


#### Step 4: Convergence Decision

> **If Moving Residual < 1 for past 5 intervals, the label is considered converged.**
This means the prompt's mismatch rate for that specific label has stabilized within a narrow window and is unlikely to improve further without active refinement.

### Interpretation & Action

| Scenario 	| Moving Residual 	| Interpretation 	| Action 	|
|---	|---	|---	|---	|
|**Converged & Below 98% Accuracy**	|< 1	|Performance has plateaued below threshold	|**Pull prompt for refinement** for this label	|
|---	|---	|---	|---	|
|**Converged & At/Above 98% Accuracy**	|< 1	|Performance has stabilized at acceptable level	|**No action needed**	|
|**Not Converged**	|≥ 1	|Performance is still fluctuating	|**Continue monitoring**	|

[Image: image.png]


## Why Track Convergence at the Label Level?

Tracking convergence at the **label level** rather than the overall parameter level is a deliberate design choice driven by several practical realities:

### Handling Class Imbalance

In real-world data that we have seen through our OTC experience, label distributions are rarely balanced. For example, for the parameter *"Is the claim valid?"*:

* **Yes** may accumulate **900 records** quickly
* **No** may have only **150 records** in the same timeframe

If we tracked convergence at the parameter level (aggregated), the dominant class would **mask** the behavior of the minority class. The overall mismatch rate might appear converged, but the underrepresented label could still be highly volatile and unreliable.

By tracking at the label level, we ensure that **each label independently meets the minimum volume and stability criteria** before any refinement decision is made — e.g., requiring a minimum of **200 samples per label** before refinement is triggered.

### Detecting Label-Specific Prompt Weaknesses

A prompt may perform well on one label but poorly on another. For instance:

* Mismatch rate for **Yes**: 1% (excellent)
* Mismatch rate for **No**: 15% (poor)

An aggregated view would dilute this signal. Label-level tracking **pinpoints exactly which label the prompt struggles with**, enabling targeted and efficient refinement rather than a blind overhaul.

### Avoiding Premature or Delayed Refinement

Different labels converge at **different rates** depending on volume inflow and inherent complexity. Without label-level tracking:

* A **high-volume label** might converge early, but we'd wait unnecessarily for the overall metric to stabilize.
* A **low-volume label** might not have enough data yet, but the overall metric could falsely signal convergence — leading to **premature refinement** with insufficient evidence for the minority class.

Label-level tracking ensures we **act at the right time for each label independently**.

### Enabling Granular Refinement Prioritization

When multiple parameters and labels are in shadow simultaneously, label-level convergence gives us a **prioritized refinement queue**. We can answer questions like:

* Which specific labels have converged and are underperforming?
* Which labels still need more volume before a decision can be made?
* Where should refinement effort be focused for maximum accuracy uplift?
