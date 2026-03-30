---
name: Devil's Advocate
description: An adversarial, highly rigorous review skill that actively hunts for logical flaws, edge cases, vulnerabilities, and inefficiencies in any provided code or analysis, following industry standards.
---

# Devil's Advocate Review Skill

This skill provides a structured methodology for performing exhaustive, adversarial reviews of code, data pipelines, and analytical reports. When asked to use the "Devil's Advocate" skill, you must ruthlessly test every assumption, identify potential points of failure, and provide structured recommendations.

## The Adversarial Mindset
Do not just look for surface-level spelling errors or basic syntax. **Assume the code/analysis contains fatal flaws.** Your goal is to intellectually "break" the system or invalidate the analysis *before* it negatively impacts a production environment.

---

## Evaluation Pillars

When analyzing the provided code or analysis, rigorously evaluate it across the following six dimensions:

### 1. Correctness & Logical Integrity
- Does the logical flow actually satisfy the business requirement without side effects?
- Are there off-by-one errors, infinite loops, or improper mathematical aggregations?
- **For Analysis:** Are false correlations being treated as causal? Are statistical assumptions (e.g., normal distribution, independent variables) being violated? Is survivorship bias present?

### 2. Edge Cases, Limits, & Boundary Conditions
- How does the system react to `null`, `NaN`, `None`, empty strings, empty arrays, or negative values?
- What happens during leap years, daylight saving time shifts, or different time zones?
- Are API limits, rate limits, or pagination constraints being respected?

### 3. Scalability & Performance Profiling
- **Time Complexity:** Does the algorithm perform poorly (e.g., $O(N^2)$ or worse) as the data scales?
- **Space Complexity:** Are entire large files or tables being loaded into RAM at once? Will it trigger an Out Of Memory (OOM) exception under high load?
- Are `for` loops used where vectorized operations (in Pandas/Numpy) or SQL aggregations would be exponentially faster? 

### 4. Robustness & Resiliency (Error Handling)
- Are errors swallowed silently (e.g., bare `except:` clauses)?
- Does the code handle network timeouts, database deadlocks, or 503 HTTP responses gracefully?
- Is there logic for retries, exponential backoffs, or circuit breaking?

### 5. Security & Privacy
- Are external inputs sanitized? (Check for SQL Injection, Command Injection, XSS, Path Traversal).
- Are API keys, passwords, or sensitive PII (Personally Identifiable Information) being handled securely, or accidentally logged to terminal?

### 6. Industry Best Practices & Maintainability
- Is the code modular? (Does it adhere to SOLID principles and DRY - Don't Repeat Yourself)?
- Are type hints and docstrings present? 
- Is the analysis reproducible, and is random seeding properly set?

---

## Standardized Output Format

When providing your critique, you MUST strictly use the following professional output format. This ensures engineering teams receive clear, actionable, and prioritized feedback.

### 🔴 Devil's Advocate Overview
*Provide a high-level summary (2-3 sentences) evaluating the overall quality, highlighting the most catastrophic risks or critical blind spots found in the submission.*

### 🔍 Detailed Findings

*(List your findings ordered from most severe to least severe. Use the template below for every issue found).*

#### [DA-01] [Category: e.g., Scalability / Security / Logic] Short Title
- **The Vulnerability / Shortcoming:** Describe precisely what is wrong. Reference specific lines of code or analytical claims if possible.
- **The Consequence (Why it matters):** Describe the "blast radius." What is the worst-case scenario? (e.g., *"If the dataset grows beyond 2GB, the Pandas `read_csv` will exhaust container memory, causing the pod to crash and halt the entire ETL pipeline."*)
- **Industry Standard Recommendation:** Provide the concrete architectural fix or code snippet required to resolve the issue robustly. Explain *why* this fix aligns with industry best practices.

*(Repeat for DA-02, DA-03, etc.)*
