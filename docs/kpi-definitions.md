# Manufacturing KPI definitions

These definitions are portfolio examples. A plant must approve the denominator, calendar, exclusions and source-of-truth rules before operational reporting.

## Production attainment

**Formula:** sum(good units) / sum(planned units), grouped by plant, line and production date.

- A zero or missing plan produces a null ratio, not infinity or zero.
- Confirm whether the plan is shift-, line- or order-level and how schedule changes are versioned.

## First-pass yield (FPY)

**Formula:** PASS inspections / (PASS + FAIL inspections), grouped by plant, line and inspection date.

- Unknown, pending and cancelled outcomes are excluded from the denominator.
- Track excluded outcomes separately; a high unknown rate can bias FPY upward.
- Rework that passes a later inspection remains a first-pass failure if the first recorded outcome was FAIL.

## Overall Equipment Effectiveness (OEE)

**Formula:** Availability × Performance × Quality.

- Availability = run minutes / planned production minutes.
- Performance = (ideal cycle seconds × total units) / (run minutes × 60).
- Quality = good units / total units.
- OEE is null when a component denominator is zero.
- The implementation does not cap components at 1.0. Values above 1.0 should trigger investigation of clock alignment, ideal cycle standards, count duplication or source quality.
- Agree whether planned downtime, breaks, changeovers, micro-stops and rework are included with plant stakeholders.

## Machine-hour telemetry

Group by plant, machine, metric, unit and truncated event hour. Publish average, maximum and sample count. Do not aggregate different units or metric definitions together.

## Ownership and change control

Assign a business owner to each KPI, version the definition, document source columns and exclusions, and test changes against representative shift and edge-case data.
