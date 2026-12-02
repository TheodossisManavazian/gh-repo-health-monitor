# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users

- **Dependency Reviewers:** engineers and maintainers deciding whether to adopt or keep an open-source dependency, checking a repository's activity before or during review.
- **Course Evaluators:** instructors and classmates assessing the big data project, who need to see the pipeline's results and understand the metrics quickly.

Both audiences carry equal weight.

## Product Purpose

Turns public GitHub activity (GH Archive) into three explainable health indicators per repository, shown on a dashboard, to support dependency review. Success: a reviewer can see how a repository's activity, contributor concentration and responsiveness are trending, and understand exactly how each number is defined.

## Positioning

Indicators are explainable and traceable to explicit rules (bots excluded, UTC weeks, first non-author human response), computed by a pipeline whose streaming results are verified against an independent batch recomputation. It offers evidence, not a verdict.

## Operating Context

- Data is a replay of historical GH Archive hourly files (simulated streaming), not live.
- Runs locally in Docker on a laptop (Postgres, Spark, Streamlit); only the S3 bucket is on AWS. Demo use only, no public deployment or auth planned.
- A sample-data generator allows a populated dashboard without AWS access.

## Capabilities and Constraints

- Three indicators per repository: weekly active contributors (distinct non-bot accounts per UTC week), top-3 contributor share, time to first human response.
- Weeks not fully covered by the data range are provisional; low-volume weeks are flagged.
- The dashboard is a multipage Streamlit app (overview and repository views); Streamlit is fixed, so design work fits its theming and components.
- Metric definitions live in `docs/data_model.md`; scope in `big_data_project_proposal.pdf`.

## Brand Commitments

None established beyond the product name, GH Repo Health Monitor.

## Evidence on Hand

- GH Archive data and the generated sample dataset (12 synthetic repos, four weeks, ids 1000000 to 1000011).
- Real data ingested so far is limited (one day). No customer quotes, benchmarks or usage numbers exist; do not fabricate them.

## Product Principles

- **No Verdicts:** never label a repository safe, unsafe, abandoned or healthy, and never add a composite score. Show indicators and let the reader judge.
- **Explainable Numbers:** every figure traces to a stated definition; terms match `docs/data_model.md`.
- **Data-Quality Signals Stay Visible:** provisional weeks and low-volume flags are shown as terse labels, never hidden.
- **Both Audiences Served:** usable for a real review in seconds, and legible to someone seeing the project for the first time.
