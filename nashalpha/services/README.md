# Service stubs

These are **reference implementations** wired to the AWS infrastructure
declared in `../terraform/`. They are NOT production code — model logic
is stubbed, and no real broker/data-feed credentials are used.

Layout:

```
services/
├── ingestion/
│   ├── sec-edgar-scraper/         # BRD §3.1
│   ├── earnings-transcript-scraper/ # BRD §3.2
│   ├── news-stream-collector/     # BRD §3.3
│   └── market-data-collector/     # BRD §3.4
├── nlp/
│   └── hsmoe-router/              # BRD §4.3
├── game-theory/
│   ├── probit-game-estimator/     # BRD §4.1
│   └── markov-state-engine/       # BRD §4.2
├── engines/
│   ├── intraday-drl/              # BRD §5.1
│   ├── midterm-cnn-bilstm/        # BRD §5.2
│   └── longterm-e2e-optimizer/    # BRD §5.3
├── execution/
│   └── order-router/              # BRD §6.3 audit-aware
└── shared/                        # cross-cutting utilities
    ├── audit_log.py
    ├── lsh_dedup.py
    ├── rate_limiter.py
    └── __init__.py
```

Each service has a `main.py` entrypoint suitable for `python -m`
execution and a `Dockerfile` (where containerised on ECS Fargate).

## Installing

```bash
pip install -r requirements.txt
```

## Running tests

```bash
pytest ../tests/unit -q
```
