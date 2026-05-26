# Architecture Diagrams

## Files

- `nashalpha-architecture.drawio` — editable mxGraph XML, AWS4 icon set.
- `nashalpha-architecture.png` — PNG export for quick viewing in GitHub.

## How to Open / Edit

**Web (no install):**
1. Open https://app.diagrams.net
2. *Open Existing Diagram* → upload `nashalpha-architecture.drawio`

**VS Code:**
1. Install the *Draw.io Integration* extension (`hediet.vscode-drawio`)
2. Open `nashalpha-architecture.drawio` in VS Code — it renders inline.

**Desktop:**
1. Install draw.io Desktop from https://github.com/jgraph/drawio-desktop/releases
2. `File → Open` the `.drawio` file.

## How to Re-export the PNG

From draw.io:
```
File → Export As → PNG (Selection: Diagram, Zoom: 200%, Border: 20)
```

Or via the CLI:
```bash
# Requires drawio-desktop installed
drawio --export --format png --output nashalpha-architecture.png \
       --scale 2 nashalpha-architecture.drawio
```

## Diagram Conventions

- **Rows = logical layers** (Ingestion, Streaming, NLP/Sentiment,
  Storage, Game-Theoretic, Multi-Horizon, Execution/Audit).
- **Colour blocks** group services that share an IAM trust boundary.
- AWS service shapes use the `mxgraph.aws4.*` shape library (icons
  shipped with draw.io by default — no plugin required).
- Arrows are directional and labelled with the data being passed
  (e.g., "tick", "embedding", "order"). Dashed arrows indicate
  asynchronous fan-out; solid arrows are synchronous request/response.
