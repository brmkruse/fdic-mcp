# FDIC BankFind MCP Server

Live FDIC data (https://api.fdic.gov/banks/docs/) inside Claude, built for searching banks and building target lists.

## Use via Runlayer (hosted)
This server runs as a hosted Runlayer connector:
```
uvx --from git+https://github.com/brmkruse/fdic-mcp fdic-mcp
```
with env `FDIC_EXPORT_MODE=inline`, so `build_target_list` returns the CSV in the tool result. Ask Claude to save it as a file.

## Run locally
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python live_check.py          # should print the 5 largest TX banks
```
Claude Code: `claude mcp add fdic -- /ABSOLUTE/PATH/.venv/bin/python /ABSOLUTE/PATH/fdic_mcp.py`

Optional: `FDIC_API_KEY` (FDIC says keys aren't currently required; set one if you start seeing 429s).

## Tools
| Tool | Use it for |
|---|---|
| `search_banks` | Quick filtered search: states, asset/deposit range ($M), regulator, charter class, branch count, fuzzy name |
| `build_target_list` | Filter + join latest-quarter financials (FTEs, ROA, NIM, efficiency ratio) + thresholds, CSV for CRM import |
| `get_bank_profile` | Account research: details, last N quarters, M&A/structure history |
| `compare_banks` | Side-by-side latest quarter for up to 100 CERTs |
| `get_financials` | Quarterly Call Report trends for any field |
| `get_branches` | Branch footprint by state |
| `get_structure_changes` | Mergers/acquisitions/renames since a date (trigger events) |
| `get_failures` | Bank failures since 1934 |
| `query_fdic` | Raw access to any endpoint, filters, and aggregations |
| `field_guide` | Filter syntax + field cheat sheet |

Note: FDIC dollar fields are in **$ thousands**; tool inputs ending `_millions` convert for you.

## Example prompts
- "Build a target list of active banks in TX, OK, LA with $1B-$10B in assets and 200+ employees."
- "Profile CERT 3510 and summarize anything I should know before a discovery call."
- "Which banks in the Southeast completed a merger since 2025-01-01?"

## Docker / Runlayer Deploy (alternative)
`Dockerfile` and `runlayer.yaml` are included for `uvx runlayer deploy`.
