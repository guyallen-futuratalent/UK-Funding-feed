# UK funding feed

Every night this reads new SH01 (share allotment) filings from the Companies House filings stream and sends them to the n8n UK funding tracker, which filters them and saves likely health and techbio companies to Airtable.

- `read-stream.mjs` reads the stream from the last saved position (`state.json`).
- Secrets needed (Settings > Secrets and variables > Actions): `CH_STREAM_KEY`, `N8N_WEBHOOK_URL`.
- Run it by hand from the Actions tab with "Run workflow".
