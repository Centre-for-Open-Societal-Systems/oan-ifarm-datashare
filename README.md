# oan-ifarm-datashare

`ifarm-datashare` reads iFarm's farm-management activities (planning, cultivation, sowing, harvesting)
from iFarm's Kafka topic `datashare.crpswnreg.farm-management.v1` and delivers them to the Crop Sown
registry.

Crop Sown's main path reads the same topic with the OpenG2P registry connector. This service is the
backup: it keeps a copy of every message and can send activities again when that is needed. Configure
it to sign as the same partner as the connector, so the registry ignores anything it has already received.

## What it does

- Stores every message under `data/events`, and marks it read on Kafka only once it is handled.
- Keeps only the newest version of each activity, and holds activities that are not complete yet.
- Translates iFarm's values (crops, seasons, fertilizers) and kebele codes to Crop Sown's codes.
- Sends each completed activity once, signed, to Crop Sown's Partner API (`/partner/ingest_data`).
  iFarm is one partner, so that is the only route; the staff API is never used.
- Puts a change to an activity that was already sent in `data/review` for a person.

It never writes to the Farmer Registry. Crop Sown's iFarm enricher finds the Farmer ID from the Fayda ID.

## Run locally

```bash
pip install -e ".[dev,kafka]"
cp config.example.yaml config.yaml   # then fill in the registry settings
cp .env.example .env                 # Kafka password and the partner signing key
ifarm-datashare consume              # read Kafka and deliver
ifarm-datashare summary              # counts by activity type and moment
ifarm-datashare audit --last 20      # what was received, translated and sent
ifarm-datashare retry                # apply held and set-aside messages again
ifarm-datashare replay-samples       # process sample files without Kafka
```

`config.yaml`, `.env`, `cert/` and `data/` hold secrets or personal data and are never committed.

## Tests

```bash
python -m pytest -q
```

## Image and deployment

```bash
docker build -t ifarm-datashare:<tag> .
kubectl apply -k deploy/k8s
```

The consumer runs as one replica, because its record of sent activities lives on one
`ReadWriteOnce` volume. See [docs/partner-api.md](docs/partner-api.md) for how delivery through the Partner API works.
