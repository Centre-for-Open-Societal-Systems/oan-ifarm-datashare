# iFarm through the Partner API

iFarm is one partner, so the iFarm consumer (`ifarm-datashare`) delivers to Crop Sown in one way only. It
sends each activity once, when it is complete, to `/partner/ingest_data` as a signed message. Crop Sown's
ingest pipeline and its iFarm enricher take it from there. The consumer never uses the staff API.

`registry_api.route` is `partner` by default and can't be anything else. A config that still says
`route: staff` is refused at start. Staff API settings left in a config (`base_url`, `auth`, `form_mapping`,
`finalize`, `missing_farmer_id`) are ignored, with a warning.

## How it works

| What arrives from iFarm | What the consumer does |
|---|---|
| An activity that is not complete yet | Keeps the newest version in `approval_queue` (`not_complete`) |
| A complete activity with no Farmer ID and no Fayda ID | Keeps it until a later version names the farmer |
| A complete activity with a Farmer ID or a Fayda ID | Translates the codes, signs it and sends it once; Crop Sown's enricher finds the Farmer ID from a FAN |
| A delete before sending | Drops the activity; nothing is sent |
| A change or delete after sending | Puts it in `review` for a person |
| An older version arriving late | Ignores it |

`send_when` lists the moments that count as complete: `planned` for planning, `completed` for the others.

The registry accepts the message first and checks its content later. A refused message is therefore not reported
to the consumer: it shows in **Incoming Messages** in the staff portal, so someone must watch that list.

If a reply is lost, the same message is sent again. The registry recognises its `event_id` and does not create a
second intake.

## What is needed from iFarm

The message format and the Kafka topic stay as they are. These need an answer or a fix in the data:

| Topic | Why |
|---|---|
| Send the Fayda FAN, or the Farmer ID | Since #484 Crop Sown finds a farmer by Farmer ID or FAN only; a FIN alone is refused |
| Fill `production_season`, also on harvests, and explain values such as `Tsedey 2026` | It is empty on harvests, and `Tsedey` is not a season the registry knows |
| Put the activity's stage on resent messages | "Send all existing records" publishes moment `resent` with no stage, so nothing can tell whether the activity is complete; such messages are held |
| Confirm that every finished activity gets a `completed` message | Without it the activity waits for ever |
| Confirm `planned` is the right moment to send planning | It is sent once, at that moment |

## Setting it up

1. Create a key pair: `openssl genpkey -algorithm ed25519 -out ifarm-signing.pem`, then
   `openssl pkey -in ifarm-signing.pem -pubout`.
2. In Partner Management, add the public key to the partner the registry connector uses
   (`Crop_sown_partner_internal` on staging) and approve it. Note its key ID. Signing as that same partner is what
   lets Crop Sown recognise a message this backup resends as one it already has.
3. Deploy Crop Sown with the iFarm data model `IFARM_TO_CROP_INTAKE` and its enricher (cropsown-regsitry #496).
4. Give the consumer the private key as `IFARM_PARTNER_SIGNING_KEY` (Secret `ifarm-datashare-secrets`). It is required.
5. In the consumer's config set `partner.base_url`, `partner.sender_id` and `partner.key_id`.

Check that signature validation is on in the Partner API. When it is off, unsigned messages are accepted too.

## Where the pieces live

| Piece | Where |
|---|---|
| Signing and sending | `src/ifarm_datashare/partner_api.py` |
| Wait, send once, review | `_send_once` in `populate.py` |
| Data model, key paths, patterns, template rows (cropsown-regsitry) | the `ifarm_to_crop_intake` rows under `cropsown-extension/.../meta_data/` |
| Enricher: farmer lookup, code translation (cropsown-regsitry) | `cropsown-extension/.../enricher_services/g2p_ifarm_enricher_services.py` |
| Template (cropsown-regsitry) | `cropsown-extension/.../templates/ifarm_to_crop_intake.j2` |
| Repeated messages (cropsown-regsitry) | `cropsown-extension/.../farmer_reference/ingest.py` |
| Tests | `tests/test_partner_api.py`; in cropsown-regsitry, `cropsown-extension/tests/test_ifarm_intake.py` |
