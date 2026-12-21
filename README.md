# RupeeQ MVP

A minimal FastAPI + SQLite app for WhatsApp payment reminders and reconciliation. It requires Python 3.11+ and stores `rupeeq.db` beside the app by default.

## Run locally

```sh
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
uvicorn main:app --reload --env-file .env
```

Open <http://127.0.0.1:8000>. Add a Meta app ID and app secret to `.env` to use the “Continue with Meta” sign-in; register the configured callback URL in that Meta app. The login uses Meta OAuth and scopes each batch to its signed-in Meta user. Mock WhatsApp mode is enabled by default and records simulated sends without calling Meta. The admin page accepts one debtor per CSV, TSV, or whitespace-separated line in `Name, Phone, Amount` format. Indian mobile numbers may be written as 10 digits or with `+91`.

## Live WhatsApp setup

Create an approved WhatsApp Utility reminder template in Meta with body variables `{{1}}` (customer name), `{{2}}` (amount), `{{3}}` (payment reference), and `{{4}}` (the business UPI ID). The template should clearly say the recipient must verify the UPI payee before paying and should include a Quick Reply button labelled “I have paid”. A reply changes the request to `CLAIMED_PAID`; it is never proof of settlement. For direct UPI, the business checks the bank/UPI statement and uses “Mark verified” in RupeeQ. Create a separate approved Utility template with the same variables for payment verification notices to the submitter. Set both template names, phone number ID, permanent access token, app secret, template language, and a random webhook verification token in `.env`; then set `MOCK_WHATSAPP=false`. Subscribe the Meta webhook to WhatsApp message status and inbound message events and point it at `/webhook/whatsapp` over HTTPS.

The WhatsApp webhook validates Meta's `X-Hub-Signature-256` when `META_APP_SECRET` is set. A message reply can only set `CLAIMED_PAID`; `/webhook/payment` is the only route that sets `VERIFIED_PAID`. Payment webhook authentication currently requires a generic HMAC-SHA256 `X-RupeeQ-Signature` header using `PAYMENT_WEBHOOK_SECRET`. Replace that check with Razorpay's exact `X-Razorpay-Signature` verification against the raw request body before connecting a live gateway. The signature check also applies in mock mode.

Set a long random `APP_SECRET_KEY` before deployment and `ENVIRONMENT=production` to enable secure session cookies. SQLite is single-node local storage and sends are issued sequentially during upload; use a persistent database and background job queue as volumes grow. The cadence selection is stored but does not schedule future reminders yet.
