# mystery_shoppers

Weekly load of the provider's `mystery_shopping_*.csv` files from SFTP into Snowflake.
Runs by itself on the `TIMER_SCHEDULE` setting (Monday 13:00 UTC = 5:00 AM PST) and emails a summary from Snowflake.

```
SFTP /uploads -> Azure Function (timer) -> stage -> validation -> BRONZE -> SILVER -> email
```

## Layout

| Path | Purpose |
|---|---|
| `function_app.py` | Timer-triggered function `sftp_to_bronze`: bronze load, then silver, then email |
| `loader.py` | SFTP -> stage -> validation -> bronze |
| `validator.py`, `validation_rules.json` | Row checks; bad rows go to `*_REJECTS` |
| `silver.py`, `silver_config.json` | Bronze -> silver (clean names, types, one row per key, KPI) |
| `notifier.py` | Sends the run summary: through Snowflake (`SP_SEND_RUN_EMAIL`), SMTP only as fallback |
| `connection.py` | SFTP and Snowflake connection helpers; run it to test both |
| `sql/setup/` | One-time Snowflake setup (roles, stage, audit table, silver database, email) |
| `sql/load/create_table_from_stage.sql` | Creates a bronze table from the first file's header |
| `sql/checks/` | `verify.sql` and `weekly_validation.sql`: queries to check each Monday run |
| `.github/workflows/deploy.yml` | Deploys to Azure on every push to `main` |
| `local.settings.json.example` | Template for local settings (copy to `local.settings.json`) |

## Setup order

1. Run `sql/setup/01_roles_grants.sql` and `04_silver_setup.sql` in Snowflake as an admin.
   Run `05_email_notification.sql` too (Part A as ACCOUNTADMIN, Part B as DATA_ENGINEER); without it no email is sent.
   Every recipient must be a Snowflake user with a verified email.
2. Create a key pair, attach the public key to the Snowflake user, and base64-encode the private key.
3. Create the Azure Function App (Python 3.11, Linux) and add the App Settings below.
4. Send the Function App's outbound IPs to the SFTP provider for port 1891.
5. Set `AZURE_FUNCTIONAPP_NAME` in `.github/workflows/deploy.yml` and add the repo secret `AZURE_FUNCTIONAPP_PUBLISH_PROFILE`
   (Function App > Overview > Get publish profile).
6. Push to `main`. Run the function once from the portal (Functions > sftp_to_snowflake > Code + Test > Test/Run).
7. Run `sql/checks/verify.sql` to confirm the data loaded. After that the function runs by itself on its schedule.

## App Settings

| Name | Value |
|---|---|
| `SFTP_PWD` | SFTP password (store as a Key Vault reference) |
| `SF_PRIVATE_KEY_B64` | base64 of `rsa_key.p8` (store as a Key Vault reference) |
| `SF_ACCOUNT` | Snowflake account identifier (default in `connection.py`) |
| `LOAD_MODE` | optional: `full` (default, reload everything) or `incremental` |
| `RUN_SILVER` | optional: silver runs by default; set `false` to skip it |
| `SMTP_*`, `NOTIFY_EMAILS` | optional fallback email, used only if the Snowflake email fails |
| `TIMER_SCHEDULE` | `0 0 13 * * 1` = every Monday 13:00 UTC (5:00 AM PST). Required: the function will not load without it |

Recipients of the email are the rows of the `NOTIFY_RECIPIENTS` table in Snowflake.

Everything else has a default in `connection.py` and can be overridden with
`SFTP_HOST`, `SFTP_PORT`, `SFTP_USER`, `SFTP_DIR`, `SF_USER`, `SF_ROLE`,
`SF_WAREHOUSE`, `SF_DATABASE` or `SF_SCHEMA`.

## Secrets

Never commit passwords, `.p8` keys or `local.settings.json`. They are listed in `.gitignore`.

## Local test

```
pip install -r requirements.txt
set SFTP_PWD=...                      (PowerShell: $env:SFTP_PWD="...")
set SF_PRIVATE_KEY_PATH=C:\keys\rsa_key.p8
python connection.py
```

The SFTP server only accepts allowlisted IPs, so this works only from an allowlisted network.
