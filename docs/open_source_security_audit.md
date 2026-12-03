# InnoPool Open Source Security Audit

Use this checklist before making the pool repository public. The goal is to catch
secrets, unsafe defaults, exposed admin surfaces, registration abuse paths, and
reward-allocation risks before publishing.

## 1. Hard Stop: Do Not Publish These

Confirm these are not committed, copied into Docker images, or present in docs:

- `.env`, `.env.*`, production config files, or local override files.
- Database data directories such as `db_data/`.
- PostgreSQL dumps unless scrubbed.
- Private keys, wallet seed phrases, signing keys, API keys, or bearer tokens.
- `ADMIN_SECRET`, `POSTGRES_PASSWORD`, `DEEPSEEK_API_KEY`, Cloudflare tunnel
  tokens, AWS keys, C3 tokens, or fleet tokens.
- Invite codes that are valid on the live pool.
- Logs containing admin headers, fleet tokens, invite codes, wallet secrets, or
  infrastructure credentials.
- Production nginx basic-auth files or generated `.htpasswd`.

If a real secret was ever committed, rotate it before publishing. Removing it
from the latest commit is not enough if the old commit will be public.

## 2. Secrets Scan

Run from the repo root:

```bash
cd ~/tig-pool
gitleaks detect --source . --verbose
trufflehog git file://$(pwd) --only-verified
git status --short
```

If the tools are not installed:

```bash
sudo apt-get update
sudo apt-get install -y gitleaks
pipx install trufflehog || python3 -m pip install --user trufflehog
```

Manual checks:

```bash
git ls-files | grep -Ei '(^|/)(\.env|id_rsa|\.pem|\.key|credentials|secret|token|db_data|\.htpasswd)'
git log --all --stat -- '*.env*' '*secret*' '*token*' '*credential*' '*.pem' '*.key'
```

Do not publish until every finding is either a false positive or rotated.

## 3. Dependency And Container Audit

Python checks:

```bash
cd ~/tig-pool
python3 -m pip install --user pip-audit bandit
pip-audit
bandit -r pool_manager master -x "**/.venv/**"
```

Container and config checks:

```bash
trivy fs .
trivy config .
docker compose config
docker compose build pool_manager nginx
trivy image innopool_manager
trivy image innopool_nginx
```

Install Trivy if needed:

```bash
sudo apt-get update
sudo apt-get install -y wget apt-transport-https gnupg lsb-release
wget -qO - https://aquasecurity.github.io/trivy-repo/deb/public.key \
  | sudo gpg --dearmor -o /usr/share/keyrings/trivy.gpg
echo "deb [signed-by=/usr/share/keyrings/trivy.gpg] https://aquasecurity.github.io/trivy-repo/deb $(lsb_release -sc) main" \
  | sudo tee /etc/apt/sources.list.d/trivy.list
sudo apt-get update
sudo apt-get install -y trivy
```

## 4. Public Surface Review

Review every public route in `pool_manager/pool/routes.py`.

Expected public routes:

- Pool stats and health.
- Leaderboard.
- Member lookup by wallet.
- Registration with invite code.
- Fleet config by fleet token.
- Slave preflight report.

Expected protected routes:

- Every `/admin/*` route must require `X-Admin-Secret`.
- Any route that changes members, fleets, coinbase, autopilot, or master config
  must be admin-only.

Checks:

- No public route can update master config.
- No public route can activate/deactivate members.
- No public route can clear root/proof assignments.
- No public route exposes full `preflight_report` if it may contain machine
  details that should stay private.
- No public route returns admin secrets, fleet token hashes, invite codes, or raw
  internal config.

## 5. Fleet Registration Review

Fleet token and worker naming are security-sensitive because public miners use
them to join the pool.

Confirm:

- Fleet tokens are generated with `secrets.token_urlsafe`.
- Only token hashes are stored in the database.
- Fleet tokens are shown only once at creation.
- Fleet config lookup uses token hash comparison.
- Fleet labels are slugged before entering slave names.
- `machine_index` is normalized and length-limited.
- Public users cannot choose arbitrary `slave_name` values.
- Worker type is constrained to `cpu` or `gpu` when creating fleet machines.
- Fleet label changes, if ever added, do not silently rename existing workers.

Risk to avoid:

- A malicious user should not be able to register a slave name that matches
  another member, impersonates a system worker, breaks route regexes, or injects
  shell/SQL/log content.

## 6. Invite And Member Review

Confirm:

- Invite codes are single-use.
- Expired invite codes cannot be used.
- Wallets are normalized consistently.
- One invite cannot register unlimited non-fleet single workers.
- Fleet size declarations do not grant trust or capacity by themselves.
- Member `active=false` prevents capacity contribution and admin-visible
  enablement, but does not delete historical contribution records.

## 7. Worker Trust And Probation Review

Confirm:

- New public workers default to probation.
- Preflight success does not automatically grant trust.
- Low-spec override workers are visible and treated conservatively.
- Only active connected workers can count toward live capacity.
- Capacity-eligible logic uses recent clean completions, stale work, and recent
  failures rather than registration counts.
- Offline registered workers do not inflate autopilot capacity.

## 8. Reward And Coinbase Review

This is the most important economic surface.

Confirm:

- Coinbase allocation is derived from measured contributions, not user-provided
  values.
- A member cannot write another member's wallet address into their own
  contribution record.
- Round allocation uses the intended round window.
- Public leaderboard and coinbase allocation use compatible contribution
  windows.
- Pool fee is read from trusted config only.
- Failed coinbase updates are visible in admin output.
- Logs contain enough detail to audit submitted block height and member count.
- No public endpoint can force a coinbase update or change payout config.

## 9. Autopilot And AI Co-Pilot Review

Confirm:

- `AUTOPILOT_MODE=apply` is required before deterministic autopilot applies
  changes.
- AI co-pilot recommendations are read-only unless a separate guarded bridge is
  explicitly implemented.
- AI recommendations are contract-validated before display/storage.
- Unsupported AI actions move to `blocked_actions`.
- AI cannot change secrets, wallets, payout config, or cloud infrastructure.
- Stale/proof gates, reward-funnel gates, and worker-trust gates cannot be
  bypassed by AI output.
- Manual `admin.py ai-optimizer` is understood to be a forced one-off run.

## 10. Nginx And Exposure Review

Confirm:

- Public website routes expose only intended static files and public APIs.
- Operator UI is protected by basic auth.
- Admin API is not exposed without `X-Admin-Secret`.
- Master slave API exposure is intentional and routed only as needed.
- Cloudflare Tunnel hostnames route to the intended nginx ports.
- Static files do not include source maps or config dumps with secrets.
- `nginx/Dockerfile` does not bake secrets into image layers.

## 11. Database Review

Confirm:

- Queries use parameterized SQL for user-provided wallet, invite, token,
  `machine_index`, and label values.
- No SQL is built from raw user input except with strict normalization and safe
  fixed fragments.
- Runtime migrations do not weaken existing data constraints.
- Indexes exist for lookup-heavy secret/token/member fields where needed.
- Backup/dump procedures exclude secrets or encrypt dumps.

## 12. Logging Review

Logs should help diagnose the pool without leaking credentials.

Confirm logs do not print:

- Admin secret.
- DeepSeek key.
- Database password.
- Raw fleet token after initial user-facing generation.
- Invite codes in public logs.
- Cloudflare/AWS/C3 credentials.
- Private wallet material.

Safe to log:

- Slave names.
- Fleet IDs.
- Wallet prefixes or full public wallet addresses.
- Block heights.
- Aggregate counts.
- Non-sensitive autopilot decisions.

## 13. Files To Review Manually

At minimum, inspect:

- `pool_manager/pool/routes.py`
- `pool_manager/pool/autopilot.py`
- `pool_manager/pool/ai_optimizer.py`
- `pool_manager/pool/coinbase.py`
- `pool_manager/pool/database.py`
- `admin.py`
- `configure_innopool.py`
- `docker-compose.yml`
- `nginx/nginx.conf`
- `nginx/Dockerfile`
- `postgres/init.sql`
- `pool_website/`
- `pool_website/static/fleet-install.sh`
- `pool_website/static/preflight.sh`

## 14. Publish Gate

Only publish when all are true:

- Secrets scan is clean or every finding is a false positive.
- Any historically committed real secret has been rotated.
- `.env.example` exists and contains safe placeholders only.
- README documents required environment variables without real values.
- Admin and operator endpoints are documented as private.
- Fleet token behavior is documented for miners.
- Security contact/reporting path is documented.
- License is intentional.
- Docker build from a fresh clone works without private files.
- Public website works after `docker compose build --no-cache nginx`.
- Pool manager starts with example config using safe defaults.

## 15. Suggested Public Security Note

Add a short `SECURITY.md` before publishing:

```markdown
# Security Policy

Please report vulnerabilities privately to the InnoPool operator before public
disclosure. Do not test against the live pool in a way that disrupts miners,
changes rewards, submits fake work, or attempts to access secrets.
```
