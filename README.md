# platform-api (stage 1)

Tek çağırma sözleşmesi ve iş durumu.

- `POST /v1/tasks` `{request_no, agent, input, caller, environment, pilot_group}`: aynı `request_no` ikinci kez gelirse aynı görevi döner (200, `replayed: true`), ikinci çalışma açmaz (201 değilse hata).
- `GET /v1/tasks/{task_id}` (alya `trace_id`), `GET /v1/tasks`, `POST /v1/tasks/{task_id}/cancel`.
- Durumlar: `sirada, calisiyor, onay_bekliyor, tamamlandi, insana_aktarildi, iptal_edildi, durduruldu, basarisiz`; A2A eşlemesi `a2a_state` alanında.
- Agent paketi `CATALOG_DIR` altından yüklenir; `package_digest` çalışma kaydına girer.
- `POST /v1/agents/{agent}/publish` `{eval_result, git_commit?, promote?, env?, region?}`: yükler paketi, docket'ta agent/sürüm oluşturur, imzalı eval kanıtını `:validate` eder, `:promote` ile pilot ortama alır (idempotent; `already_published`). Kanıt eksik/imzasızsa 422; docket kapısı dolarsa docket hatasını döner.
- `POST /v1/tasks/{task_id}/approve` `{approver}`: onay bekleyen görevin aracı için gateway'de tek kullanımlık onay oluşturur (`GATEWAY_URL`, opsiyonel `GATEWAY_APPROVAL_TOKEN`), runtime'ı `resume` eder; `POST /v1/tasks/{task_id}/deny` `{approver, reason?}` → `reddedildi`.
- `POST /v1/webhooks/{source}`: `X-Hub-Signature-256` / `X-Signature` HMAC (`WEBHOOK_SECRET` zorunlu); `request_no` yoksa `X-GitHub-Delivery` / `X-Jira-Webhook-Id` kullanılır; aynı teslimat tekrar geldiğinde aynı görev döner.
- `PLATFORM_API_TOKENS` (`{"token":{"team":"..."}}`) ekip sınırı: görev listeleme/okuma/iptal/onay yalnız kendi ekibi; `TEAM_QUOTAS` (`{"team":N}`) aktif (`sirada`, `calisiyor`) görev kotası; `GET /v1/fleet` ekip özeti; `GET /v1/tasks/{task_id}/trace` trace satırları.
- `DOCKET_URL` (+ `DOCKET_API_KEY`, `DOCKET_TENANT`, `DOCKET_ENV`) ayarlıysa çalışma öncesi docket resolve çağrılır; resolve olmuyorsa 409/503 fail-closed. `environment: "test"` bu kontrolü atlar (taslak paket eval hattında çalışabilsin); pilot/canlı için resolve zorunludur.
- `PLATFORM_API_TOKEN` ayarlıysa `/v1/*` için `Authorization: Bearer` ister; CORS açıktır (console ayrı porttan çağırır).
- Kalıcılık: `PLATFORM_API_DB` (SQLite).
- Test: `.venv/bin/pytest platform-api/tests -q`.
