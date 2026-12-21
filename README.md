# platform-api

Tek çağırma sözleşmesi, iş durumu ve self-servis yayın hattı.

- `POST /v1/tasks` `{request_no, agent, input, caller, environment, pilot_group}`: aynı `request_no` ikinci kez gelirse aynı görevi döner (200, `replayed: true`), ikinci çalışma açmaz (201 değilse hata).
- `GET /v1/tasks/{task_id}` (alya `trace_id`), `GET /v1/tasks`, `POST /v1/tasks/{task_id}/cancel`.
- Durumlar: `sirada, calisiyor, onaylaniyor, onay_bekliyor, tamamlandi, insana_aktarildi, iptal_edildi, durduruldu, basarisiz`; A2A eşlemesi `a2a_state` alanında. Onay kararı atomik CAS ile alınır; yarışı kaybeden istek `409 approval_in_progress` döner.
- Agent paketi `CATALOG_DIR` altından yüklenir; `package_digest` çalışma kaydına girer.
- Self-servis: `GET /v1/agents/{agent}/package` (prompt/skill okuma; ekip sahipliği), `POST /v1/agents/{agent}/draft` (prompt/skill; opsiyonel `expected_digest` → `409 digest_conflict`), `POST /v1/agents/{agent}/propose` (geçici git worktree + branch/commit; GitHub env varsa PR), `POST /v1/agents/{agent}/eval` (platform kendi üzerinde imzalı docket-evalkit çalıştırır), `POST /v1/agents/{agent}/publish` (promote=true ise onay bekleyen yayın isteği döner; onay sonrası docket agent/sürüm/validate/promote). Tüm agent uçları takım sahipliğiyle sınırlıdır.
- `POST /v1/agents/{agent}/publish` `{eval_result, git_commit?, promote?, env?, region?}`: with `promote=true` it creates a **pending promotion approval** and returns `202` (no docket mutation yet); the human approves with `POST /v1/promotions/{id}/approve` `{approver}`, which runs docket agent/version/validate/promote idempotently (`already_published`). `promote=false` publishes/validates without promotion. `GET /v1/promotions[?status=]`, `GET /v1/promotions/{id}`, `POST /v1/promotions/{id}/reject` `{approver, reason?}`. Approval is CAS-claimed; failed docket calls release the claim; `409 package_changed` if the catalog changed after request. Kanıt eksik/imzasızsa 422.
- `POST /v1/tasks/{task_id}/approve` `{approver}`: onay bekleyen görevin aracı için gateway'de tek kullanımlık onay oluşturur (`GATEWAY_URL`, opsiyonel `GATEWAY_APPROVAL_TOKEN`), runtime'ı `resume` eder; `POST /v1/tasks/{task_id}/deny` `{approver, reason?}` → `reddedildi`. `DOCKET_URL` varsa docket runtime approval kaydı da oluşturulur/karara bağlanır.
- `POST /v1/webhooks/{source}`: `X-Hub-Signature-256` / `X-Signature` HMAC (`WEBHOOK_SECRET` zorunlu); `request_no` yoksa `X-GitHub-Delivery` / `X-Jira-Webhook-Id` kullanılır; aynı teslimat tekrar geldiğinde aynı görev döner.
- `PLATFORM_API_TOKENS` (`{"token":{"team":"..."}}`) ekip sınırı: görev listeleme/okuma/iptal/onay yalnız kendi ekibi; `TEAM_QUOTAS` (`{"team":N}`) aktif (`sirada`, `calisiyor`) görev kotası; `GET /v1/fleet` ekip özeti; `GET /v1/tasks/{task_id}/trace` trace satırları (A2A alt span'ları dahil).
- A2A: `agent.peer_call` aracı `parent_trace_id` + `chain` ile alt görev açar; döngü (`a2a_cycle`) ve derinlik ≥4 (`a2a_depth_exceeded`) reddedilir.
- Kimlik: `POST /v1/tokens/exchange` `{subject_token, audience, scope?, agent?}` → 300 sn `iss=platform-api`, `act` claim'li HS256 JWT; `POST /v1/tokens/verify`. Exchange edilen JWT `Authorization: Bearer` olarak kabul edilir (`aud=PLATFORM_API_AUDIENCE`, varsayılan `platform-api`; `exp`, `iss`, `team`, `scope` ve `agent` kontrol edilir); statik servis token'ları çalışmaya devam eder.
- `DOCKET_URL` (+ `DOCKET_API_KEY`, `DOCKET_TENANT`, `DOCKET_ENV`) ayarlıysa çalışma öncesi docket resolve çağrılır; resolve olmuyorsa 409/503 fail-closed. `environment: "test"` bu kontrolü atlar (taslak paket eval hattında çalışabilsin); pilot/canlı için resolve zorunludur.
- CORS açıktır (console ayrı porttan çağırır).
- Kalıcılık: `PLATFORM_API_DB` (SQLite).
- Test: `.venv/bin/pytest platform-api/tests -q`.
