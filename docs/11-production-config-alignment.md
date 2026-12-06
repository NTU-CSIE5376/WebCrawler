# Approved production configuration

Keep the production values in these tracked files. No crawler, API, GC or scheduling behavior is changed by this alignment.

| Item | Source | Approved value |
| --- | --- | --- |
| API database | containers/api/config/config.yml | Existing passwordless Yugabyte172.16.191.2:5433/crawlerdb |
| Site limits | containers/crawler/config/site_policies.yml | Existing38hosts;Wikipedia shared crawler concurrency7,QPS15,target8 |
| Dispatch | crawler settings and Compose | Existing20percent weighted API share |
| Capacity | containers/crawler/supervisord.conf | Worker15:384/150MB; others256/100MB (#87) |
| Discovery scoring | control.yaml and Compose | V2,V1fallback,steering enabled,16workers |
| Frontier scoring model | control.yaml (`golden_discovery_ranker_v1`) | MGL P_self v2 live (`mgl_live_enabled: true`, `mgl_shadow_artifact: /app/artifacts/mgl_pself_v2.joblib`); shadow off; V2/V1 artifacts stay loaded for rollback |
| Background ranker gates | control.yaml (`golden_discovery_ranker_v1`) | `rescore_ttl_days: 0`, `min_age_days: 0` (unscored_only mode), `score_change_min_dlogit: 0.1`, `unscored_query: hint`, `unscored_fallback_minutes: 60`, `unscored_all_domains: true` |
| Write-time scoring | ingest.yaml (`golden_discovery_ranker_v1`) | `ingest_mgl_v2_enabled: true` (`/app/artifacts/mgl_pself_v2.joblib`), `ingest_rescore_existing_enabled: true`, `ingest_score_change_min_dlogit: 0.1` |
| Sitemap patrol | sitemap.yaml | Batch1000,delay0.5s,loop60s |
| Cleanup | script defaults and ops/production/cron.d/crawl-result-cleanup | Consumed min2h; unread forced deletion disabled |

The model environment settings in Compose match the existing production settings; artifact files remain unchanged. Do not start the legacy PostgreSQL service or recreate databases during this alignment. Deploy only named pipeline services, preserving current dependency images and data mounts.

Before restarting crawler workers, preserve their memory-only normal requests. Use the existing per-domain IPC input format to return preserved work, and restore existing Retry-After runtime state before releasing inputs. API unfinished work already uses persisted result indices. These are operator steps; no startup recovery feature is added.

Do not interrupt the separately managed router7 catch-up operation. Services whose effective settings already match these values do not need a restart. Supervisor reread alone does not update cached group definitions; verify the affected crawler group when applying its15/7 capacity placement.

Retire old private Compose overrides after saving them. A retained file alias must resolve to the tracked configuration, not carry its own policy values.

Wikipedia concurrency reserves two additional requests for the existing sitemap processes. It does not establish an aggregate system QPS guarantee; see#145.

## MGL P_self v2 frontier scoring

MGL P_self v2 has scored the frontier in production since 2026-12-02. The values above were first applied through a private release override; they now live in the tracked YAML, so a deploy without that override runs the same configuration. The environment variables (`GOLDEN_DISCOVERY_RANKER_V1_*`) still take precedence over the YAML, and the code defaults (used when a key is absent) are unchanged: MGL off, `rescore_ttl_days: 5`, `min_age_days: 3`, `unscored_query: lateral`.

- `mgl_pself_v2.joblib` is not tracked (`artifacts/` is git-ignored). Keep it in the host's `artifacts/` next to the V2 and V1 files. With `mgl_live_enabled: true` and no loadable MGL artifact, ranker workers fail startup on purpose instead of writing legacy scores; the ingestor keeps running and stores new links unscored.
- Startup events to check in Loki: `golden_discovery_ranker_v1.mgl_live.enabled` (`feature_version: mgl_pself_v2`), `golden_discovery_ranker_v1.rescore_gate` (`mode: unscored_only`, `unscored_query_active: hint`), and on the ingestor `golden_discovery_ranker_v1.ingest_mgl_v2.enabled` and `ingest_rescore_existing.enabled`.
- Roll back the ranker and the ingestor together: `GOLDEN_DISCOVERY_RANKER_V1_MGL_LIVE_ENABLED=false` and `GOLDEN_DISCOVERY_RANKER_V1_INGEST_MGL_V2_ENABLED=false`. Restore a TTL above 0 only after that rollback. While MGL is live, a TTL adds nothing (write-time rescoring already follows inlink and parent changes) and rewrites `url_score_updated_at` on every row it visits, leaving rescore index tombstones.
- A future model switch needs the same order as v2: score new links with the new model first, backfill existing rows with a one-shot `rescore_before` cutoff, and keep `rescore_ttl_days: 0` during the backfill. A TTL running the previous model overwrites backfilled rows.
