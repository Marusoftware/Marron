# Marron 実装引き継ぎ

## 状態

- 作業ブランチ: `codex/core-foundation`
- 直近のリモートコミット: `e4f9eef` (`Harden relation persistence and migration rollout`)
- PR: https://github.com/Marusoftware/Marron/pull/1（未マージ）
- 実装はRust 2024 / Axum / SeaORM 2 / PostgreSQL。Phase 1の主要なCore API・認証・認可・監査・Discovery・Jam・Map実装まで入った。変更は未コミット。
- Phase 1の全体要件はMarron-docsのロードマップを参照。日本語・英語ページともに参照済み。

## 今回までの差分（未コミット）

- `Cargo.toml` / `Cargo.lock`: Argon2id、`rand_core`、SHA-256依存を追加。依存crateは取得済み。
- `src/auth.rs`: Argon2idログイン、opaque bearer session、失効・期限検査、ワンタイムbootstrap admin、ユーザー管理、default-deny policy、deny優先、append-only audit、監査一覧。bootstrapはPostgreSQL advisory transaction lockで多重起動時の二重作成を防ぐ。
- `src/httpapi.rs`: `/api/v1`を原則Bearer認証で保護。login、health/ready、Jam enrollmentのみ公開。認証済みtenant contextを各ハンドラーに渡し、更新系はDB transaction内でauditを記録。
- `src/resources.rs` / `src/relations.rs`: tenant-scoped create/list/get/update/delete。Resource/Relationの更新は部分更新、削除は関連FKにより参照中のデータを誤って消せない。
- `src/maps.rs` と `migrations/0003_maps.sql`: tenant-scoped Map/View/layout、Resource/Relationグラフ取得、ビュー/レイアウト/Map削除。すべて認証済みAPIに接続。
- `migrations/0004_security.sql` / `src/entities/*` / `src/migration/m20261201_000004_create_security.rs`: principal、local user、bearer session、policy、append-only auditのスキーマとentity。
- `src/discovery.rs` / `migrations/0005_discovery_jam.sql`: Discovery source、候補、provenance・freshness付きObserved State。Observed StateはDB triggerでUPDATE/DELETE/TRUNCATEを拒否。候補のResource登録は明示操作で、同一候補の二重登録は条件付きUPDATEで防止。
- `src/jam.rs`: 任意のobserver-only Jam principal。短命・一回限りのenrollment token（DBにはSHA-256のみ保存）、token/agent失効、heartbeat、capability reporting。JamからResource/Relationを書き換える経路は設けていない。
- `migrations/0006_phase1_user_audit_hardening.sql`: 既存の0004 migrationを改変せず、`local_users.disabled_at`追加とaudit→ResourceのFK解除を後続migrationで実施。既存auditがResource削除を妨げない。
- `scripts/postgres-backup.sh` / `scripts/postgres-restore.sh` / `scripts/postgres-backup-restore-check.sh`: custom-format dump、SHA-256確認、既存DBを上書きしない復元、隔離DBでの比較・復元後writeチェック。PostgreSQL 18の隔離環境でrecovery-checkの実行まで確認済み。
- `src/httpapi_integration_tests.rs` / `scripts/test-integration.sh`: PostgreSQL 18の一時コンテナを用いたHTTP統合テスト。tenant分離、session expiry/revoke、ユーザー作成・disable・password reset、default-deny/deny precedence、Resource/Relation/Map、Discovery登録、Jamのone-time enrollment・observer制約・失効をカバー。
- `README.md` / `ARCHITECTURE.md`: bootstrap手順、API、認証/認可方針、現在の実装範囲と制限を更新。

## API/初期セットアップ

- 初回のみ`.secrets/bootstrap-username`と`.secrets/bootstrap-password`（12文字以上）に値を入れてCoreを起動する。既定パスワードはない。ユーザーが1人でも作成された後はbootstrap値を無視する。
- `scripts/prepare-bootstrap-secrets.sh`でowner-only directoryと空ファイルを準備する。Composeは`MARRON_BOOTSTRAP_USERNAME_FILE` / `MARRON_BOOTSTRAP_PASSWORD_FILE`を使ってread-only bind mountし、パスワード値はcontainer environmentに渡さない。初回起動後、ファイル内容を空に戻す。非Compose環境向けに直接値のfallbackも残している。
- `POST /api/v1/auth/login`から`access_token`を取得し、`Authorization: Bearer <token>`を付ける。
- 人間ユーザーは最初default-deny。bootstrap adminから`POST /api/v1/users`で作成し、`/api/v1/policies`で明示的に権限を付ける。
- Jamは`POST /api/v1/jam/enrollments`で作成した一回限りのtokenで`POST /api/v1/jam/enroll`。通常APIの認証/認可とは別のobserver principalになる。
- login throttleは現時点でCoreプロセス単位（usernameあたり5回/15分）。複数Coreへ拡張するときはIngress側のrate limitも必須。

## 検証結果

- `cargo fmt --all --check`: 成功。
- `cargo check --all-targets --locked --offline`: 成功。
- `cargo test --locked --offline`: 成功（現行の全ユニットテスト）。
- `cargo clippy --all-targets --locked --offline -- -D warnings`: 成功。
- `git diff --check`: 成功。
- `bash -n scripts/*.sh` / `docker compose config --quiet`: 成功。
- `scripts/test-integration.sh`: 成功（fresh PostgreSQL 18 container、Phase 1 HTTP integration test 1 passed）。
- PostgreSQL 18の隔離Compose環境で0001〜0006のfresh migration、readiness、file-backed bootstrap、login、再起動後の永続性を確認。
- API integration: unauthenticated 401、default-deny、tenant間のResource/Relation/Map/Discovery/Jam境界、user create/duplicate/disable/enable/password resetとsession revoke、policy deny precedence、Resource/Relation CRUDとFK保護、Map/View/layout/graph、Discovery validation/observation/explicit registration、Jam one-time enrollment/heartbeat/capability/observer-only restriction/agent revoke/enrollment revoke、session expiry/logout、audit readを自動検証。
- Database constraints: `observed_states`と`audit_events`のappend-only trigger、Discovery candidateのResource参照解除を確認。
- `scripts/postgres-backup-restore-check.sh`: PostgreSQL 18コンテナ内で実行し、隔離DBへのbackup/restore/比較/post-restore write checkが成功。
- 検証用Compose project `marron-phase1-verify`と専用volumeは削除済み。他のCompose projectには触れていない。

## Phase 1の残り

1. API統合テストは追加済み。エンドポイント追加時は同テストを継続して拡張する。
2. OpenAPI生成、永続的/分散login throttling、tenant作成・招待フローは実運用前に追加検討（現時点では未実装）。
3. 実ネットワークのpolling adapter、IPAM、Plan/Preview/Applyは後続Phaseで実装する。

IPAMの本格機能、Plan/Preview/Apply、承認、人作業チケット、ラック詳細・物理配線詳細はPhase 2。HA・複数Core協調も対象外。

## 設計上の注意

- Marron-docsを仕様の正とする。JamなしでもCoreを利用できること。
- DiscoveryはManagement/Automationと分離し、発見した機器を自動で管理対象化しない。
- Observed Stateには取得元・時刻・鮮度を持たせ、失敗や未検出でResource/Relationを消さない。高頻度メトリクスは対象外。
- Map layoutはビューごとに保持し、Resource/Relationを複製しない。
- bootstrap adminに既定パスワードを置かない。Jamは人間ユーザーと別principal、observer専用から始める。
- backupは機密情報として扱い、復元は新規・空DBへのみ行う。

## Luna/Webレビュー

Phase 1は「安全にインフラ情報を登録・発見・把握・保全できるCore」を目指す。認証/監査を早期に導入し、Observed StateとDiscoveryを分離、Jamは任意機能として後続の縦断実装に含める提案。IPAMをPhase 1に前倒しする意見はあったが、Marron-docsのPhase 2記載を優先。
