# Data Pipeline Orchestration Wiki

## 概要

Data Pipeline Orchestrationは、複雑なデータワークフローを自動化・管理するためのオーケストレーションツールです。バッチ処理、ストリーミング処理、ETL/ELTパイプラインを統一的に管理し、スケジューリング、監視、エラーハンドリングを提供します。

## 主な機能

### パイプライン管理
- **ワークフロー定義**: YAML/JSONベースの宣言的パイプライン定義
- **依存関係管理**: タスク間の複雑な依存関係を自動解決
- **並列実行**: リソースを最適化した並列タスク実行
- **条件分岐**: データ品質チェックや外部条件に基づく動的ルーティング

### スケジューリング
- **Cronベース**: 従来のcron表記での定期実行
- **イベントドリブン**: ファイル到着、API呼び出し、メッセージキューイベントでのトリガー
- **手動実行**: オンデマンドでのパイプライン実行
- **バックフィル**: 過去データの一括処理機能

### 監視・可視化
- **リアルタイム監視**: パイプライン実行状況のリアルタイム表示
- **メトリクス収集**: 実行時間、成功率、リソース使用量の追跡
- **アラート機能**: 失敗時の自動通知（Slack、Email、Webhook）
- **ログ集約**: 各タスクのログを統一的に管理

## アーキテクチャ

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Web UI        │    │   API Server    │    │   Scheduler     │
│                 │    │                 │    │                 │
│ - Dashboard     │◄──►│ - REST API      │◄──►│ - Cron Jobs     │
│ - Pipeline View │    │ - GraphQL       │    │ - Event Trigger │
│ - Monitoring    │    │ - Authentication│    │ - Queue Manager │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 │
         ┌─────────────────────────────────────────────────┐
         │               Message Queue                     │
         │            (Redis/RabbitMQ/Kafka)             │
         └─────────────────────────────────────────────────┘
                                 │
    ┌────────────────────────────┼────────────────────────────┐
    │                            │                            │
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Worker Node   │    │   Worker Node   │    │   Worker Node   │
│                 │    │                 │    │                 │
│ - Task Executor │    │ - Task Executor │    │ - Task Executor │
│ - Resource Mgmt │    │ - Resource Mgmt │    │ - Resource Mgmt │
│ - Health Check  │    │ - Health Check  │    │ - Health Check  │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## クイックスタート

### 前提条件
- Python 3.8+
- Docker & Docker Compose
- Redis (メッセージキュー用)
- PostgreSQL (メタデータ保存用)

### インストール

```bash
# リポジトリのクローン
git clone https://github.com/your-org/data-pipeline-orchestration.git
cd data-pipeline-orchestration

# 仮想環境の作成と有効化
python -m venv venv
source venv/bin/activate  # Linux/Mac
# venv\Scripts\activate  # Windows

# 依存関係のインストール
pip install -r requirements.txt

# 環境変数の設定
cp .env.example .env
# .envファイルを編集してデータベース接続情報等を設定

# データベースの初期化
python manage.py migrate

# 開発サーバーの起動
docker-compose up -d  # バックエンドサービス
python manage.py runserver
```

### 最初のパイプライン作成

```yaml
# pipelines/hello_world.yaml
name: hello_world_pipeline
description: "シンプルなHello Worldパイプライン"

schedule:
  cron: "0 9 * * *"  # 毎日9時に実行

tasks:
  - name: extract_data
    type: python
    script: |
      import pandas as pd
      data = pd.DataFrame({'message': ['Hello', 'World']})
      return data
    
  - name: transform_data
    type: python
    depends_on: [extract_data]
    script: |
      data = get_input('extract_data')
      data['transformed'] = data['message'].str.upper()
      return data
    
  - name: load_data
    type: python
    depends_on: [transform_data]
    script: |
      data = get_input('transform_data')
      data.to_csv('/output/hello_world.csv', index=False)
      print("データが正常に保存されました")
```

## パイプライン定義

### 基本構造

パイプラインはYAMLファイルで定義し、以下の要素から構成されます：

```yaml
name: pipeline_name
description: "パイプラインの説明"
version: "1.0.0"
tags: [etl, daily, critical]

# スケジュール設定
schedule:
  cron: "0 2 * * *"
  timezone: "Asia/Tokyo"
  max_active_runs: 1

# 全体設定
config:
  timeout: 3600
  retry_count: 3
  retry_delay: 300

# タスク定義
tasks:
  - name: task1
    type: python
    # ... タスク詳細
```

### タスクタイプ

#### Pythonタスク
```yaml
- name: python_task
  type: python
  script: |
    import pandas as pd
    # Pythonコード
  requirements:
    - pandas==1.5.0
    - requests==2.28.0
```

#### SQLタスク
```yaml
- name: sql_task
  type: sql
  connection: postgres_prod
  query: |
    SELECT * FROM users 
    WHERE created_at >= '{{ ds }}'
```

#### Dockerタスク
```yaml
- name: docker_task
  type: docker
  image: "custom-etl-image:latest"
  command: ["python", "process.py"]
  environment:
    - ENV_VAR=value
```

#### HTTPタスク
```yaml
- name: api_call
  type: http
  method: POST
  url: "https://api.example.com/data"
  headers:
    Authorization: "Bearer {{ secret.api_token }}"
  payload:
    data: "{{ task_output.previous_task }}"
```

### 依存関係とデータフロー

```yaml
tasks:
  - name: extract_users
    type: sql
    # ...
    
  - name: extract_orders
    type: sql
    # ...
    
  - name: join_data
    type: python
    depends_on: [extract_users, extract_orders]
    script: |
      users = get_input('extract_users')
      orders = get_input('extract_orders')
      result = users.merge(orders, on='user_id')
      return result
```

## API リファレンス

### パイプライン管理

```bash
# パイプライン一覧取得
GET /api/v1/pipelines

# パイプライン詳細取得
GET /api/v1/pipelines/{pipeline_id}

# パイプライン作成
POST /api/v1/pipelines
Content-Type: application/json
{
  "name": "new_pipeline",
  "definition": "..."
}

# パイプライン実行
POST /api/v1/pipelines/{pipeline_id}/runs
{
  "parameters": {
    "start_date": "2024-01-01"
  }
}
```

### 実行管理

```bash
# 実行履歴取得
GET /api/v1/runs?pipeline_id={id}&status=success

# 実行詳細取得
GET /api/v1/runs/{run_id}

# 実行停止
POST /api/v1/runs/{run_id}/cancel

# 実行再開
POST /api/v1/runs/{run_id}/resume
```

## 設定ガイド

### 環境変数

```bash
# データベース設定
DATABASE_URL=postgresql://user:pass@localhost:5432/pipeline_db

# Redis設定
REDIS_URL=redis://localhost:6379/0

# セキュリティ設定
SECRET_KEY=your-secret-key
JWT_SECRET=jwt-secret-key

# 外部サービス設定
AWS_ACCESS_KEY_ID=your-access-key
AWS_SECRET_ACCESS_KEY=your-secret-key
SLACK_WEBHOOK_URL=https://hooks.slack.com/...
```

### 接続設定

```yaml
# config/connections.yaml
connections:
  postgres_prod:
    type: postgresql
    host: prod-db.example.com
    port: 5432
    database: production
    username: "${DATABASE_USER}"
    password: "${DATABASE_PASSWORD}"
    
  s3_bucket:
    type: s3
    bucket: data-pipeline-bucket
    region: ap-northeast-1
    access_key: "${AWS_ACCESS_KEY_ID}"
    secret_key: "${AWS_SECRET_ACCESS_KEY}"
```

## 運用ガイド

### デプロイメント

#### Docker Compose（開発・テスト環境）

```yaml
# docker-compose.prod.yaml
version: '3.8'
services:
  app:
    build: .
    ports:
      - "8000:8000"
    environment:
      - DATABASE_URL=postgresql://user:pass@db:5432/pipeline_db
    depends_on:
      - db
      - redis
      
  worker:
    build: .
    command: python manage.py worker
    depends_on:
      - db
      - redis
      
  scheduler:
    build: .
    command: python manage.py scheduler
    depends_on:
      - db
      - redis
      
  db:
    image: postgres:13
    environment:
      POSTGRES_DB: pipeline_db
      POSTGRES_USER: user
      POSTGRES_PASSWORD: pass
      
  redis:
    image: redis:6-alpine
```

#### Kubernetes（本番環境）

```yaml
# k8s/deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: pipeline-orchestrator
spec:
  replicas: 3
  selector:
    matchLabels:
      app: pipeline-orchestrator
  template:
    metadata:
      labels:
        app: pipeline-orchestrator
    spec:
      containers:
      - name: app
        image: pipeline-orchestrator:latest
        ports:
        - containerPort: 8000
        env:
        - name: DATABASE_URL
          valueFrom:
            secretKeyRef:
              name: pipeline-secrets
              key: database-url
```

### 監視とアラート

#### メトリクス

- **パイプライン成功率**: 過去24時間/7日間/30日間の成功率
- **平均実行時間**: パイプライン別の実行時間トレンド
- **リソース使用量**: CPU/メモリ/ディスク使用率
- **キュー長**: 待機中タスク数

#### アラート設定

```yaml
# config/alerts.yaml
alerts:
  - name: pipeline_failure
    condition: "pipeline.status == 'failed'"
    channels: [slack, email]
    message: "パイプライン {{ pipeline.name }} が失敗しました"
    
  - name: long_running_task
    condition: "task.duration > 3600"
    channels: [slack]
    message: "タスク {{ task.name }} が1時間以上実行中です"
```

### バックアップとリカバリ

```bash
# メタデータのバックアップ
pg_dump pipeline_db > backup_$(date +%Y%m%d).sql

# パイプライン定義のバックアップ
tar -czf pipelines_backup.tar.gz pipelines/

# リストア
psql pipeline_db < backup_20240101.sql
```

## トラブルシューティング

### よくある問題

#### パイプラインが実行されない

**症状**: スケジュールされたパイプラインが実行されない

**確認事項**:
1. スケジューラーサービスが起動しているか
2. cronスケジュールの形式が正しいか
3. パイプラインがアクティブ状態か

```bash
# スケジューラーの状態確認
docker-compose logs scheduler

# パイプラインの状態確認
python manage.py check_pipeline <pipeline_name>
```

#### タスクが失敗する

**症状**: 特定のタスクが常時失敗する

**デバッグ手順**:
1. タスクログの確認
2. 依存関係の確認
3. リソース制限の確認

```bash
# タスクログの確認
python manage.py logs <run_id> <task_name>

# リソース使用量の確認
docker stats
```

#### パフォーマンス問題

**症状**: パイプラインの実行が遅い

**最適化方法**:
1. 並列実行の調整
2. リソース制限の見直し
3. データベースのインデックス最適化

## コントリビューション

### 開発環境セットアップ

```bash
# 開発依存関係のインストール
pip install -r requirements-dev.txt

# pre-commitフックの設定
pre-commit install

# テストの実行
pytest tests/

# コードフォーマット
black src/
isort src/
```

### プルリクエストガイドライン

1. **ブランチ命名**: `feature/new-feature` または `bugfix/issue-123`
2. **コミットメッセージ**: 簡潔で説明的なメッセージ
3. **テスト**: 新機能には必ずテストを追加
4. **ドキュメント**: 機能変更時はドキュメントも更新

### 課題報告

バグ報告や機能要望は[[GitHub Issues](https://github.com/your-org/data-pipeline-orchestration/issues)](https://github.com/your-org/data-pipeline-orchestration/issues)でお願いします。

**バグ報告テンプレート**:
- 現象の詳細
- 再現手順
- 期待される動作
- 環境情報（OS、Pythonバージョン等）

## ライセンス

MIT License - 詳細は[[LICENSE](https://claude.ai/chat/LICENSE)](LICENSE)ファイルを参照してください。

## サポート

- **ドキュメント**: [[公式ドキュメント](https://docs.example.com/)](https://docs.example.com)
- **コミュニティ**: [[Slack](https://join.slack.com/pipeline-community)](https://join.slack.com/pipeline-community)
- **メール**: support@example.com