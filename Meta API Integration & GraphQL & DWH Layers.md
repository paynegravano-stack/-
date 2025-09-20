# Meta Marketing API 接入代码示例 + Webhook 验证 + GraphQL Schema + 数仓分层设计

本文档包含：
1. Meta API 接入（Token 流程、泛用客户端、广告 / Page 粉丝数据拉取、分页与速率控制）
2. Webhook 验证与签名校验（Express 示例）
3. GraphQL Schema（任务 / 指标 / Insights 聚合 / 订阅）
4. 数仓分层（ODS → STG → DWD → DWS → ADS）、星型模型与 ETL 参考
5. 任务调度与幂等设计要点
6. 后续可扩展方向

--------------------------------------------------
## 1. Meta API 接入整体流程概览

流程 (广告/粉丝增长分析典型)：
1. 获得用户授权（需要时）→ exchange short-lived token 为 long-lived token（60 天）
2. 后端安全存储 long-lived token（或 system user token）
3. 定时任务（cron / worker）按层级获取：
   - /v19.0/act_<AD_ACCOUNT_ID>/insights
   - /v19.0/<PAGE_ID>?fields=fan_count,followers_count
   - /v19.0/<AD_ID>?fields=creative{...}
4. 将原始 JSON 放入 ODS (events_raw / raw JSON)
5. 解析 & 归一化 → DWD（明细事实表，按日 / 按对象）
6. 聚合 → DWS（主题层，如粉丝增长、广告成本）
7. 输出 → ADS（报表服务 / API / GraphQL）

关键注意：
- 速率/配额：检查返回的 usage header 或错误 code=80004/17
- 重试/backoff：指数退避 + 最大尝试次数
- 幂等：基于 (date_start, date_stop, level_id, metric_digest) 生成唯一键
- 数据延迟：Meta 广告归因存在延迟，需滚动补采（T-0 ~ T-7）

--------------------------------------------------
## 2. 环境变量与配置

```
META_API_VERSION=v19.0
META_APP_ID=xxxx
META_APP_SECRET=xxxx
META_LONG_LIVED_TOKEN=EAAB...   # 切勿放前端
META_AD_ACCOUNT_ID=act_1234567890
META_PAGE_ID=123456789012345
```

--------------------------------------------------
## 3. Token 兑换（示例）

（生产通常只做一次，或在刷新前自动延长；System User Token 情况可不同）

```
GET https://graph.facebook.com/oauth/access_token
  ?grant_type=fb_exchange_token
  &client_id={APP_ID}
  &client_secret={APP_SECRET}
  &fb_exchange_token={SHORT_LIVED_USER_TOKEN}
```

返回 long-lived token，存储加密后写 DB。

--------------------------------------------------
## 4. Node/TypeScript 通用客户端 (metaClient.ts)

- 自动附加 access_token
- 支持重试 / backoff
- 分页（after / next）
- 简单速率保护（读取 usage header，超阈值则 sleep）

```
// src/meta/metaClient.ts
import fetch, { Response } from 'node-fetch';

interface MetaClientOpts {
  accessToken: string;
  version?: string;
  maxRetries?: number;
  baseUrl?: string;
}

export class MetaClient {
  private token: string;
  private version: string;
  private maxRetries: number;
  private baseUrl: string;

  constructor(opts: MetaClientOpts){
    this.token = opts.accessToken;
    this.version = opts.version || process.env.META_API_VERSION || 'v19.0';
    this.maxRetries = opts.maxRetries || 3;
    this.baseUrl = opts.baseUrl || 'https://graph.facebook.com';
  }

  async get<T=any>(path: string, params: Record<string,any> = {}): Promise<T> {
    const url = new URL(`${this.baseUrl}/${this.version}/${path.replace(/^\//,'')}`);
    for(const [k,v] of Object.entries(params)){
      if(v !== undefined && v !== null) url.searchParams.set(k, String(v));
    }
    url.searchParams.set('access_token', this.token);
    return this.request<T>(url.toString(), { method:'GET' });
  }

  private async request<T>(url: string, init: RequestInit, attempt=0): Promise<T> {
    const res = await fetch(url, init);
    if(!res.ok){
      const body = await safeJson(res);
      const errCode = body?.error?.code;
      // 常见错误处理
      if(shouldRetry(errCode, res.status) && attempt < this.maxRetries){
        const delay = backoff(attempt);
          await sleep(delay);
        return this.request<T>(url, init, attempt+1);
      }
      throw new Error(`Meta API Error: ${JSON.stringify(body)}`);
    }
    handleUsageHeaders(res);
    return safeJson(res);
  }
}

function shouldRetry(code?: number, status?: number){
  if(status && status >=500) return true;
  const retryableCodes = [1,2,4,17,32,341,613,80004]; // transient / rate limit
  return code ? retryableCodes.includes(code) : false;
}

function backoff(attempt:number){
  const base = 500;
  return base * Math.pow(2, attempt) + Math.random()*250;
}

function sleep(ms:number){ return new Promise(r=>setTimeout(r, ms)); }

async function safeJson(res: Response){
  try { return await res.json(); } catch { return null; }
}

function handleUsageHeaders(res: Response){
  const businessUsage = res.headers.get('x-business-use-case-usage');
  const appUsage = res.headers.get('x-app-usage');
  // 可解析 JSON 判断速率接近阈值时记录日志或触发降频
  if(businessUsage) {
    // console.log('Business Usage:', businessUsage);
  }
}
```

--------------------------------------------------
## 5. 拉取广告 Insights（分页 + 日期滚动补采）

```
// src/meta/fetchInsights.ts
import { MetaClient } from './metaClient';
import { storeRawEvent } from '../storage/rawStore';

interface FetchAdsInsightsParams {
  level: 'campaign' | 'adset' | 'ad';
  datePreset?: string;          // e.g. 'today','last_7d'
  timeRange?: { since: string; until: string; };
  fields: string[];
  limit?: number;
}

export async function fetchAdsInsights(client: MetaClient, params: FetchAdsInsightsParams){
  const acc = process.env.META_AD_ACCOUNT_ID!;
  const baseParams: any = {
    level: params.level,
    fields: params.fields.join(','),
    limit: params.limit || 200
  };
  if(params.datePreset) baseParams.date_preset = params.datePreset;
  if(params.timeRange){
    baseParams.time_range = JSON.stringify(params.timeRange);
  }

  let urlPath = `${acc}/insights`;
  let total = 0;
  do {
    const data = await client.get<any>(urlPath, baseParams);
    if(Array.isArray(data.data)){
      for(const row of data.data){
        await storeRawEvent('ads_insight', {
          date_start: row.date_start,
          date_stop: row.date_stop,
          level: params.level,
          id: row[`${params.level}_id`],
          metrics: row
        });
        total++;
      }
    }
    const paging = data.paging;
    if(paging?.next && paging.cursors?.after){
      baseParams.after = paging.cursors.after;
    } else {
      break;
    }
  } while(true);

  return total;
}
```

滚动补采策略（伪代码）：
```
// cron job (每小时)
for d in [0..7]:
  since = today - d
  until = today - d
  fetchAdsInsights({ timeRange:{since, until} })
```

--------------------------------------------------
## 6. Page 粉丝数 (fan_count) 拉取

```
// src/meta/fetchPageFans.ts
import { MetaClient } from './metaClient';
import { storeRawEvent } from '../storage/rawStore';

export async function fetchPageFanCount(client: MetaClient){
  const pageId = process.env.META_PAGE_ID!;
  const data = await client.get<any>(`${pageId}`, {
    fields: 'fan_count,followers_count,name'
  });
  await storeRawEvent('page_fans_snapshot', {
    page_id: pageId,
    ts: new Date().toISOString(),
    fan_count: data.fan_count,
    followers_count: data.followers_count,
    name: data.name
  });
  return data;
}
```

--------------------------------------------------
## 7. 原始事件存储示例 (Postgres)

```
// src/storage/rawStore.ts
import { Pool } from 'pg';
const pool = new Pool({ connectionString: process.env.DATABASE_URL });

export async function storeRawEvent(source: string, payload: any){
  await pool.query(
    `INSERT INTO events_raw(source, external_id, payload)
     VALUES ($1,$2,$3)
     ON CONFLICT DO NOTHING`,
    [
      source,
      generateExternalId(source, payload),
      JSON.stringify(payload)
    ]
  );
}

function generateExternalId(source:string, payload:any){
  if(source === 'ads_insight'){
    const m = payload.metrics;
    return ['ads_insight', m.date_start, m.date_stop, m.level, m[m.level+'_id']].join(':');
  }
  if(source === 'page_fans_snapshot'){
    return ['page_fans_snapshot', payload.page_id, payload.ts.slice(0,13)].join(':');
  }
  return source + ':' + Date.now();
}
```

对应表：
```
CREATE UNIQUE INDEX IF NOT EXISTS uniq_events_raw_external
  ON events_raw(source, external_id);
```

--------------------------------------------------
## 8. 归一化与聚合 (Worker)

```
// src/workers/normalizer.ts
import { Pool } from 'pg';

const pool = new Pool({ connectionString: process.env.DATABASE_URL });

export async function normalizeAdsInsights(batchSize=500){
  const { rows } = await pool.query(
    `SELECT id, payload
     FROM events_raw
     WHERE source='ads_insight' AND processed=false
     LIMIT $1`,
    [batchSize]
  );

  for(const r of rows){
    const p = r.payload;
    const m = p.metrics;
    await pool.query(
      `INSERT INTO dwd_ads_insights
        (date, level, object_id, impressions, clicks, spend, campaign_id, adset_id, ad_id)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
       ON CONFLICT DO NOTHING`,
      [
        m.date_start,
        m.level,
        m[m.level+'_id'],
        m.impressions || 0,
        m.clicks || 0,
        m.spend || 0,
        m.campaign_id || null,
        m.adset_id || null,
        m.ad_id || null
      ]
    );
    await pool.query('UPDATE events_raw SET processed=true WHERE id=$1', [r.id]);
  }
}
```

（聚合层再汇总到 dws_fan_growth / dws_cost_metrics）

--------------------------------------------------
## 9. Webhook 验证（Graph API Subscription）

- 验证 GET：hub.mode / hub.verify_token / hub.challenge
- 签名头：X-Hub-Signature-256=sha256=...

```
// src/routes/webhook.ts
import express from 'express';
import crypto from 'crypto';
import { storeRawEvent } from '../storage/rawStore';

const router = express.Router();
const VERIFY_TOKEN = process.env.META_VERIFY_TOKEN!;
const APP_SECRET = process.env.META_APP_SECRET!;

router.get('/', (req,res)=>{
  const mode = req.query['hub.mode'];
  const token = req.query['hub.verify_token'];
  const challenge = req.query['hub.challenge'];
  if(mode === 'subscribe' && token === VERIFY_TOKEN){
    return res.status(200).send(challenge);
  }
  return res.sendStatus(403);
});

router.post('/', express.raw({type:'application/json'}), (req,res)=>{
  const signature = req.header('X-Hub-Signature-256');
  if(!verifySignature(signature, req.body)){
    return res.sendStatus(403);
  }
  try {
    const json = JSON.parse(req.body.toString());
    // 记录原始事件
    storeRawEvent('webhook', json).catch(console.error);
  } catch(e){
    console.error('Webhook parse error', e);
  }
  res.sendStatus(200);
});

function verifySignature(sigHeader:string|undefined, body:Buffer){
  if(!sigHeader) return false;
  const [algo, hash] = sigHeader.split('=');
  if(algo !== 'sha256') return false;
  const expected = crypto.createHmac('sha256', APP_SECRET).update(body).digest('hex');
  return crypto.timingSafeEqual(Buffer.from(hash), Buffer.from(expected));
}

export default router;
```

注意：POST 必须用 express.raw 保留原始 body 进行签名校验。

--------------------------------------------------
## 10. GraphQL Schema (SDL) 示例

功能覆盖：用户、任务、指标、Insights 聚合、订阅任务状态。

```
# schema.graphql
scalar DateTime

enum TaskStatus {
  PENDING
  RUNNING
  PAUSED
  DONE
  FAILED
}

type User {
  id: ID!
  email: String!
  name: String!
  role: String!
  createdAt: DateTime!
}

type GrowthTask {
  id: ID!
  targetUrl: String!
  strategy: String!
  amountPlanned: Int!
  amountCompleted: Int!
  budget: Float!
  speedPerHour: Int
  note: String
  status: TaskStatus!
  createdBy: User!
  createdAt: DateTime!
  updatedAt: DateTime!
  startAt: DateTime
  endAt: DateTime
}

type MetricSummary {
  totalFans: Int!
  spend: Float!
  cpa: Float!
  tasksRunning: Int!
  successRate: Float!
  updatedAt: DateTime!
}

type FansTrendPoint {
  date: String!
  fansAdded: Int!
  spend: Float
  cpa: Float
}

type StrategyDistribution {
  strategy: String!
  value: Int!
}

type AdsInsight {
  date: String!
  level: String!
  objectId: String!
  impressions: Int
  clicks: Int
  spend: Float
  cpc: Float
  ctr: Float
}

input TaskCreateInput {
  targetUrl: String!
  strategy: String!
  amountPlanned: Int!
  budget: Float!
  speedPerHour: Int
  note: String
}

input TaskUpdateInput {
  id: ID!
  status: TaskStatus
  note: String
  amountPlanned: Int
  budget: Float
}

type Query {
  me: User
  tasks(status: TaskStatus, q: String, limit: Int=50, offset:Int=0): [GrowthTask!]!
  task(id: ID!): GrowthTask
  metricSummary: MetricSummary!
  fansTrend(days:Int=7): [FansTrendPoint!]!
  strategyDistribution: [StrategyDistribution!]!
  adsInsights(date:String, level:String, limit:Int=100): [AdsInsight!]!
}

type Mutation {
  createTask(input: TaskCreateInput!): GrowthTask!
  updateTask(input: TaskUpdateInput!): GrowthTask!
  deleteTask(id:ID!): Boolean!
}

type Subscription {
  taskStatusChanged(taskId:ID!): GrowthTask!
}
```

Subscription 实现（Apollo Server）利用 pub/sub (Redis / in-memory)；状态变更时 publish。

--------------------------------------------------
## 11. GraphQL 解析器片段（任务相关）

```
// src/graphql/resolvers/task.ts
import { PubSub } from 'graphql-subscriptions';
const pubsub = new PubSub();
const TASK_STATUS_CHANGED = 'TASK_STATUS_CHANGED';

export const taskResolvers = {
  Query: {
    tasks: async (_:any, args:any, ctx:any) => {
      return ctx.db.task.findMany({
        where: {
          status: args.status || undefined,
          OR: args.q ? [
            { targetUrl: { contains: args.q } },
            { note: { contains: args.q } }
          ] : undefined
        },
        take: args.limit,
        skip: args.offset
      });
    }
  },
  Mutation: {
    updateTask: async (_:any, { input }:any, ctx:any) => {
      const old = await ctx.db.task.findUnique({ where:{ id: input.id }});
      if(!old) throw new Error('NOT_FOUND');
      // 权限检查省略
      const updated = await ctx.db.task.update({
        where:{ id: input.id },
        data:{
          status: input.status || old.status,
          note: input.note ?? old.note,
          amountPlanned: input.amountPlanned ?? old.amountPlanned,
          budget: input.budget ?? old.budget,
          updatedAt: new Date()
        }
      });
      await pubsub.publish(TASK_STATUS_CHANGED, { taskStatusChanged: updated });
      return updated;
    }
  },
  Subscription: {
    taskStatusChanged: {
      subscribe: (_:any, { taskId }:any) => pubsub.asyncIterator(`${TASK_STATUS_CHANGED}_${taskId}`),
      resolve: (payload:any)=> payload.taskStatusChanged
    }
  }
};
```

（可将 publish key 拆开：`${TASK_STATUS_CHANGED}_${updated.id}`）

--------------------------------------------------
## 12. 数仓分层设计

分层目标：可扩展、可审计、支持回溯与高性能聚合

层定义：
- ODS（Operational Data Store）= 原始事件（events_raw）
- STG（Stage）= 结构化中间层（拆 JSON / 标准化字段 / 清洗）
- DWD（Detail Warehouse Data）= 明细事实表（ads_insights_fact、page_fans_fact）
- DWS（Data Warehouse Service / 主题宽表）= 聚合宽表（dws_daily_growth, dws_daily_cost）
- ADS（Application Data Service）= 面向应用/报表的轻量抽取表（metric_snapshots, dashboard_cubes）

星型模型示例：
- 事实表：fact_ads_insight (date_key, ad_id, campaign_id, impressions, clicks, spend, ...)
- 维表：dim_date, dim_campaign, dim_page, dim_strategy
- 事实表：fact_page_fans (date_key, page_id, fans_start, fans_end, fans_added)
- 聚合：agg_fans_daily (page_id, date_key, fans_added, spend, cpa)

日期维度：
```
dim_date(date_key PK, date, year, month, day, week, is_weekend, quarter)
```

事实表（示例 ClickHouse）：
```
CREATE TABLE fact_ads_insight (
  date Date,
  level LowCardinality(String),
  object_id String,
  campaign_id String,
  adset_id String,
  ad_id String,
  impressions UInt32,
  clicks UInt32,
  spend Float32,
  insert_ts DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(date)
ORDER BY (date, object_id);
```

粉丝增长：
```
CREATE TABLE fact_page_fans (
  date Date,
  page_id String,
  fans_added Int32,
  spend Float32,
  cpa Float32,
  insert_ts DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(date)
ORDER BY (page_id, date);
```

聚合层（可用物化视图 Materialized View）：
```
CREATE MATERIALIZED VIEW agg_fans_7d
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (page_id, date)
AS
SELECT
  page_id,
  date,
  fans_added,
  spend,
  if(fans_added > 0, spend / fans_added, 0) AS cpa
FROM fact_page_fans;
```

--------------------------------------------------
## 13. ETL/调度参考

调度表（示意）：
| 任务 | 频率 | 描述 |
|------|------|------|
| fetch_page_fans | 15min | 拉取 fan_count 生成增量 |
| fetch_ads_insights_recent | 1h | 补采 T-0..T-3 |
| fetch_ads_insights_backfill | 1d | 补采 T-4..T-30 |
| normalize_raw_events | 5min | ODS -> DWD |
| aggregate_daily_growth | 15min | DWD -> DWS |
| snapshot_metrics | 1h | DWS -> ADS metric_snapshots |
| cleanup_old_raw | 1d | 超 90 天原始事件归档 |

幂等关键：
- INSERT ON CONFLICT DO NOTHING（或 MERGE）
- 增量逻辑基于唯一 external_id
- 对于粉丝增量：计算差值 fans_added = snapshot_today - snapshot_yesterday

粉丝增量计算（伪）：
```
WITH snaps AS (
  SELECT page_id, date(ts) AS d, max(fan_count) AS fans
  FROM page_fans_snapshot
  GROUP BY 1,2
)
INSERT INTO fact_page_fans(date, page_id, fans_added)
SELECT
  curr.d,
  curr.page_id,
  curr.fans - COALESCE(prev.fans, curr.fans) AS fans_added
FROM snaps curr
LEFT JOIN snaps prev
  ON prev.page_id = curr.page_id
 AND prev.d = curr.d - INTERVAL '1 day';
```

--------------------------------------------------
## 14. 指标计算示例

CPA 计算：
fans_added > 0 时：
\[ CPA = \frac{Spend}{FansAdded} \]

任务成功率：
\[ SuccessRate = \frac{CompletedTasks}{AllTasks} \times 100\% \]

--------------------------------------------------
## 15. 安全与合规要点

- 不在前端暴露访问令牌
- 定期轮换 / 监控 token 失效（捕获 OAuth 异常 code 190）
- 速率接近 90% 时动态降频
- Webhook 签名严格校验 + 幂等写入
- 数据脱敏：仅存储业务必要字段
- 对外导出加审计日志（谁在何时导出了什么）

--------------------------------------------------
## 16. 性能优化建议

- 批量 INSERT（Postgres：使用 COPY / clickhouse-client）
- 分区 (date range partitioning)
- 预聚合 Materialized View + 冷热数据分层（最近 30 天热数据）
- 高并发查询走缓存（Redis key: metrics:summary:<date_key>）

--------------------------------------------------
## 17. 常见错误处理

| 场景 | 错误码/表现 | 解决方案 |
|------|------------|----------|
| Token 过期 | OAuthException code 190 | 触发刷新/告警 |
| Rate Limit | code 4/17/613 | backoff + 调整 cron |
| 数据延迟 | Insights 不完整 | 滚动补采 T-7 |
| 负 CPA | fans_added=0 | 设默认/跳过 |
| Webhook 重复 | 相同 delivery.id | 幂等键忽略 |

--------------------------------------------------
## 18. 后续可扩展

- 引入 Kafka 替代 events_raw 轮询
- 实时推送（WebSocket / GraphQL Subscriptions）增量指标
- ClickHouse 代替部分聚合查询
- 预测模型：使用 ARIMA / Prophet 对粉丝增长预测
- 多租户隔离：加入 tenant_id 维度

--------------------------------------------------
## 19. 快速联调脚本 (示例)

```
// scripts/runFetch.ts
import { MetaClient } from '../src/meta/metaClient';
import { fetchAdsInsights } from '../src/meta/fetchInsights';
import { fetchPageFanCount } from '../src/meta/fetchPageFans';

async function main(){
  const client = new MetaClient({ accessToken: process.env.META_LONG_LIVED_TOKEN! });
  await fetchPageFanCount(client);
  await fetchAdsInsights(client, {
    level:'campaign',
    fields:['campaign_id','impressions','clicks','spend','date_start','date_stop'],
    datePreset:'today'
  });
  console.log('done');
}
main().catch(e=>{
  console.error(e);
  process.exit(1);
});
```

--------------------------------------------------
## 20. 总结

你现在拥有：
- 可复用 Meta API 客户端
- 广告与粉丝数据拉取样例
- Webhook 验证 & 签名校验
- GraphQL Schema（含订阅）
- 完整数仓分层与表结构模板
- ETL / 幂等 / 指标计算思路

下一步可继续要：
- 要 Kafka 版本事件流
- 要 ClickHouse 更详细建表脚本
- 要 GraphQL 订阅前端实现
- 要 预测模型初版脚本
- 要 CI/CD 流程 (GitHub Actions)

回复相应关键词即可。