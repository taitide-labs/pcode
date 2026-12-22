# 统一采用 SQLite 作为唯一持久与内存存储后端

Status: accepted

放弃独立维护内存 `BTreeMap` 存储实现（`MemoryStorage`），统一以 `SqliteStorage` 作为持久化与测试内存仿真的唯一存储后端（生产使用文件数据库，测试与开发仿真使用 `SQLite :memory:` 叠加薄故障注入装饰器）。

并行维护 `MemoryStorage` 与 `SqliteStorage` 带来双份实现维护税，任何游标分页、分叉复制、约束校验或文档修订语义变更都必须同步两套逻辑，且仍存在内存实现通过而生产 SQL 失败的语义漂移风险。`SQLite :memory:` 在毫秒级完成初始化与执行，同时完整覆盖生产 Schema、二级索引、SQL 游标下推、`is_base` 修订快照定位与 `PRAGMA integrity_check` 物理一致性校验。

## 备选方案

- **保留 `MemoryStorage` 与 `SqliteStorage` 双实现并辅以一致性测试套件**：虽在极高步数仿真下具备一定微秒级速度优势，但持续增加数百行重复代码与双份契约同步成本。

## 影响

- 崩溃与提交线故障测试通过薄 `Storage` 装饰器注入前缀拒绝、回执短缺与存储错误，底层仍执行真实 SQLite 事务。
- 若未来引入不支持 SQLite 的目标宿主（如浏览器存储）或实测大规模仿真出现明确性能瓶颈，再在独立适配器或 `dev-fakes` 特性门控下按需引入新后端。
