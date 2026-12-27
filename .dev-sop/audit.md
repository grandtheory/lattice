# lattice · 审计标准

> **一个规范一套审计标准。** 这一份对应 `profile.md`；规范改了，这里跟着改。
> 判据在 `code-dev-sop` 的 `stages/`；这里只写**用哪条命令证明**。

| 关 / 时机 | 跑什么 | 期望 | 人/机 |
|---|---|---|---|
| 开工前 | profile 第 4 条「环境」在新工作区跑一遍 | 成立 | 人/机 |
| 1 需求 | 范围有「不做」、每条验收可映射用例、`docs/versions/v1.2.0/` 三份文档齐 | 过一遍 + 文件检查通过 | 人 |
| 3 技术设计 | `test -f docs/versions/v1.2.0/technical-design.md` | 退出 0 | 机 |
| 4 测试方案 | 照环境与 `docs/versions/v1.2.0/test-plan.md` 起一遍 `mvn -B -ntp -f sdk/java/pom.xml verify` | 通过 | 机 |
| 5 实现 | `test -f docs/versions/v1.2.0/technical-design.md`；`git status --short` 无 `target/` 等生成物入库 | 退出 0 | 机 |
| 6 验证 | `mvn -B -ntp -f sdk/java/pom.xml verify` | 全绿 | 机 |
| 6 验证 | `mvn -B -ntp -f server/pom.xml verify`（需可用 Docker/PostgreSQL 16；不可用记录未执行，由 CI 覆盖） | 全绿或如实记录未执行 | 机 |
| 6 验证 | `skmr skill invoke lijinzhao/code-audit` 跑一轮 | 无 blocker / high | 人/机 |
| 收口 | CI 绿；PR 五节齐（改了什么 / 关卡清单 / 证据 / 没做什么 / 已知问题） | 绿 | 人/机 |

不适用的关已整行删除（无界面，无第 2 关；单仓库，无工作区组装检查）。

## 豁免

| 不跑的检查 | 为什么 | 什么时候补 |
|---|---|---|
| 生产部署验证 | SDK 版本先完成代码与发布准备，部署由所有者决定 | 实际发布时 |
