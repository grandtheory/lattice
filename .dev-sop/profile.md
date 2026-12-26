# lattice · 开发规范

> **每条声明自带「怎么验」**。方法在 `code-dev-sop` skill 里；这里只写这个项目的值与命令。
> 只有项目所有者能改；改完同步改 `audit.md`。

## 声明

| # | 声明 | 值 | 怎么验 | 人/机 |
|---|---|---|---|---|
| 1 | 交付单元 | 版本目录 `docs/versions/v1.1.0/`：`prd.md` / `technical-design.md` / `test-plan.md` | `test -f docs/versions/v1.1.0/prd.md && test -f docs/versions/v1.1.0/technical-design.md && test -f docs/versions/v1.1.0/test-plan.md` | 机 |
| 2 | 文档位置 | 交付文档在 `docs/versions/v1.1.0/`；SDK 使用文档在 `sdk/java/README.md` | 路径存在 | 机 |
| 3 | 验证命令 | `mvn -B -ntp -f sdk/java/pom.xml verify`；`mvn -B -ntp -f server/pom.xml verify` | 每条在仓库根可运行 | 机 |
| 4 | 环境 | JDK 21+（CI 用 25）+ Maven 3.9+；SDK 测试不需要 Docker/数据库；server Testcontainers 用例需要可用 Docker（PostgreSQL 16） | `java -version`、`mvn -v`、`mvn -B -ntp -f sdk/java/pom.xml verify` 通过 | 人/机 |
| 5 | 编号 | SDK SemVer，当前 `1.1.0-SNAPSHOT`；版本目录 `docs/versions/v1.1.0/`；无自动编号脚本 | `grep -q '<version>1.1.0-SNAPSHOT</version>' sdk/java/pom.xml && test -d docs/versions/v1.1.0` | 机 |
| 6 | 交付边界 | 开发到 CI 绿的 PR 为止；合并、打 tag、发布由所有者 | 绿 PR | 人 |

## 补充约定

- **公开 API 与兼容性**：SDK 公开 API 变更保持 additive（SemVer minor），同步补测试与 `sdk/java/README.md`；不把 Moss 业务概念带入 SDK。
- **分支与工作区**：一个交付单元 = 一个工作区 = 一条分支（`<type>/<slug>`）= 一个 PR；新工作区建在主工作区同级，所有改动只落在单元工作区。
- **共享面**：`sdk/java/pom.xml`、`LatticeProtocol`、`LatticeNode`/`CommandReply`/`CatalogHandler` 等公开类型、`.github/workflows/`、`deploy/production/`；同一时刻一条分支修改，先设计后实现。
- **PR 记录**：PR 描述包含五节——改了什么 / 关卡清单 / 证据 / 没做什么 / 已知问题。
- **安全**：仓库为 public，不含密钥、生产凭据或部署私有配置；凭据只通过环境变量/受保护文件注入。
