# 消防应急标讯

Windows 本机运行的公告采集和订阅后台。浏览器访问 [本机后台](http://127.0.0.1:8765/) 或 [API 文档](http://127.0.0.1:8765/docs)。采集数据、历史版本和待发队列保存在 data/notices.sqlite3，运行日志保存在 data/service.log。

## 启动与维护

在项目目录打开 PowerShell 7。首次安装需要 uv 和可访问软件依赖下载站点的网络。

~~~powershell
pwsh -ExecutionPolicy Bypass -File .\setup.ps1
pwsh -ExecutionPolicy Bypass -File .\install-task.ps1
Get-ScheduledTask -TaskName TenderMonitor
~~~

计划任务在当前用户登录时启动，每次失败间隔一分钟尝试重启，最多三次。已经注册时，可以使用 Start-ScheduledTask 或 Stop-ScheduledTask 控制运行。临时前台运行使用 .venv\Scripts\python.exe -m monitor，先暂停计划任务以避免端口和数据库竞争。电脑休眠期间暂停采集，恢复后从最近一次完整检查点补采。

## 飞书及 API

复制 .env.example 为 .env。在目标飞书群添加自定义机器人，启用签名校验后，将机器人 Webhook 和签名密钥分别写入 FEISHU_WEBHOOK 和 FEISHU_SECRET。配置会在后台下一轮读取。配置后的新事件会进入发送队列，现存事件仍可通过 API 获取。飞书凭据保存在本机，不放入日志或代码版本库。

福建省政府采购网持续要求验证码时，飞书提醒只显示当前受阻栏目。在运行采集器的 Windows 登录会话中打开本机后台，进入「采集状态」并点击该栏的「打开验证窗口」。系统先定位官网栏目，随后由用户输入验证码并点击「查询」。官网查询自行恢复时静默续采。只有目标栏在人工提交后返回有效结果，才发送成功确认。系统复用同一个浏览器会话，先检查最新列表，再按原检查点补采。浏览器配置保存在本机 `data/fj-cg-browser`。

上线前用 SQLite Backup API 生成一致性备份，在独立副本验证初始化、旧数据和恢复。若需回滚这项功能，停止 `TenderMonitor` 并确认 8765 端口释放，把 `sources.json` 中 `fj-cg` 的 `manual_verification` 改为 `false`，再启动原任务。保留当前数据库、待补检查点和浏览器配置。单独测试真实飞书发送前需明确授权。

GET /api/v1/notices 接受 q、region、kind、subscribed、offset 和 limit。GET /api/v1/events 从 after=0 开始，保存响应的 next_cursor 供下次读取。返回 items 为空时继续使用该游标。

POST /api/v1/rule/preview 只预览草稿规则。响应包含草稿命中总数 `total`、最新至多 10 项 `items`，以及与当前历史标讯命中状态相比的 `saved_total`、`added_total` 和 `removed_total`。

订阅可选择在采购单位未知时保留项目待核。旧规则默认按已识别的采购单位匹配。预算未知是否保留由独立的选项控制，采购内容条件须与包含词条件同时满足。

如需向另一个系统主动投递，在 .env 配置 EVENT_WEBHOOK 和 EVENT_SECRET。接收方按 X-Event-Id 去重，并可用 EVENT_SECRET 计算原始请求体的 HMAC-SHA256，校验十六进制 X-Signature。主动投递失败会重试。飞书 Webhook 缺少接收方幂等键，网络响应丢失时可能重复投递。

## 站点和验收

来源和栏目使用显式 ID。新增栏目时分配全局唯一的小写 ASCII ID，例如 `zj-cg-notice`。栏目改名、换入口或调整顺序时保留原 ID。来源组和栏目各自的 `enabled` 缺省为 true，两级都启用才参与采集。修改 `sources.json` 后，调度会在下一次请求边界读取新配置。暂停期间保留已有任务和检查点，重新启用后原任务可继续执行。

启动前可离线检查配置。命令会逐栏报告校验结果和有效启用数量。

```powershell
.\.venv\Scripts\python.exe -B -X utf8 source_validator.py
```

### 旧栏目 ID 升级与回滚

先确认 `TenderMonitor` 已停止、8765 无监听、没有独立采集进程。使用 SQLite Backup API 把生产库复制到独立文件，先对独立文件运行迁移和恢复演练。冻结映射见 `legacy_channel_ids.json`。每条映射记录的是升级前该栏原有的位置，后续调整栏目顺序无需同步调整映射。

```powershell
.\.venv\Scripts\python.exe -B -X utf8 migrate_channel_ids.py --database data/notices.sqlite3
```

迁移在持有 SQLite 写锁时创建一致性备份，默认保存在 `data/backups/stable-channel-ids-<北京时间>/notices.sqlite3`。迁移对照各表数据并检查完整性和外键，随后记录版本并提交。重复运行只核验已完成的迁移。迁移运行后仍由用户决定何时恢复服务。

回滚前停止写入，用 SQLite Backup API 保全当前数据库。先将旧备份恢复到独立文件，检查完整性、外键和原有任务，再核对并保全备份后新增的数据。旧版本程序应与采用旧栏目 ID 的数据库配套运行。数据库替换应处理 SQLite WAL 和共享内存文件，优先使用 Backup API 恢复至确认无写入的目标库。

- sources.json 按站点列出具体栏目、公开页面 URL 和适配方式。厦门市公共资源交易网、福建能源石化集团阳光采购、宁波阳光采购及上海国企采购已启用，补充源默认每 15 分钟检查。扩展其他市县或国企时，先用真实列表和详情验证。政采云综合入口保留为候选。
- 「采集状态」分别显示最近读取列表、连续扫描至和详情入库时间。发现公告后逐页保存详情任务和补采位置，恢复时重扫最后确认页。验证码和证书错误显示为覆盖缺口，尚未扫完的范围保留待补。四个详情处理槽中至少两个留给新公告。历史补采及重解析使用后台槽。
- 正文先入库，缺预算、采购单位或精确截止时，可读 PDF 在后台补查。已有关联的同项目公告可提供字段证据。已送达项目的附件补查不会再推一条标讯，仍可按最新核实的精确截止生成提醒。
- 项目详情区分项目预算、分包预算、最高限价、递交截止、报名截止、文件获取截止和开标时间。预算和时间可展开核对原文。只披露日期的递交截止显示为时间待核，待确认精确时间后才加入截止预警。
- 运行 .venv\Scripts\python.exe -X utf8 verify_sources.py 采样各栏目的首屏和最多两条详情，产出 data/source-verification.json。运行 .venv\Scripts\python.exe -X utf8 -m unittest -v 验证核心流程。
- 首版做一轮验收。检查已验证栏目的真实原文、后台记录、订阅预览、API 和导出文件。配置机器人后可用新发布的匹配公告核对飞书送达时间。本轮抽样不包含长期时效统计。

### 政采共享分页上线与回滚

浙江、上海政采采购公告和采购意向按北京时间的自然日共享列表分页。采集状态分别显示最早未覆盖区间、最近确认的新页、最近完成区间及依据。覆盖表示接口返回的列表已核验，详情仍可能排队。接口缺少可验证的稳定时间排序，完成依据为末页或有效空列表。

部署前用 SQLite Backup API 制作一致性备份，在独立副本上运行初始化及全量回归，验证原业务表和待补窗口可读。把备份恢复到另一份独立文件，运行 `PRAGMA integrity_check` 和 `PRAGMA foreign_key_check`，并对比项目、订阅、来源版本、队列及送达记录。正式重启前确认 `TenderMonitor` 和 8765 监听进程，停任务并确认端口释放后再保存上线前的最终 SQLite 备份，通过原计划任务启动。

上线后用 `/api/v1/sources` 和 `dated_list_coverage` 核对最早未覆盖区间、历史日期的推进和完成依据。日志中的「政采列表请求」按栏目、日期、查询指纹和页码记录请求，比较重复翻页时区分推进和锚点复核。首日同时核对新公告详情入队和静默历史的事件记录。

需要回滚时先停任务并确认端口释放，保存当前数据库的一致性副本。迁移只新增表，优先让上一版代码使用当前库，保留上线后新增的公告、订阅和送达记录。旧版继续处理库中剩余的待补范围。若数据库本身需要恢复，先将备份恢复至独立文件并验证，核对且保护备份后新增的记录，再替换生产库。
