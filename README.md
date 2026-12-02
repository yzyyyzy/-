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

GET /api/v1/notices 接受 q、region、kind、subscribed、offset 和 limit。GET /api/v1/events 从 after=0 开始，保存响应的 next_cursor 供下次读取。返回 items 为空时继续使用该游标。

POST /api/v1/rule/preview 只预览草稿规则。响应包含草稿命中总数 `total`、最新至多 10 项 `items`，以及与当前历史标讯命中状态相比的 `saved_total`、`added_total` 和 `removed_total`。

订阅可选择在采购单位未知时保留项目待核。旧规则默认按已识别的采购单位匹配。预算未知是否保留由独立的选项控制，采购内容条件须与包含词条件同时满足。

如需向另一个系统主动投递，在 .env 配置 EVENT_WEBHOOK 和 EVENT_SECRET。接收方按 X-Event-Id 去重，并可用 EVENT_SECRET 计算原始请求体的 HMAC-SHA256，校验十六进制 X-Signature。主动投递失败会重试。飞书 Webhook 缺少接收方幂等键，网络响应丢失时可能重复投递。

## 站点和验收

- sources.json 按站点列出具体栏目、公开页面 URL 和适配方式。厦门市公共资源交易网、福建能源石化集团阳光采购、宁波阳光采购及上海国企采购已启用，补充源默认每 15 分钟检查。扩展其他市县或国企时，先用真实列表和详情验证。政采云综合入口保留为候选。
- 「采集状态」分别显示最近读取列表、连续扫描至和详情入库时间。发现公告后逐页保存详情任务和补采位置，恢复时重扫最后确认页。验证码和证书错误显示为覆盖缺口，尚未扫完的范围保留待补。四个详情处理槽中至少两个留给新公告。历史补采及重解析使用后台槽。
- 正文先入库，缺预算、采购单位或精确截止时，可读 PDF 在后台补查。已有关联的同项目公告可提供字段证据。已送达项目的附件补查不会再推一条标讯，仍可按最新核实的精确截止生成提醒。
- 项目详情区分项目预算、分包预算、最高限价、递交截止、报名截止、文件获取截止和开标时间。预算和时间可展开核对原文。只披露日期的递交截止显示为时间待核，待确认精确时间后才加入截止预警。
- 运行 .venv\Scripts\python.exe -X utf8 verify_sources.py 采样各栏目的首屏和最多两条详情，产出 data/source-verification.json。运行 .venv\Scripts\python.exe -X utf8 -m unittest -v 验证核心流程。
- 首版做一轮验收。检查已验证栏目的真实原文、后台记录、订阅预览、API 和导出文件。配置机器人后可用新发布的匹配公告核对飞书送达时间。本轮抽样不包含长期时效统计。
