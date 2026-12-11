# 给校准对话与 Antigravity 的交接

**固定入口：** [GitHub · station-calibration](https://github.com/PoesisQ/AACD_accessibility/tree/main/station-calibration)。这个目录发布研究的轻量副本，不替代本地原始证据或站点主库。

每次这一对话形成新的校准数字、判断、论文依据或图，负责更新的人在本轮结束前：

1. 先核对远端 main。保留其他设备的更新；出现冲突先比较，不强推。
2. 按需更新 README 的数据日期、同步日期和“本次变化”，同步受影响的报告、图、汇总和引文。没有研究变化不做空提交。
3. 校对正文、国家表和 JSON 的单位、年份、分母与数字，检查相对链接。限定网络不算全国，设备不是地点，未知不写零。
4. 只提交本目录已审阅的小文件，并在推送后核对远端版本。第三方论文优先附 DOI、原文或作者数据页；有明确再分发许可才收全文。逐站数据、坐标、爬取回执、私有路径、凭证和大型附件留在本地。
5. 过期图或重复版本可从**本目录当前版**移除，由 Git 保留提交历史。不删本地原始证据，不重写历史。Antigravity 跟进时从 README 读起；遇到不同数字先核对数据日期、站种和计数单位。

**summary.json 怎么读：** evidence_date 是所用校准发布的日期，不等于各国统计日期。countries 每行是一国的一类站。map_records 是地图记录条数，不是去重营业站数。comparisons 的三栏分别是 traced（2024–2026、有可追溯编制／引用链）、recent（同一时期、含编制者不明）、all（含早年或年份不明）；各栏给出资料类型和观察条数。national_refs 只列全来源版本可直接比较的全国数。delta 是地图条数减参照数；pct 是差值除以参照数乘 100；正为多、负为少。空列表表示没有合格的全国参照，不是零站。论文中转引同一数字不等于独立核验。

English: Refresh the stable files after each substantive calibration change, update both dates, verify figures, counts and links, and push only reviewed files under this directory. Check the remote result. Keep old versions in Git history and keep raw data, private materials and third-party papers without redistribution permission out of the release. This handoff does not start an autonomous research task.
