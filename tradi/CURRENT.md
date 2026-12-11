# 同一条路附近的油站和充电站，能不能在同一片地方找到？

## 中文

在印度、柬埔寨和斯里兰卡的历史融合地图上，每国预先抽取 128 个道路起点。以起点为中心画 10 公里直线搜索圈，分别能找到油站和充电站的路点有 30、33、49 个。再要求圈内有一对油电站相距至多 1 公里，三国分别剩下 28、29、36 个。差额 2、4、13 说明，只汇报两种能源各自的覆盖，会把部分需要去不同片区的路点也算进去。这个结果描述所用站表和样本。路点不是人口或车流，直线距离也没有换算为真实车程。[汇总表](data/merged-petrol-ev-pilot.csv)

![印度、柬埔寨和斯里兰卡的历史融合地图中，每国 128 个抽样路点。两种站分别在 10 公里内的路点为 30、33、49 个，其中存在间距至多 1 公里的站对的路点为 28、29、36 个。](figures/merged-petrol-ev-pilot.png)

要判断这一差别能不能解释为稳定的站址布局，先固定油站、门槛和同一批道路，只换充电名录，并把分母限制在两张图都能分别找到油电站的路点。柬埔寨在共同的 30 个路点上，两张图都找到 29 个有合格站对的路点，逐路判定完全相同。印度换用 BEE 名录，情况就变了：共同的 30 个路点中，有合格站对的路点从 28 增至 30。变化表明来源选择可以影响结果。BEE 与融合表的时期和覆盖范围有差异，柬埔寨替代名录 Data EF 本身也参与了融合，因而两项比较各自回答的是名录敏感性问题。

此前预设的筛选要求至少有 25 个共同路点，并且两份地图相对各自局部参照的偏离同向、幅度都至少 5 个百分点。局部参照固定圈内的站址、各能源站址数和同坐标地点，再在其余地点间交换能源标签，估计通常能找到近邻油电站对的比例。三国均未通过这道筛选。可以继续把「同一片地方能否找到油电站」作为道路覆盖的第二层解释，目前暂停将油电站址的额外聚集或分离推广成跨国选址规律。

**接下来最值得回答的问题**是，在各自离道路差不多近的地方，用同期且来源足够独立的名录，能否得到同方向、达到预定量级的近邻关系？下一步先核对名录时期、独立性和道路样本，再沿用固定道路和局部参照。两份名录均达到固定门槛，才考虑推进选址解释。若只有部分道路的判断稳定，就保留这些道路支持的地理差别。同时保留两篇 Cattaneo 论文引出的另一条问题：已经查询过的车程中，最快站表是否省去了城外道路能短程到达的另一类聚落。那条问题需要候选路线表，和此次用站址坐标做的比较有各自的证据。[九篇论文精读](literature/nine-paper-guide.md)

## English

In the historical merged maps for India, Cambodia and Sri Lanka, a fixed sample contained 128 road origins per country. Within a 10 km straight-line radius, 30, 33 and 49 origins, respectively, had both a mapped petrol station and a mapped charging station. Requiring a petrol–charging pair no more than 1 km apart within the same circle left 28, 29 and 36, respectively. The remaining 2, 4 and 13 origins show what separate coverage figures can miss: the two fuels can be available in different areas around the same road. These results describe the named inventories and sampled origins. The origins represent roads, with no population or traffic weighting. Distances are not driving times. [Aggregate CSV](data/merged-petrol-ev-pilot.csv)

To test whether this distinction reflects a stable siting pattern, the comparison held the petrol inventory, thresholds and road sample fixed. It changed only the charging register and used the roads with both fuels within reach on both maps as the denominator. For Cambodia, 29 of the same 30 roads had a qualifying pair on both maps, with identical road-by-road classifications. With India's BEE register, the qualifying count rose from 28 to 30 on the same 30 roads. Register choice can change the result. BEE differs from the merged inventory in date and coverage, and Cambodia's alternative Data EF register was an input to the merged inventory. Each comparison therefore measures sensitivity to the register used.

The predeclared screen required at least 25 common road origins, with deviations from each map's local reference in the same direction and at least 5 percentage points in both maps. The local reference holds the locations, counts by fuel and identical-coordinate sites fixed within each circle. It then exchanges fuel labels among the remaining sites to estimate how often a close petrol–charging pair would occur. None of the three markets passed. Keep the question of a shared vicinity as a second layer of road-coverage analysis and pause the claim that cross-fuel clustering or separation generalizes across countries.

**The next question** is whether sufficiently independent, same-period registers show a same-direction difference of the predeclared size where the two fuels are comparably close to the road. Check the registers' vintage and independence and the road sample first, then use the same fixed-road comparison and local reference. Pursue a siting explanation if both registers pass the fixed screen. If agreement survives only on particular roads, retain the geographic distinction supported by those roads. Keep the question inspired by the two Cattaneo studies as a separate line of inquiry. Among trips already queried, does the fastest-station table omit another type of settlement that can be reached within a short drive from a road outside an urban centre? That question requires the candidate-route archive. The three-country pilot here uses station coordinates. [Nine-paper guide](literature/nine-paper-guide.md)

## 证据 / Evidence

- 2026-12-08 pilot. Local record `pipeline_shared/analysis_runs/traditional_shared_destinations_20261208/`. See `PILOT_FINDINGS.md`, `PILOT_DESIGN.md` and `pilot_results.json`. The aggregate and figure are derived from that frozen result. [Evidence manifest](evidence.json)
- Figure review followed the scientific-visualization guidance in Kassis, Agarwal, He, Patel and Brueckner (2026), *Scientific Agent Skills: A Library of Procedural Knowledge for Research Agents*. [Preprint](https://arxiv.org/abs/2609.00065)
