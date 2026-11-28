"""应急取水额度的分配与兑现引擎（纯函数，不写库）。

核心模型
========
一个供水期由以下要素描述：

- 输水网：河段（节点）上的有向无环图，边有本期整数容量；
- 供水点：位于某河段，有本期整数水量；
- 取水申请：目的河段、需求总量、优先级（小值优先，同级按创建顺序）；
- 安全条件：仅当河段绑定采样轮次的当前结论为 ``compliant`` 时，
  才允许新增用水经过该河段或从该河段供水；``pending``/``exceeded`` 均不允许。

两类计算
========

1. :func:`allocate` —— 顺序字典序最大分配。
   已领取量是不可撤回的下限：把历史回执的实际流量先从供水点与边容量中
   扣除，再按申请顺序依次使各申请"可领总额"尽可能大。实现上对每个申请
   求一次最大流，并在求完后锁死其汇边反向残量，使后续申请不能把流量改道
   走、从而保证"后面的申请不能以减少前面已能取得的额度换取更多水"。

2. :func:`plan_receipt` —— 一次领取的全局可兑现性与实际水流方案。
   不是只检查本次有路可走，而是把"本次领取 + 其余各申请剩余额度"一并
   放进同一张多源多汇网络做最大流；只有全部剩余额度能同时兑现时才通过。
   网络中每个供水点一条独立源边、每个申请一条独立汇边、本次领取再单独
   占一条"额外汇边"；对最终净流量做 DAG 分解后，只有经过额外汇边的
   路径进入回执，天然按供水点与路径归账。因此同一分配下先领哪个申请，
   都不会减少其他申请尚可兑现的额度。

整数性：所有容量均为整数，Dinic 增广产生整数流，分解得到的水量也是整数。
本模块不依赖任何第三方库。
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any

SUPER_SOURCE = "__source__"
SUPER_SINK = "__sink__"


class InfeasibleError(Exception):
    """剩余额度（含本次领取）无法同时兑现。"""


@dataclass
class Edge:
    id: int
    fr: int                      # 起点河段 id
    to: int                      # 终点河段 id
    capacity: int                # 剩余容量（已扣历史回执）


@dataclass
class Supply:
    id: int                      # 供水点 id
    reach_id: int
    amount: int                  # 剩余可发水量（已扣历史回执）


@dataclass
class Request:
    id: int
    target_reach_id: int
    demand: int
    drawn: int                   # 已领取量（不可撤回的下限）
    order: int                   # 排序后的申请位次（优先级 + 创建顺序）


@dataclass
class ReceiptPath:
    supply_point_id: int
    edge_ids: list[int]
    volume: int


@dataclass
class _Dinic:
    """整数容量最大流（Dinic）。

    边以 ``[to, rev(反向边在对端邻接表中的下标), cap]`` 存储；``cap`` 为
    残量。净流量 = 初始容量 - 残量，供流量分解使用。
    """

    n: int
    index: dict[Any, int]
    graph: list[list[list[int]]] = field(default_factory=list)
    level: list[int] = field(default_factory=list)
    it: list[int] = field(default_factory=list)

    @classmethod
    def build(cls, nodes: list[Any]) -> "_Dinic":
        d = cls(n=len(nodes), index={node: i for i, node in enumerate(nodes)})
        d.graph = [[] for _ in nodes]
        return d

    def add_node(self, node: Any) -> None:
        if node in self.index:
            return
        self.index[node] = self.n
        self.n += 1
        self.graph.append([])

    def add_edge(self, u: Any, v: Any, cap: int) -> tuple[int, int]:
        """加边，返回（正向边在 u 邻接表的下标, 反向边在 v 邻接表的下标）。"""
        i, j = self.index[u], self.index[v]
        forward = [j, len(self.graph[j]), cap]
        backward = [i, len(self.graph[i]), 0]
        self.graph[i].append(forward)
        self.graph[j].append(backward)
        return len(self.graph[i]) - 1, len(self.graph[j]) - 1

    def max_flow(self, s: Any, t: Any, limit: int | None = None) -> int:
        s_idx, t_idx = self.index[s], self.index[t]
        flow = 0
        while limit is None or flow < limit:
            self.level = [-1] * self.n
            self.level[s_idx] = 0
            q = deque([s_idx])
            while q:
                v = q.popleft()
                for e in self.graph[v]:
                    if e[2] > 0 and self.level[e[0]] < 0:
                        self.level[e[0]] = self.level[v] + 1
                        q.append(e[0])
            if self.level[t_idx] < 0:
                break
            self.it = [0] * self.n

            def dfs(v: int, pushed: int) -> int:
                if v == t_idx:
                    return pushed
                while self.it[v] < len(self.graph[v]):
                    e = self.graph[v][self.it[v]]
                    if e[2] > 0 and self.level[v] < self.level[e[0]]:
                        d = dfs(e[0], min(pushed, e[2]))
                        if d > 0:
                            e[2] -= d
                            self.graph[e[0]][e[1]][2] += d
                            return d
                    self.it[v] += 1
                return 0

            while limit is None or flow < limit:
                f = dfs(s_idx, limit - flow if limit is not None else 10**18)
                if f == 0:
                    break
                flow += f
        return flow

    def lock_reverse(self, u: Any, v: Any) -> None:
        """锁死边 u→v 的反向残量，禁止后续最大流把该边净流改道走。"""
        i, j = self.index[u], self.index[v]
        for e in self.graph[i]:
            if e[0] == j:
                self.graph[j][e[1]][2] = 0
                return


def assert_dag(edges: list[Edge]) -> None:
    """Kahn 拓扑校验：成环则抛 ``ValueError``。"""
    adj: dict[int, list[int]] = {}
    indeg: dict[int, int] = {}
    nodes: set[int] = set()
    for e in edges:
        nodes.add(e.fr)
        nodes.add(e.to)
        adj.setdefault(e.fr, []).append(e.to)
        indeg[e.to] = indeg.get(e.to, 0) + 1
        indeg.setdefault(e.fr, indeg.get(e.fr, 0))
    queue = deque([n for n in nodes if indeg.get(n, 0) == 0])
    seen = 0
    while queue:
        n = queue.popleft()
        seen += 1
        for m in adj.get(n, []):
            indeg[m] -= 1
            if indeg[m] == 0:
                queue.append(m)
    if seen != len(nodes):
        raise ValueError("输水网存在环，必须是有向无环图（DAG）")


def _usable_network(
    edges: list[Edge],
    supplies: list[Supply],
    compliant_reaches: set[int],
) -> tuple[list[Supply], list[Edge]]:
    """过滤掉不达标河段上的供水点与输水边（新增用水不得经过/取自不达标河段）。"""
    usable_supplies = [s for s in supplies if s.amount > 0 and s.reach_id in compliant_reaches]
    usable_edges = [
        e for e in edges
        if e.capacity > 0 and e.fr in compliant_reaches and e.to in compliant_reaches
    ]
    return usable_supplies, usable_edges


def allocate(
    edges: list[Edge],
    supplies: list[Supply],
    requests: list[Request],
    compliant_reaches: set[int],
) -> dict[int, int]:
    """顺序字典序最大分配，返回 request_id -> 可领总额度（quota）。

    前置：``supplies.amount`` 与 ``edges.capacity`` 已扣除历史回执的实际
    消耗；``requests`` 已按（priority, 创建顺序）排好序并带 ``drawn`` 下限。
    非达标河段上的供水点与输水边不进入网络；目的河段非达标则额度仅为已领。
    """
    usable_supplies, usable_edges = _usable_network(edges, supplies, compliant_reaches)
    target_reaches = {r.target_reach_id for r in requests}
    nodes: list[Any] = [SUPER_SOURCE]
    seen = {SUPER_SOURCE}

    def add(n: Any) -> None:
        if n not in seen:
            seen.add(n)
            nodes.append(n)

    for s in usable_supplies:
        add(s.reach_id)
    for e in usable_edges:
        add(e.fr)
        add(e.to)
    for t in target_reaches:
        add(t)

    dinic = _Dinic.build(nodes)
    for s in usable_supplies:
        dinic.add_edge(SUPER_SOURCE, s.reach_id, s.amount)
    for e in usable_edges:
        dinic.add_edge(e.fr, e.to, e.capacity)

    quotas: dict[int, int] = {}
    for req in requests:
        if req.target_reach_id not in compliant_reaches or req.demand <= req.drawn:
            # 非达标不允许新增供水；无新增空间时额度即已领下限
            quotas[req.id] = req.drawn
            continue
        sink = ("sink", req.id)
        dinic.add_node(sink)
        want = req.demand - req.drawn
        dinic.add_edge(req.target_reach_id, sink, want)
        got = dinic.max_flow(SUPER_SOURCE, sink, limit=want)
        # 锁死汇边反向残量：后续申请无法改道本次已取得的流量
        dinic.lock_reverse(req.target_reach_id, sink)
        quotas[req.id] = req.drawn + got
    return quotas


def plan_receipt(
    edges: list[Edge],
    supplies: list[Supply],
    requests: list[Request],
    quotas: dict[int, int],
    draw_request_id: int,
    draw_amount: int,
    compliant_reaches: set[int],
) -> tuple[list[ReceiptPath], dict[str, Any]]:
    """校验本次领取后全部剩余额度可同时兑现，并返回（本次水流方案, 核对依据）。

    ``supplies.amount`` / ``edges.capacity`` 已扣历史回执。网络汇容量 =
    各申请（quota - 已领），本次申请再单独挂一条容量为 ``draw_amount`` 的
    额外汇边；总最大流必须等于全部汇容量之和，否则抛
    :class:`InfeasibleError`。对最终净流量做 DAG 分解后，只有经过额外汇边
    的路径计入回执。
    """
    draw_req = next((r for r in requests if r.id == draw_request_id), None)
    if draw_req is None:
        raise InfeasibleError("取水申请不存在")
    if draw_amount <= 0:
        raise InfeasibleError("领取水量必须为正整数")
    if draw_req.target_reach_id not in compliant_reaches:
        raise InfeasibleError("目的河段绑定轮次当前不达标，不允许新增供水")
    if draw_req.drawn + draw_amount > quotas.get(draw_request_id, 0):
        raise InfeasibleError("领取量超过当前分配版本的可领额度")
    for r in requests:
        if quotas.get(r.id, 0) < r.drawn:
            raise InfeasibleError(f"申请 {r.id} 已领超过额度（数据异常）")
        if r.drawn < quotas.get(r.id, 0) and r.target_reach_id not in compliant_reaches:
            raise InfeasibleError("存在目的河段不达标的未领取额度，当前分配应先暂停并重新分配")

    usable_supplies, usable_edges = _usable_network(edges, supplies, compliant_reaches)
    edge_lookup = {e.id: e for e in usable_edges}

    # ---- 组网：每供水点一条独立源边；每申请一条剩余额度汇边；本次领取专用额外汇边 ----
    sink_node = {r.id: ("sink", r.id) for r in requests}
    extra_node = ("extra", draw_request_id)
    nodes: list[Any] = [SUPER_SOURCE, SUPER_SINK]
    seen = set(nodes)

    def add(n: Any) -> None:
        if n not in seen:
            seen.add(n)
            nodes.append(n)

    for s in usable_supplies:
        add(s.reach_id)
    for e in usable_edges:
        add(e.fr)
        add(e.to)
    for r in requests:
        add(r.target_reach_id)
        add(sink_node[r.id])
    add(extra_node)

    dinic = _Dinic.build(nodes)
    # (供水点 id, 河段, 源边在超源邻接表的下标, 初始容量)
    source_refs: list[tuple[int, int, int, int]] = []
    for s in usable_supplies:
        idx, _ = dinic.add_edge(SUPER_SOURCE, s.reach_id, s.amount)
        source_refs.append((s.id, s.reach_id, idx, s.amount))
    # edge_id -> (fr, to, 正向边下标)
    edge_refs: dict[int, tuple[int, int, int]] = {}
    for e in usable_edges:
        idx, _ = dinic.add_edge(e.fr, e.to, e.capacity)
        edge_refs[e.id] = (e.fr, e.to, idx)

    total_required = 0
    for r in requests:
        if r.id == draw_request_id:
            # 本次申请的待领部分全部由额外汇边承担，避免重复计容
            continue
        remaining = quotas.get(r.id, 0) - r.drawn
        if remaining > 0:
            dinic.add_edge(r.target_reach_id, sink_node[r.id], remaining)
            dinic.add_edge(sink_node[r.id], SUPER_SINK, remaining)
            total_required += remaining
    # 本次领取的额外汇边
    dinic.add_edge(draw_req.target_reach_id, extra_node, draw_amount)
    dinic.add_edge(extra_node, SUPER_SINK, draw_amount)
    total_required += draw_amount

    achieved = dinic.max_flow(SUPER_SOURCE, SUPER_SINK)
    if achieved != total_required:
        raise InfeasibleError(
            f"全部剩余额度需同时兑现 {total_required}，当前网络最多 {achieved}，拒绝本次领取"
        )

    # ---- 构造净流图（只含正净流的前向边；底层 DAG 保证无环） ----
    flow_on: dict[tuple[Any, Any], int] = {}
    pending_sources: list[tuple[int, Any, int]] = []  # (供水点, 起始河段, 净流)
    for sp_id, reach_id, idx, init_cap in source_refs:
        residual = dinic.graph[dinic.index[SUPER_SOURCE]][idx][2]
        used = init_cap - residual
        if used > 0:
            flow_on[(SUPER_SOURCE, reach_id)] = flow_on.get((SUPER_SOURCE, reach_id), 0) + used
            pending_sources.append((sp_id, reach_id, used))
    for eid, (fr, to, idx) in edge_refs.items():
        used = edge_lookup[eid].capacity - dinic.graph[dinic.index[fr]][idx][2]
        if used > 0:
            flow_on[(fr, to)] = used
    for r in requests:
        if r.id == draw_request_id:
            continue  # 本次申请的净流只挂在额外汇边上
        rem = quotas.get(r.id, 0) - r.drawn
        if rem > 0:
            flow_on[(r.target_reach_id, sink_node[r.id])] = rem
            flow_on[(sink_node[r.id], SUPER_SINK)] = rem
    flow_on[(draw_req.target_reach_id, extra_node)] = draw_amount
    flow_on[(extra_node, SUPER_SINK)] = draw_amount

    def edge_id_between(fr: Any, to: Any) -> int | None:
        for eid, (u, v, _) in edge_refs.items():
            if u == fr and v == to:
                return eid
        return None

    def outgoing(node: Any) -> list[tuple[Any, int]]:
        return [(v, f) for (u, v), f in flow_on.items() if u == node and f > 0]

    # ---- 直接从额外汇边反向回溯：每次剥一条 超源→…→额外汇边→超汇 的完整路径 ----
    aggregated: dict[tuple[int, tuple[int, ...]], int] = {}
    extra_total = 0
    while flow_on.get((draw_req.target_reach_id, extra_node), 0) > 0:
        # 反向走到超源，记录河段链
        chain: list[Any] = [extra_node, draw_req.target_reach_id]
        while chain[-1] != SUPER_SOURCE:
            cur = chain[-1]
            predecessors = [(u, f) for (u, v), f in flow_on.items() if v == cur and f > 0]
            if not predecessors:
                raise InfeasibleError("流量分解失败（净流不守恒）")
            chain.append(predecessors[0][0])
        chain.reverse()  # SUPER_SOURCE -> ... -> target -> extra_node

        # 正向收集该链各边的可剥离量
        caps: list[int] = []
        for u, v in zip(chain, chain[1:]):
            caps.append(flow_on[(u, v)])
        volume = min(caps)
        # 收尾边 extra_node -> SUPER_SINK 也须有等量净流
        volume = min(volume, flow_on[(extra_node, SUPER_SINK)])
        if volume <= 0:
            raise InfeasibleError("流量分解失败（额外汇边净流为零）")

        # 源段归属到具体供水点：该源段净流由若干供水点独立源边汇成，
        # 取一个尚有净流的供水点（其源边初始水量即为记账依据）
        first_reach = chain[1]
        sp_id = None
        for cand, reach_id, _idx, init_cap in source_refs:
            if reach_id != first_reach:
                continue
            # 该供水点在本次净流中仍可用：用 pending_sources 的剩余量判断
            residual_left = next(
                (v for (sp, r, v) in pending_sources if sp == cand and r == reach_id), 0
            )
            if residual_left > 0:
                sp_id = cand
                break
        if sp_id is None:
            raise InfeasibleError("流量分解失败（供水点净流已耗尽）")
        volume = min(volume, next(
            v for (sp, r, v) in pending_sources if sp == sp_id and r == first_reach
        ))

        path_edges = [
            eid for (u, v) in zip(chain, chain[1:])
            if (eid := edge_id_between(u, v)) is not None
        ]
        # 扣减净流
        for u, v in zip(chain, chain[1:]):
            flow_on[(u, v)] -= volume
        flow_on[(extra_node, SUPER_SINK)] -= volume
        for i, (sp, r, v) in enumerate(pending_sources):
            if sp == sp_id and r == first_reach:
                pending_sources[i] = (sp, r, v - volume)
                break

        key = (sp_id, tuple(path_edges))
        aggregated[key] = aggregated.get(key, 0) + volume
        extra_total += volume

    if extra_total != draw_amount:
        raise InfeasibleError(
            f"回执分解出的本次水量 {extra_total} 与领取量 {draw_amount} 不一致"
        )
    # 守恒自检：剥掉本次路径后，剩余净流在每个河段节点仍须收支平衡
    balance: dict[Any, int] = {}
    for (u, v), f in flow_on.items():
        balance[u] = balance.get(u, 0) + f
        balance[v] = balance.get(v, 0) - f
    for node, net in balance.items():
        if node in (SUPER_SOURCE, SUPER_SINK):
            continue
        if net != 0:
            raise InfeasibleError(f"流量分解失败（节点 {node} 净流不平衡 {net}）")
    paths = [
        ReceiptPath(supply_point_id=sp, edge_ids=list(eids), volume=v)
        for (sp, eids), v in sorted(aggregated.items(), key=lambda kv: (kv[0][0], kv[0][1]))
    ]
    basis = {
        "draw_amount": draw_amount,
        "total_required_capacity": total_required,
        "max_flow_achieved": achieved,
        "decomposed_volume": extra_total,
        "path_count": len(paths),
        "supply_points_used": sorted({p.supply_point_id for p in paths}),
    }
    return paths, basis
