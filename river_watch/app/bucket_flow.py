"""装桶批次流动的纯函数引擎（不写库）。

背景
====
一个仓配计划内，桶在仓库之间流转：装桶入库（某批次进入某仓，桶数固定）、
仓间调拨（起仓 → 讫仓，桶数固定）、安置点签收（某仓发出，桶数固定）。
同仓同规格密封桶不按批次分垛，账上只记桶数，因此一次调拨/签收里有多少
桶属于某个装桶批次，事后通常不能唯一确定。召回要求给出"某仓当前可能
含有该批多少桶""某张签收单可能含有该批多少桶"的区间。

时间线
======
全部**已受理**的记账（入库、调拨、签收）按服务受理顺序组成时间线
``0..E``（``0`` 表示第一笔之前，``i`` 表示第 ``i`` 笔之后）。盘点锚定在
某笔记账之后，给出当时相关各仓的完整批次桶数；盘点可以晚于后续记账才
录入，但约束落在它锚定的那一层，而不是录入时刻。

单批次模型（本服务的判定口径）
==============================
对单个装桶批次 B，构造时间展开的整数流网络：

- ``in(w,i) / out(w,i)``：第 ``i`` 层仓库 ``w`` 的库存；库存弧
  ``in→out`` 容量 ``[0, S(w,i)]``，``S`` 为该仓该层的**总账库存**
  （全部批次合计，由入库/调拨/签收直接决定）。因此任何批次在任一仓的
  库存都不会超过该仓实际总量。
- 入库：源点在入库那一层向该仓注入该批全部桶数（上下界相等）。
- 调拨 / 签收（第 ``i`` 笔）：拆出专用移动节点 ``move_in[i]→move_out[i]``，
  本批在这笔中的份额就是这条弧的流量，容量 ``[0, 桶数]``；
  调拨把 ``move_out[i]`` 接到讫仓库存，签收把 ``move_out[i]`` 接到汇点。
- 库存层间保持、最终库存回流源点，闭合为循环流。

整数单位流只有一条前向路径：同一桶在分流中只能去往一处；各仓库存之和
恒为"入库总量 − 已签收量"，汇合后同一桶只按库存计一次。

盘点把某仓某层的每批库存钉死为精确值（未列出的批次在该层为 0）。

取值范围
========
目标是某条弧的流量（当前库存弧或某次签收的份额弧）。可行取值构成整数
区间：对目标弧做"≤X"（求最小）与"≥X"（求最大）的可行性二分，每次用
带上下界的可行循环流判定（Dinic，纯标准库）。得到的是**覆盖所有实际
分桶方式**的区间：任一与该批相容的实际分桶，投影到本批即是一个满足
全部约束的单批流，因此其取值必落在区间内。区间可能略宽（保守），
但不会漏掉任何可能含该批的仓库或签收单。

兼容性
======
一份盘点被采纳，当且仅当：它所覆盖各仓的批次桶数合计等于该层总账库存，
且计划内**每个**批次都能与本盘点及全部既有盘点相容（各自存在可行单批
流）。任一条件不满足即视为"不存在相容分桶方式"，拒收盘点。
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

INF = 10 ** 9


class InfeasibleError(Exception):
    """不存在与全部既有事实相容的分桶方式。"""


# --------------------------------------------------------------------- Dinic
class _Dinic:
    def __init__(self, n: int):
        self.n = n
        self.g: list[list[list[int]]] = [[] for _ in range(n)]

    def add_edge(self, u: int, v: int, cap: int) -> None:
        self.g[u].append([v, cap, len(self.g[v])])
        self.g[v].append([u, 0, len(self.g[u]) - 1])

    def _bfs(self, s: int, t: int) -> bool:
        self.level = [-1] * self.n
        self.level[s] = 0
        q = deque([s])
        while q:
            u = q.popleft()
            for v, cap, _rev in self.g[u]:
                if cap > 0 and self.level[v] < 0:
                    self.level[v] = self.level[u] + 1
                    q.append(v)
        return self.level[t] >= 0

    def _dfs(self, u: int, t: int, pushed: int) -> int:
        if u == t:
            return pushed
        while self.it[u] < len(self.g[u]):
            e = self.g[u][self.it[u]]
            v, cap, _rev = e
            if cap > 0 and self.level[v] == self.level[u] + 1:
                got = self._dfs(v, t, min(pushed, cap))
                if got > 0:
                    e[1] -= got
                    self.g[v][e[2]][1] += got
                    return got
            self.it[u] += 1
        return 0

    def max_flow(self, s: int, t: int, limit: int = INF) -> int:
        flow = 0
        while flow < limit and self._bfs(s, t):
            self.it = [0] * self.n
            while flow < limit:
                got = self._dfs(s, t, limit - flow)
                if got == 0:
                    break
                flow += got
        return flow


def circulation_feasible(n: int, edges: list[tuple[int, int, int, int]]) -> bool:
    """带上下界的可行循环流。``edges`` 为 (u, v, lower, upper)。

    先把每条边的下界当作已流，再在残量网络上找超源→超汇的最大流；满流即
    存在可行循环。
    """
    ss, tt = n, n + 1
    din = _Dinic(n + 2)
    balance = [0] * n
    for u, v, lo, hi in edges:
        if lo < 0 or hi < lo:
            return False
        balance[u] -= lo
        balance[v] += lo
        din.add_edge(u, v, hi - lo)
    need = 0
    for v in range(n):
        if balance[v] > 0:          # 需净流出：超源供流
            din.add_edge(ss, v, balance[v])
            need += balance[v]
        elif balance[v] < 0:        # 需净流入：向超汇排流
            din.add_edge(v, tt, -balance[v])
    return din.max_flow(ss, tt) == need


# --------------------------------------------------------------------- 数据描述
@dataclass
class Booking:
    """一笔记账。``kind`` ∈ {intake, transfer, delivery}。"""

    kind: str
    ledger_id: int
    batch_id: int | None = None
    warehouse_id: int | None = None
    to_warehouse_id: int | None = None
    buckets: int = 0


@dataclass
class Count:
    """一次盘点：锚定在某笔记账之后（``anchor_ledger_id``）。

    ``values``：{(warehouse_id, batch_id): buckets}，只含**非零**项；
    盘点覆盖的仓集合由 ``warehouses`` 明确给出，未列出的批次视为 0。
    """

    anchor_ledger_id: int
    warehouses: set[int]
    values: dict[tuple[int, int], int] = field(default_factory=dict)


# --------------------------------------------------------------------- 总账
def total_stock_timeline(
    bookings: list[Booking],
) -> tuple[list[dict[int, int]], dict[int, int]]:
    """返回逐层（0..E）各仓总账库存与 ledger_id→层号 的映射。"""
    warehouses: set[int] = set()
    for b in bookings:
        if b.warehouse_id is not None:
            warehouses.add(b.warehouse_id)
        if b.to_warehouse_id is not None:
            warehouses.add(b.to_warehouse_id)
    state: dict[int, int] = {w: 0 for w in warehouses}
    layers: list[dict[int, int]] = [dict(state)]
    ledger_index: dict[int, int] = {}
    for i, b in enumerate(bookings, start=1):
        ledger_index[b.ledger_id] = i
        if b.kind == "intake":
            state[b.warehouse_id] = state.get(b.warehouse_id, 0) + b.buckets
        elif b.kind == "transfer":
            state[b.warehouse_id] = state.get(b.warehouse_id, 0) - b.buckets
            state[b.to_warehouse_id] = state.get(b.to_warehouse_id, 0) + b.buckets
        elif b.kind == "delivery":
            state[b.warehouse_id] = state.get(b.warehouse_id, 0) - b.buckets
        else:  # pragma: no cover
            raise ValueError(f"未知记账类型 {b.kind}")
        if any(v < 0 for v in state.values()):
            raise InfeasibleError("记账导致某仓总账库存为负")
        layers.append(dict(state))
    return layers, ledger_index


def batch_total(bookings: list[Booking], batch_id: int) -> int:
    return sum(b.buckets for b in bookings
               if b.kind == "intake" and b.batch_id == batch_id)


def warehouse_ids(bookings: list[Booking]) -> set[int]:
    out: set[int] = set()
    for b in bookings:
        if b.warehouse_id is not None:
            out.add(b.warehouse_id)
        if b.to_warehouse_id is not None:
            out.add(b.to_warehouse_id)
    return out


def count_total_consistency(
    bookings: list[Booking], counts: list[Count]
) -> bool:
    """每份盘点覆盖各仓的桶数合计，须等于该层总账库存。"""
    try:
        layers, ledger_index = total_stock_timeline(bookings)
    except InfeasibleError:
        return False
    for c in counts:
        if c.anchor_ledger_id not in ledger_index:
            return False
        layer = ledger_index[c.anchor_ledger_id]
        totals: dict[int, int] = {}
        for (w, _bid), v in c.values.items():
            totals[w] = totals.get(w, 0) + v
        for w in c.warehouses:
            if totals.get(w, 0) != layers[layer].get(w, 0):
                return False
    return True


# --------------------------------------------------------------------- 单批次网络
class _BatchModel:
    def __init__(
        self,
        bookings: list[Booking],
        layers: list[dict[int, int]],
        layer_of_ledger: dict[int, int],
        all_warehouses: set[int],
        batch_id: int,
        counts: list[Count],
    ):
        self.bookings = bookings
        self.layers = layers
        self.layer_of_ledger = layer_of_ledger
        self.all_warehouses = sorted(all_warehouses)
        self.batch_id = batch_id
        self.total = batch_total(bookings, batch_id)
        self.E = len(bookings)
        self.warehouses = list(self.all_warehouses)
        self.w_index = {w: i for i, w in enumerate(self.warehouses)}
        self.nw = len(self.warehouses)
        self.node_count = (self.E + 1) * self.nw * 2
        self._pins, self._pins_ok = self._collect_pins(counts)
        self._launched = False

    # -- 盘点：转成 (w, layer) 的精确值 --------------------------------
    def _collect_pins(self, counts: list[Count]) -> tuple[dict[tuple[int, int], int], bool]:
        pins: dict[tuple[int, int], int] = {}
        ok = True
        for c in counts:
            if c.anchor_ledger_id not in self.layer_of_ledger:
                ok = False
                continue
            layer = self.layer_of_ledger[c.anchor_ledger_id]
            given = {(w, bid): v for (w, bid), v in c.values.items()}
            for w in c.warehouses:
                for bid in self._batches_existing_at(layer):
                    val = given.get((w, bid), 0)
                    if bid != self.batch_id:
                        continue
                    key = (w, layer)
                    if key in pins and pins[key] != val:
                        ok = False
                    pins[key] = val
        return pins, ok

    def _batches_existing_at(self, layer: int) -> list[int]:
        out = set()
        for i, b in enumerate(self.bookings, start=1):
            if i > layer:
                break
            if b.kind == "intake":
                out.add(b.batch_id)
        return sorted(out)

    # -- 节点布局 -------------------------------------------------------
    def _layout(self) -> None:
        if self._launched:
            return
        nxt = self.node_count
        self.move_in: dict[int, int] = {}
        self.move_out: dict[int, int] = {}
        for i, b in enumerate(self.bookings, start=1):
            if b.kind in ("transfer", "delivery"):
                self.move_in[i] = nxt
                self.move_out[i] = nxt + 1
                nxt += 2
        self.SRC = nxt
        self.SINK = nxt + 1
        self.n = nxt + 2
        self._launched = True

    def nin(self, w: int, layer: int) -> int:
        return (layer * self.nw + self.w_index[w]) * 2

    def nout(self, w: int, layer: int) -> int:
        return self.nin(w, layer) + 1

    def inv_cap(self, w: int, layer: int) -> int:
        return min(self.layers[layer].get(w, 0), self.total)

    def target_arc(self, target: dict) -> tuple[int, int, int]:
        self._layout()
        if target["kind"] == "stock":
            w = target["warehouse_id"]
            if w not in self.w_index:
                return self.SINK, self.SINK, 0
            return self.nin(w, self.E), self.nout(w, self.E), self.inv_cap(w, self.E)
        if target["kind"] == "delivery":
            i = target["index"]
            return self.move_in[i], self.move_out[i], self.bookings[i - 1].buckets
        raise ValueError("未知目标类型")

    def base_edges(self) -> list[list[int]]:
        self._layout()
        E = self.E
        edges: list[list[int]] = []
        # 库存弧（叠加盘点精确值）
        for layer in range(E + 1):
            for w in self.warehouses:
                lo, hi = 0, self.inv_cap(w, layer)
                if (w, layer) in self._pins:
                    v = self._pins[(w, layer)]
                    lo, hi = max(lo, v), min(hi, v)
                edges.append([self.nin(w, layer), self.nout(w, layer), lo, hi])
        # 层间保持
        for layer in range(1, E + 1):
            for w in self.warehouses:
                edges.append([self.nout(w, layer - 1), self.nin(w, layer), 0, INF])
        # 记账事件
        for i, b in enumerate(self.bookings, start=1):
            if b.kind in ("transfer", "delivery"):
                mi, mo = self.move_in[i], self.move_out[i]
                edges.append([self.nout(b.warehouse_id, i - 1), mi, 0, b.buckets])
                edges.append([mi, mo, 0, b.buckets])
                if b.kind == "transfer":
                    edges.append([mo, self.nin(b.to_warehouse_id, i), 0, b.buckets])
                else:
                    edges.append([mo, self.SINK, 0, b.buckets])
            elif b.kind == "intake" and b.batch_id == self.batch_id:
                edges.append([self.SRC, self.nin(b.warehouse_id, i),
                              b.buckets, b.buckets])
        # 最终库存回流源点，闭合循环
        for w in self.warehouses:
            edges.append([self.nout(w, E), self.SRC, 0, INF])
        edges.append([self.SINK, self.SRC, 0, INF])
        if not self._pins_ok:
            edges.append([self.SINK, self.SINK, 1, 0])
        return edges

    def feasible(self, target: dict, lo: int, hi: int) -> bool:
        edges = self.base_edges()
        u, v, _cap = self.target_arc(target)
        for e in edges:
            if e[0] == u and e[1] == v:
                e[2] = max(e[2], lo)
                e[3] = min(e[3], hi)
                break
        else:
            edges.append([u, v, lo, hi])
        return circulation_feasible(self.n, [tuple(e) for e in edges])


def _bounds(model: _BatchModel, target: dict) -> tuple[int, int] | None:
    _u, _v, upper = model.target_arc(target)
    if not model.feasible(target, 0, upper):
        return None
    # 最大：谓词 feasible(≥X) 单调
    lo, hi, best = 0, upper, 0
    while lo <= hi:
        mid = (lo + hi) // 2
        if model.feasible(target, mid, upper):
            best, lo = mid, mid + 1
        else:
            hi = mid - 1
    max_v = best
    # 最小：谓词 feasible(≤X) 单调
    lo, hi, best = 0, upper, upper
    while lo <= hi:
        mid = (lo + hi) // 2
        if model.feasible(target, 0, mid):
            best, hi = mid, mid - 1
        else:
            lo = mid + 1
    return best, max_v


# --------------------------------------------------------------------- 公共入口
class Engine:
    """针对一个计划快照的复用计算器（时间线只算一次）。"""

    def __init__(self, bookings: list[Booking], counts: list[Count]):
        self.bookings = bookings
        self.counts = counts
        self.layers, self.layer_of_ledger = total_stock_timeline(bookings)
        self.warehouses = warehouse_ids(bookings)
        self.counts_ok = count_total_consistency(bookings, counts)

    def final_stock(self) -> dict[int, int]:
        return dict(self.layers[-1]) if self.layers else {}

    def bounds(self, batch_id: int, target: dict) -> tuple[int, int] | None:
        if not self.counts_ok:
            return None
        warehouses = set(self.warehouses)
        if target.get("kind") == "stock" and target["warehouse_id"] not in warehouses:
            return (0, 0)
        model = _BatchModel(self.bookings, self.layers, self.layer_of_ledger,
                            warehouses, batch_id, self.counts)
        if model.total <= 0:
            return None
        try:
            return _bounds(model, target)
        except InfeasibleError:
            return None

    def feasible(self, batch_ids: list[int]) -> bool:
        if not self.counts_ok:
            return False
        for bid in batch_ids:
            model = _BatchModel(self.bookings, self.layers, self.layer_of_ledger,
                                self.warehouses, bid, self.counts)
            if not model._pins_ok or model.total <= 0:
                return False
            target = {"kind": "stock", "warehouse_id": next(iter(self.warehouses))}
            try:
                if not model.feasible(target, 0, model.target_arc(target)[2]):
                    return False
            except InfeasibleError:
                return False
        return True


def compute_bounds(
    bookings: list[Booking],
    counts: list[Count],
    batch_id: int,
    target: dict,
) -> tuple[int, int] | None:
    """某批在目标弧上的（最小, 最大）桶数；整体不可行返回 None。"""
    try:
        engine = Engine(bookings, counts)
    except InfeasibleError:
        return None
    try:
        return engine.bounds(batch_id, target)
    except InfeasibleError:
        return None


def plan_is_feasible(
    bookings: list[Booking], counts: list[Count], batch_ids: list[int]
) -> bool:
    """盘点与全部记账、盘点相容（各批均可，且盘点总量与总账一致）。"""
    try:
        return Engine(bookings, counts).feasible(batch_ids)
    except InfeasibleError:
        return False
