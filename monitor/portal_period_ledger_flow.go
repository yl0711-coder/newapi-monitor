package monitor

import (
	"fmt"
	"math"
)

// Splitting an issued month's token amounts into its days: a table with fixed
// day totals (rows) and fixed token totals (columns), where a token without
// usage on a day must stay 0. Solved as a minimum-cost flow that keeps every
// cell near its exact share.

type flowEdge struct {
	to, rev   int
	cap, cost int64
}

type flowGraph struct{ adj [][]flowEdge }

func (g *flowGraph) add(from, to int, cap, cost int64) {
	g.adj[from] = append(g.adj[from], flowEdge{to, len(g.adj[to]), cap, cost})
	g.adj[to] = append(g.adj[to], flowEdge{from, len(g.adj[from]) - 1, 0, -cost})
}

// minCostFlow sends up to need units from s to t; it returns the units sent.
func (g *flowGraph) minCostFlow(s, t int, need int64) int64 {
	n := len(g.adj)
	var sent int64
	for sent < need {
		dist := make([]int64, n)
		inQueue := make([]bool, n)
		prevNode, prevEdge := make([]int, n), make([]int, n)
		for i := range dist {
			dist[i] = math.MaxInt64
		}
		dist[s] = 0
		queue := []int{s}
		for len(queue) > 0 {
			u := queue[0]
			queue = queue[1:]
			inQueue[u] = false
			for i, e := range g.adj[u] {
				if e.cap > 0 && dist[u]+e.cost < dist[e.to] {
					dist[e.to], prevNode[e.to], prevEdge[e.to] = dist[u]+e.cost, u, i
					if !inQueue[e.to] {
						inQueue[e.to] = true
						queue = append(queue, e.to)
					}
				}
			}
		}
		if dist[t] == math.MaxInt64 {
			return sent
		}
		push := need - sent
		for v := t; v != s; v = prevNode[v] {
			push = min(push, g.adj[prevNode[v]][prevEdge[v]].cap)
		}
		for v := t; v != s; v = prevNode[v] {
			e := &g.adj[prevNode[v]][prevEdge[v]]
			e.cap -= push
			g.adj[v][e.rev].cap += push
		}
		sent += push
	}
	return sent
}

// ledgerChainSpec is one amount of an issued month to split into days.
type ledgerChainSpec struct {
	exact  [][]int64 // per day and token, quota (0: token not used that day)
	cols   []int64   // issued cents per token
	lo, hi []int64   // allowed running total after each day, cents
	target []int64   // exact running total after each day, quota
}

// convex adds unit arcs from u to v whose costs keep the flow near target
// (cents, as a float): the k-th unit costs its distance gain.
func (g *flowGraph) convex(u, v int, low, width int64, target float64) {
	for k := int64(1); k <= width; k++ {
		gain := math.Abs(float64(low+k)-target) - math.Abs(float64(low+k-1)-target)
		g.add(u, v, 1, int64(math.Round(gain*1000)))
	}
}

// ledgerChain splits an issued month's amount into days: x[d][i] >= 0, 0
// where the token was not used, the token totals exact, each day's running
// total inside [lo, hi] and, as far as possible, every running total (of the
// day and of each token) near its exact value.
//
// Network: each token's amount runs along a chain of days and leaves to a day
// it was used on; the days form a second chain that carries the running
// total. Flow on a chain arc is a running total (or what is left of one), so
// convex costs on chain arcs keep running totals near their targets.
func ledgerChain(c ledgerChainSpec, dayCost bool) ([][]int64, error) {
	nd, nt := len(c.lo), len(c.cols)
	node := func(i, d int) int { return i*nd + d }
	dayIn := func(d int) int { return nt*nd + d }        // the day's amount
	dayNode := func(d int) int { return nt*nd + nd + d } // running total
	n := nt*nd + 2*nd
	ss, tt := n, n+1
	g := &flowGraph{adj: make([][]flowEdge, n+2)}
	supply := make([]int64, n)
	bound := func(u, v int, low int64) { supply[u] -= low; supply[v] += low }
	type cell struct {
		d, i, from int
		edges      []int
		low        int64
	}
	var cells []cell
	// near adds the arcs u -> v for an amount best near target (cents).
	near := func(u, v int, target float64) ([]int, int64) {
		first := len(g.adj[u])
		low := int64(0)
		if dayCost {
			low = max(0, int64(math.Floor(target))-2)
			bound(u, v, low)
			g.convex(u, v, low, 5, target)
			g.add(u, v, math.MaxInt32, 1_000_000)
		} else {
			g.add(u, v, math.MaxInt32, 0)
		}
		edges := make([]int, 0, len(g.adj[u])-first)
		for e := first; e < len(g.adj[u]); e++ {
			edges = append(edges, e)
		}
		return edges, low
	}
	var total int64
	rowExact := make([]int64, nd)
	for i := range nt {
		total += c.cols[i]
		var all, cum int64
		for d := range nd {
			all += c.exact[d][i]
		}
		scale := func(q int64) float64 { // quota -> cents of the issued column
			if all == 0 {
				return 0
			}
			return float64(c.cols[i]) * float64(q) / float64(all)
		}
		supply[node(i, 0)] += c.cols[i]
		for d := range nd {
			cum += c.exact[d][i]
			rowExact[d] += c.exact[d][i]
			if c.exact[d][i] != 0 {
				edges, low := near(node(i, d), dayIn(d), scale(c.exact[d][i]))
				cells = append(cells, cell{d, i, node(i, d), edges, low})
			}
			if d == nd-1 {
				continue
			}
			left := float64(c.cols[i]) - scale(cum) // what is left after day d
			low := max(0, int64(math.Floor(left))-2)
			bound(node(i, d), node(i, d+1), low)
			g.convex(node(i, d), node(i, d+1), low, 5, left)
			g.add(node(i, d), node(i, d+1), math.MaxInt32, 1_000_000)
		}
	}
	if c.lo[nd-1] != total || c.hi[nd-1] != total {
		return nil, errSimpleReview(fmt.Sprintf("month total %d..%d differs from its tokens %d", c.lo[nd-1], c.hi[nd-1], total))
	}
	for d := range nd {
		near(dayIn(d), dayNode(d), float64(rowExact[d])/float64(simpleCent))
		if d == nd-1 {
			continue
		}
		if c.lo[d] > c.hi[d] {
			return nil, errSimpleReview("empty day window")
		}
		bound(dayNode(d), dayNode(d+1), c.lo[d])
		g.convex(dayNode(d), dayNode(d+1), c.lo[d], c.hi[d]-c.lo[d], float64(c.target[d])/float64(simpleCent))
	}
	supply[dayNode(nd-1)] -= total
	var need int64
	for v, b := range supply {
		if b > 0 {
			g.add(ss, v, b, 0)
			need += b
		} else if b < 0 {
			g.add(v, tt, -b, 0)
		}
	}
	if g.minCostFlow(ss, tt, need) != need {
		return nil, errSimpleReview("token amounts cannot be split into days")
	}
	x := make([][]int64, nd)
	for d := range x {
		x[d] = make([]int64, nt)
	}
	for _, e := range cells {
		x[e.d][e.i] = e.low
		for _, k := range e.edges {
			edge := g.adj[e.from][k]
			x[e.d][e.i] += g.adj[edge.to][edge.rev].cap
		}
	}
	return x, nil
}

// ledgerChainOf prepares one amount of an account: per-token exact values,
// issued token cents and the exact running total.
func ledgerChainOf(a ledgerAccount, pick func(ledgerRawDay) map[int64]int64, issued map[int64]int64) ([]int64, ledgerChainSpec) {
	ids := ledgerColumns(a.days, pick, issued)
	c := ledgerChainSpec{cols: make([]int64, len(ids)), exact: make([][]int64, len(a.days)), target: make([]int64, len(a.days))}
	for i, id := range ids {
		c.cols[i] = issued[id]
	}
	var cum int64
	for d, day := range a.days {
		c.exact[d] = make([]int64, len(ids))
		for i, id := range ids {
			c.exact[d][i] = pick(day)[id]
			cum += c.exact[d][i]
		}
		c.target[d] = cum
	}
	return ids, c
}

// ledgerChainSolve widens the day windows step by step (window(d, step) is
// the allowed running total, step 1 to 5) until the split exists.
// cumDev weighs a running total, for ledgerPolish.
func ledgerChainSolve(a ledgerAccount, what string, ids []int64, c ledgerChainSpec, window func(d int, tol int64) (int64, int64), cumDev func(d int, cum int64) int64) ([]map[int64]int64, []int64, error) {
	n := len(a.days)
	var err error
	for tol := int64(1); tol <= 5; tol++ {
		c.lo, c.hi = make([]int64, n), make([]int64, n)
		for d := range n {
			c.lo[d], c.hi[d] = window(d, tol)
		}
		var x [][]int64
		if x, err = ledgerChain(c, true); err != nil {
			if x, err = ledgerChain(c, false); err != nil {
				continue
			}
		}
		ledgerPolish(a, c, x, cumDev)
		out, rows := make([]map[int64]int64, n), make([]int64, n)
		for d := range n {
			out[d] = map[int64]int64{}
			for i, id := range ids {
				if x[d][i] != 0 {
					out[d][id] = x[d][i]
				}
				rows[d] += x[d][i]
			}
		}
		return out, rows, nil
	}
	return nil, nil, errSimpleReview(fmt.Sprintf("%s account %d %s: %v", a.month, a.uid, what, err))
}

// centRange is the cents within tol cents of q.
func centRange(q, tol int64) (int64, int64) {
	return -floorDiv(-(q - tol*simpleCent), simpleCent), floorDiv(q+tol*simpleCent, simpleCent)
}

// ledgerPen weighs a deviation (quota): beyond a cent it costs far more.
func ledgerPen(dev int64) int64 {
	dev = simpleAbs(dev)
	return dev + 1000*max(0, dev-simpleCent)
}

// ledgerPolish improves a split one cent at a time. The flow keeps running
// totals near their targets; what customers see are the day, week and month
// bills, so cents move between the days a token was used on while that brings
// the day and week amounts (of each token and of the account) nearer to
// exact. cumDev weighs the running total after day d (balances). Token totals,
// unused cells and the running-total windows do not change.
func ledgerPolish(a ledgerAccount, c ledgerChainSpec, x [][]int64, cumDev func(d int, cum int64) int64) {
	nd, nt := len(x), len(c.cols)
	week, nw := make([]int, nd), 0
	for d := range nd {
		if a.weekStart(d) && d > 0 {
			nw++
		}
		week[d] = nw
	}
	nw++
	tw, twe := make([][]int64, nt), make([][]int64, nt) // per token and week: cents, exact quota
	for i := range nt {
		tw[i], twe[i] = make([]int64, nw), make([]int64, nw)
	}
	rd, rde, cum := make([]int64, nd), make([]int64, nd), make([]int64, nd)
	rw, rwe := make([]int64, nw), make([]int64, nw)
	for d := range nd {
		for i := range nt {
			tw[i][week[d]] += x[d][i]
			twe[i][week[d]] += c.exact[d][i]
			rd[d] += x[d][i]
			rde[d] += c.exact[d][i]
		}
		rw[week[d]] += rd[d]
		rwe[week[d]] += rde[d]
		cum[d] = rd[d]
		if d > 0 {
			cum[d] += cum[d-1]
		}
	}
	// step is the change of cost when v cents (target t quota) become v+s.
	step := func(v, t, s int64) int64 { return ledgerPen((v+s)*simpleCent-t) - ledgerPen(v*simpleCent-t) }
	gain := func(i, d1, d2 int) (int64, bool) {
		delta := step(x[d1][i], c.exact[d1][i], -1) + step(x[d2][i], c.exact[d2][i], 1) +
			step(rd[d1], rde[d1], -1) + step(rd[d2], rde[d2], 1)
		if w1, w2 := week[d1], week[d2]; w1 != w2 {
			delta += step(tw[i][w1], twe[i][w1], -1) + step(tw[i][w2], twe[i][w2], 1) +
				step(rw[w1], rwe[w1], -1) + step(rw[w2], rwe[w2], 1)
		}
		lo, hi, s := d1, d2, int64(-1) // moving a cent later lowers the running totals between
		if d2 < d1 {
			lo, hi, s = d2, d1, 1
		}
		for d := lo; d < hi; d++ {
			if cum[d]+s < c.lo[d] || cum[d]+s > c.hi[d] {
				return 0, false
			}
			delta += cumDev(d, cum[d]+s) - cumDev(d, cum[d])
		}
		return delta, true
	}
	apply := func(i, d1, d2 int) {
		x[d1][i]--
		x[d2][i]++
		rd[d1]--
		rd[d2]++
		tw[i][week[d1]]--
		tw[i][week[d2]]++
		rw[week[d1]]--
		rw[week[d2]]++
		for d := min(d1, d2); d < max(d1, d2); d++ {
			if d1 < d2 {
				cum[d]--
			} else {
				cum[d]++
			}
		}
	}
	// swap moves a cent of token i from d1 to d2 and one of token j back:
	// the days' totals, and so the balances, stay as they are.
	swap := func(i, j, d1, d2 int) int64 {
		delta := step(x[d1][i], c.exact[d1][i], -1) + step(x[d2][i], c.exact[d2][i], 1) +
			step(x[d2][j], c.exact[d2][j], -1) + step(x[d1][j], c.exact[d1][j], 1)
		if w1, w2 := week[d1], week[d2]; w1 != w2 {
			delta += step(tw[i][w1], twe[i][w1], -1) + step(tw[i][w2], twe[i][w2], 1) +
				step(tw[j][w2], twe[j][w2], -1) + step(tw[j][w1], twe[j][w1], 1)
		}
		return delta
	}
	for pass := 0; pass < 200; pass++ {
		improved := false
		for i := range nt {
			for d1 := range nd {
				for d2 := 0; d2 < nd && x[d1][i] > 0; d2++ {
					if d2 == d1 || c.exact[d2][i] == 0 {
						continue
					}
					if delta, ok := gain(i, d1, d2); ok && delta < 0 {
						apply(i, d1, d2)
						improved = true
					}
				}
			}
		}
		// Swaps only for a token with an amount beyond a cent: they cost
		// tokens squared.
		for i := range nt {
			if !ledgerPolishWide(x, c.exact, tw, twe, i) {
				continue
			}
			for j := range nt {
				for d1 := 0; d1 < nd && j != i; d1++ {
					for d2 := 0; d2 < nd && x[d1][i] > 0; d2++ {
						if d2 == d1 || c.exact[d2][i] == 0 || c.exact[d1][j] == 0 || x[d2][j] == 0 {
							continue
						}
						if swap(i, j, d1, d2) < 0 {
							apply(i, d1, d2)
							apply(j, d2, d1)
							improved = true
						}
					}
				}
			}
		}
		if !improved {
			return
		}
	}
}

// ledgerPolishWide reports whether token i has a day or week beyond a cent.
func ledgerPolishWide(x, exact, tw, twe [][]int64, i int) bool {
	for d := range x {
		if simpleAbs(x[d][i]*simpleCent-exact[d][i]) > simpleCent {
			return true
		}
	}
	for w := range tw[i] {
		if simpleAbs(tw[i][w]*simpleCent-twe[i][w]) > simpleCent {
			return true
		}
	}
	return false
}
