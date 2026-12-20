package adb_homework_4;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Homework 4, Task 4 (Yeabsira): the waiting graph.
 *
 * <p>Node i is transaction i (writers 0 .. n-1, the reader is node n). An edge a -> b means
 * "a is waiting for a lock that b holds in a conflicting mode". Edges are one-directional.
 *
 * <p>The detector does not keep this graph up to date on every lock operation. It builds a fresh
 * snapshot from the lock table each time it checks ({@link DeadlockDetectionTable#snapshot()}).
 * An edge therefore exists exactly as long as the wait and the lock it describes, and there is no
 * separate "remove edge" step that could be forgotten on commit, abort or release.
 *
 * <p>The graph has at most numTasks + 1 nodes, so both searches are O(V + E) on a handful of nodes.
 */
final class WaitForGraph {
	private final int[][] out;
	private final int[] outSize;
	private int edges;

	WaitForGraph(final int nodes) {
		this.out = new int[nodes][2];
		this.outSize = new int[nodes];
	}

	int nodes() {
		return out.length;
	}

	int edges() {
		return edges;
	}

	/** Adds a -> b once. Self-loops are ignored (a transaction never waits for itself). */
	void addEdge(final int from, final int to) {
		if (from == to) {
			return;
		}
		for (int i = 0; i < outSize[from]; i++) {
			if (out[from][i] == to) {
				return;
			}
		}
		if (outSize[from] == out[from].length) {
			out[from] = Arrays.copyOf(out[from], out[from].length * 2);
		}
		out[from][outSize[from]++] = to;
		edges++;
	}

	boolean hasEdge(final int from, final int to) {
		for (int i = 0; i < outSize[from]; i++) {
			if (out[from][i] == to) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Used when a transaction is about to wait. Any new cycle must contain the edge that was just
	 * added, so it is enough to search from the waiting transaction for a path back to itself.
	 *
	 * @return the cycle as [start, n1, n2, ...] (the edge back to start is implied), or null
	 */
	List<Integer> findCycleThrough(final int start) {
		final int n = out.length;
		final boolean[] visited = new boolean[n];
		final int[] stack = new int[n];
		final int[] nextEdge = new int[n];
		int top = 0;
		stack[0] = start;
		visited[start] = true;
		while (top >= 0) {
			final int node = stack[top];
			if (nextEdge[top] == outSize[node]) {
				top--; // all successors explored
				continue;
			}
			final int succ = out[node][nextEdge[top]++];
			if (succ == start) {
				final List<Integer> cycle = new ArrayList<>(top + 1);
				for (int i = 0; i <= top; i++) {
					cycle.add(stack[i]);
				}
				return cycle;
			}
			if (!visited[succ]) {
				visited[succ] = true;
				top++;
				stack[top] = succ;
				nextEdge[top] = 0;
			}
		}
		return null;
	}

	/**
	 * Used by the periodic detector, which has no "new edge" to start from: three-colour DFS over
	 * the whole graph. An edge to a node that is still on the DFS stack closes a cycle.
	 */
	List<Integer> findAnyCycle() {
		final int n = out.length;
		final byte[] colour = new byte[n]; // 0 = unseen, 1 = on stack, 2 = done
		final int[] stack = new int[n];
		final int[] nextEdge = new int[n];
		for (int root = 0; root < n; root++) {
			if (colour[root] != 0 || outSize[root] == 0) {
				continue;
			}
			int top = 0;
			stack[0] = root;
			nextEdge[0] = 0;
			colour[root] = 1;
			while (top >= 0) {
				final int node = stack[top];
				if (nextEdge[top] == outSize[node]) {
					colour[node] = 2;
					top--;
					continue;
				}
				final int succ = out[node][nextEdge[top]++];
				if (colour[succ] == 1) {
					final List<Integer> cycle = new ArrayList<>();
					int i = top;
					while (stack[i] != succ) {
						i--;
					}
					for (; i <= top; i++) {
						cycle.add(stack[i]);
					}
					return cycle;
				}
				if (colour[succ] == 0) {
					colour[succ] = 1;
					top++;
					stack[top] = succ;
					nextEdge[top] = 0;
				}
			}
		}
		return null;
	}

	/** Graphviz DOT output, with the cycle in red. Paste into any DOT viewer for a slide picture. */
	String toDot(final String[] names, final List<Integer> cycle) {
		final StringBuilder sb = new StringBuilder("digraph waits_for {\n  rankdir=LR;\n");
		for (int a = 0; a < out.length; a++) {
			for (int i = 0; i < outSize[a]; i++) {
				final int b = out[a][i];
				final boolean inCycle = cycle != null && onCycle(cycle, a, b);
				sb.append("  \"").append(names[a]).append("\" -> \"").append(names[b]).append('"')
						.append(inCycle ? " [color=red, penwidth=2]" : "").append(";\n");
			}
		}
		return sb.append("}").toString();
	}

	private static boolean onCycle(final List<Integer> cycle, final int a, final int b) {
		for (int i = 0; i < cycle.size(); i++) {
			if (cycle.get(i) == a && cycle.get((i + 1) % cycle.size()) == b) {
				return true;
			}
		}
		return false;
	}
}
