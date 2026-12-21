package adb_homework_4;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class WaitingGraph {
	// waiter -> transactions it waits for
	private final Map<Transaction, Set<Transaction>> edges = new ConcurrentHashMap<>();

	public synchronized void addEdge(Transaction waiter, Transaction holder) {
		if (waiter == null || holder == null || waiter == holder) return;
		edges.computeIfAbsent(waiter, k -> ConcurrentHashMap.newKeySet()).add(holder);
	}

	public synchronized void removeWaiter(Transaction waiter) {
		edges.remove(waiter);
	}

	public synchronized void removeTransaction(Transaction t) {
		edges.remove(t);
		for (Set<Transaction> holders : edges.values()) {
			holders.remove(t);
		}
	}

	// DFS; returns an empty list if there is no cycle
	public synchronized List<Transaction> findCycle() {
		Set<Transaction> visited = ConcurrentHashMap.newKeySet();
		LinkedHashSet<Transaction> stack = new LinkedHashSet<>();
		List<Transaction> cycle = new ArrayList<>();
		for (Transaction start : edges.keySet()) {
			if (!visited.contains(start) && dfs(start, visited, stack, cycle)) {
				return cycle;
			}
		}
		return cycle;
	}

	private boolean dfs(Transaction u, Set<Transaction> visited, LinkedHashSet<Transaction> stack, List<Transaction> cycle) {
		visited.add(u);
		stack.add(u);
		Set<Transaction> holders = edges.get(u);
		if (holders != null) {
			for (Transaction v : holders) {
				if (!visited.contains(v)) {
					if (dfs(v, visited, stack, cycle)) return true;
				} else if (stack.contains(v)) { // back edge: cycle is stack from v
					boolean inCycle = false;
					for (Transaction x : stack) {
						if (x == v) inCycle = true;
						if (inCycle) cycle.add(x);
					}
					return true;
				}
			}
		}
		stack.remove(u);
		return false;
	}

	// youngest in the cycle dies; restarts keep their timestamp, so no starvation
	public Transaction selectVictim(List<Transaction> cycle) {
		Transaction victim = null;
		for (Transaction t : cycle) {
			if (victim == null || t.timestamp > victim.timestamp) {
				victim = t;
			}
		}
		return victim;
	}
}
