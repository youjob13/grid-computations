export const NO_PATH = 1e15;

export function dijkstra(matrix: number[][], source: number): number[] {
  const n = matrix.length;
  const dist = new Array<number>(n).fill(Number.POSITIVE_INFINITY);
  const visited = new Array<boolean>(n).fill(false);
  dist[source] = 0;

  for (let i = 0; i < n; i += 1) {
    let u = -1;
    for (let v = 0; v < n; v += 1) {
      if (!visited[v] && (u === -1 || dist[v] < dist[u])) {
        u = v;
      }
    }

    if (u === -1 || !Number.isFinite(dist[u])) {
      break;
    }

    visited[u] = true;

    for (let v = 0; v < n; v += 1) {
      if (matrix[u][v] > 0 && dist[u] + matrix[u][v] < dist[v]) {
        dist[v] = dist[u] + matrix[u][v];
      }
    }
  }

  for (let i = 0; i < n; i += 1) {
    if (!Number.isFinite(dist[i])) {
      dist[i] = NO_PATH;
    }
  }

  return dist;
}

export function computeCostMatrix(
  matrix: number[][],
  taxiPos: number[],
  passPickup: number[],
  passDropoff: number[]
): number[][] {
  const cache = new Map<number, number[]>();

  for (const s of taxiPos) {
    if (!cache.has(s)) {
      cache.set(s, dijkstra(matrix, s));
    }
  }

  for (const s of passPickup) {
    if (!cache.has(s)) {
      cache.set(s, dijkstra(matrix, s));
    }
  }

  const x = taxiPos.length;
  const y = passPickup.length;
  const cost = Array.from({ length: x }, () => new Array<number>(y).fill(0));

  for (let i = 0; i < x; i += 1) {
    for (let j = 0; j < y; j += 1) {
      const taxiToPickup = cache.get(taxiPos[i])?.[passPickup[j]] ?? NO_PATH;
      const pickupToDropoff = cache.get(passPickup[j])?.[passDropoff[j]] ?? NO_PATH;
      cost[i][j] = taxiToPickup + pickupToDropoff;
    }
  }

  return cost;
}
