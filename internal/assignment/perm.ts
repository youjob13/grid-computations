export function getTotalCombinations(x: number, y: number): number {
  let result = 1;
  for (let i = x; i > x - y; i -= 1) {
    result *= i;
  }
  return result;
}

export function kthPartialPerm(x: number, y: number, k: number): number[] {
  const available = Array.from({ length: x }, (_, i) => i);
  const result = new Array<number>(y);

  for (let i = 0; i < y; i += 1) {
    let blockSize = 1;
    for (let j = x - i - 1; j > x - y; j -= 1) {
      blockSize *= j;
    }

    const idx = Math.floor(k / blockSize);
    k %= blockSize;
    result[i] = available[idx];
    available.splice(idx, 1);
  }

  return result;
}

export function evaluateRange(
  costMatrix: number[][],
  numTaxis: number,
  numPass: number,
  start: number,
  end: number
): [number[], number] {
  let bestCost = Number.POSITIVE_INFINITY;
  let bestAssignment: number[] = [];

  for (let k = start; k < end; k += 1) {
    const perm = kthPartialPerm(numTaxis, numPass, k);
    let cost = 0;
    for (let j = 0; j < perm.length; j += 1) {
      cost += costMatrix[perm[j]][j];
    }

    if (cost < bestCost) {
      bestCost = cost;
      bestAssignment = perm.slice();
    }
  }

  return [bestAssignment, bestCost];
}
