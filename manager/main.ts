import crypto from "crypto";
import fs from "fs";
import path from "path";

import express from "express";

import { getTotalCombinations } from "../internal/assignment/perm";
import { Dispatcher } from "../internal/broker/broker";
import {
  AssignmentResultPayload,
  AssignmentTaskPayload,
  BrokerEnvelope,
  Matrix,
} from "../internal/models/models";

interface SolveRequestBody {
  num_cities: number;
  matrix: Matrix;
  taxi_positions: number[];
  passenger_pickups: number[];
  passenger_dropoffs: number[];
  size_limiter?: number;
}

function calcTaskCount(totalCombinations: number, targetPermsPerTask = 100): number {
  const estimated = Math.ceil(totalCombinations / targetPermsPerTask);
  const bounded = Math.max(1, estimated);
  return Math.min(bounded, totalCombinations);
}

function getFlag(name: string, fallback: string): string {
  const idx = process.argv.indexOf(name);
  if (idx >= 0 && idx + 1 < process.argv.length) {
    return process.argv[idx + 1];
  }
  return fallback;
}

function newRequestId(): string {
  return crypto.randomBytes(16).toString("hex");
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

function errorMessage(err: unknown): string {
  if (err instanceof Error) {
    return err.message;
  }
  return String(err);
}

async function withRetry<T>(
  label: string,
  fn: () => Promise<T>,
  options: { attempts?: number; delayMs?: number } = {}
): Promise<T> {
  const attempts = options.attempts ?? 10;
  const delayMs = options.delayMs ?? 1500;

  let lastErr: unknown;
  for (let i = 1; i <= attempts; i += 1) {
    try {
      return await fn();
    } catch (err) {
      lastErr = err;
      const isLastAttempt = i === attempts;
      console.error(`${label} failed (attempt ${i}/${attempts}): ${errorMessage(err)}`);
      if (isLastAttempt) {
        break;
      }
      await sleep(delayMs);
    }
  }

  throw lastErr;
}

function validateSolveRequest(req: SolveRequestBody): string {
  const numTaxis = req.taxi_positions.length;
  const numPass = req.passenger_pickups.length;

  if (numTaxis === 0 || numPass === 0) {
    return "need at least 1 taxi and 1 passenger";
  }
  if (numTaxis < numPass) {
    return "number of taxis must be >= number of passengers";
  }
  if (req.passenger_pickups.length !== req.passenger_dropoffs.length) {
    return "passenger pickup and dropoff counts must match";
  }

  for (const idx of req.taxi_positions) {
    if (idx < 0 || idx >= req.num_cities) {
      return "invalid taxi position index";
    }
  }

  for (const idx of [...req.passenger_pickups, ...req.passenger_dropoffs]) {
    if (idx < 0 || idx >= req.num_cities) {
      return "invalid passenger city index";
    }
  }

  return "";
}

function readIndexTemplate(): string {
  const candidates = [
    path.join(__dirname, "templates", "index.html"),
    path.join(process.cwd(), "manager", "templates", "index.html"),
  ];

  for (const htmlPath of candidates) {
    try {
      return fs.readFileSync(htmlPath, "utf8");
    } catch (_err) {
      continue;
    }
  }

  throw new Error("template not found");
}

async function main(): Promise<void> {
  const addr = getFlag("-addr", ":8080");
  const brokerAddr = getFlag("-broker", "amqp://localhost:5672");
  const port = Number(addr.startsWith(":") ? addr.slice(1) : addr);

  const dispatcher = new Dispatcher(brokerAddr);
  await withRetry("start results consumer", () => dispatcher.startResultsConsumer());

  const app = express();
  app.use(express.json({ limit: "10mb" }));

  app.get("/", (_req, res) => {
    try {
      const data = readIndexTemplate();
      res.setHeader("Content-Type", "text/html; charset=utf-8");
      res.send(data);
    } catch (_err) {
      res.status(500).send("template not found");
    }
  });

  app.post("/api/solve", async (req, res) => {
    const body = req.body as Record<string, unknown> | null;
    if (!body || typeof body !== "object") {
      res.status(400).send("invalid request: bad JSON body");
      return;
    }

    const requiredArrays = [
      "matrix",
      "taxi_positions",
      "passenger_pickups",
      "passenger_dropoffs",
    ];
    for (const name of requiredArrays) {
      if (!Array.isArray(body[name])) {
        res.status(400).send(`invalid request: ${name} must be an array`);
        return;
      }
    }

    const normalized: SolveRequestBody = {
      num_cities: Number(body.num_cities),
      matrix: body.matrix as Matrix,
      taxi_positions: body.taxi_positions as number[],
      passenger_pickups: body.passenger_pickups as number[],
      passenger_dropoffs: body.passenger_dropoffs as number[],
      size_limiter: Number(body.size_limiter),
    };

    const validationError = validateSolveRequest(normalized);
    if (validationError) {
      res.status(400).send(validationError);
      return;
    }

    const start = Date.now();

    const numTaxis = normalized.taxi_positions.length;
    const numPass = normalized.passenger_pickups.length;

    const totalCombinations = getTotalCombinations(numTaxis, numPass);

    const taskCount = calcTaskCount(totalCombinations, normalized.size_limiter);
    const chunkSize = Math.floor(totalCombinations / taskCount);
    const results = new Array<AssignmentResultPayload>(taskCount);

    try {
      await Promise.all(
        Array.from({ length: taskCount }, async (_v, idx) => {
          const rangeStart = idx * chunkSize;
          let rangeEnd = rangeStart + chunkSize;
          if (idx === taskCount - 1) {
            rangeEnd = totalCombinations;
          }

          const task: AssignmentTaskPayload = {
            matrix: normalized.matrix,
            taxi_positions: normalized.taxi_positions,
            passenger_pickups: normalized.passenger_pickups,
            passenger_dropoffs: normalized.passenger_dropoffs,
            num_taxis: numTaxis,
            num_pass: numPass,
            range_start: rangeStart,
            range_end: rangeEnd,
          };

          const env: BrokerEnvelope<AssignmentTaskPayload> = {
            request_id: newRequestId(),
            task_type: "assignment",
            payload: task,
          };

          const responseEnv = await dispatcher.dispatch<AssignmentTaskPayload, AssignmentResultPayload>(
            env,
            120000
          );
          results[idx] = responseEnv.payload;
        })
      );
    } catch (err) {
      res.status(500).send(`computation error: ${errorMessage(err)}`);
      return;
    }

    let bestIdx = 0;
    let bestCost = Number.POSITIVE_INFINITY;

    for (let i = 0; i < results.length; i += 1) {
      if (results[i].total_cost < bestCost) {
        bestCost = results[i].total_cost;
        bestIdx = i;
      }
    }

    const best = results[bestIdx];
    const details = Array.from({ length: numPass }, (_v, j) => {
      const taxiIdx = best.assignment[j];
      return {
        taxi_index: taxiIdx,
        taxi_city: normalized.taxi_positions[taxiIdx],
        passenger_index: j,
        pickup_city: normalized.passenger_pickups[j],
        dropoff_city: normalized.passenger_dropoffs[j],
        pickup_cost: best.pickup_costs[j],
        delivery_cost: best.delivery_costs[j],
        total_cost: best.pickup_costs[j] + best.delivery_costs[j],
      };
    });

    res.json({
      total_cost: bestCost,
      assignments: details,
      cost_matrix: best.cost_matrix,
      total_combinations: totalCombinations,
      duration_ms: Date.now() - start,
      workers_used: taskCount,
    });
  });

  const server = app.listen(port, () => {
    console.log(`Manager listening on ${addr}, broker=${brokerAddr}`);
  });

  const shutdown = async (): Promise<void> => {
    server.close(async () => {
      await dispatcher.close();
      process.exit(0);
    });
  };

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
