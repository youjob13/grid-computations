import amqp from "amqplib";

import { evaluateRange } from "../internal/assignment/perm";
import { Producer, RESULTS_TOPIC, TASKS_TOPIC } from "../internal/broker/broker";
import { dijkstra } from "../internal/graph/graph";
import {
  AssignmentResultPayload,
  AssignmentTaskPayload,
  BrokerEnvelope,
} from "../internal/models/models";

function getFlag(name: string, fallback: string): string {
  const idx = process.argv.indexOf(name);
  if (idx >= 0 && idx + 1 < process.argv.length) {
    return process.argv[idx + 1];
  }
  return fallback;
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

async function handleAssignment(
  producer: Producer,
  env: BrokerEnvelope<AssignmentTaskPayload>
): Promise<void> {
  const task = env.payload;
  console.log(
    `building cost matrix and evaluating permutations [${task.range_start}, ${task.range_end})`
  );

  const cache = new Map<number, number[]>();
  for (const s of task.taxi_positions) {
    if (!cache.has(s)) {
      cache.set(s, dijkstra(task.matrix, s));
    }
  }
  for (const s of task.passenger_pickups) {
    if (!cache.has(s)) {
      cache.set(s, dijkstra(task.matrix, s));
    }
  }

  const costMatrix = Array.from({ length: task.num_taxis }, () =>
    new Array<number>(task.num_pass).fill(0)
  );
  for (let i = 0; i < task.num_taxis; i += 1) {
    for (let j = 0; j < task.num_pass; j += 1) {
      const taxiToPickup = cache.get(task.taxi_positions[i])?.[task.passenger_pickups[j]] ?? 0;
      const pickupToDropoff =
        cache.get(task.passenger_pickups[j])?.[task.passenger_dropoffs[j]] ?? 0;
      costMatrix[i][j] = taxiToPickup + pickupToDropoff;
    }
  }

  const [bestAssignment, bestCost] = evaluateRange(
    costMatrix,
    task.num_taxis,
    task.num_pass,
    task.range_start,
    task.range_end
  );

  const pickupCosts = new Array<number>(task.num_pass);
  const deliveryCosts = new Array<number>(task.num_pass);

  for (let j = 0; j < task.num_pass; j += 1) {
    const taxiIdx = bestAssignment[j];
    pickupCosts[j] = cache.get(task.taxi_positions[taxiIdx])?.[task.passenger_pickups[j]] ?? 0;
    deliveryCosts[j] =
      cache.get(task.passenger_pickups[j])?.[task.passenger_dropoffs[j]] ?? 0;
  }

  const result: AssignmentResultPayload = {
    assignment: bestAssignment,
    total_cost: bestCost,
    evaluated: task.range_end - task.range_start,
    cost_matrix: costMatrix,
    pickup_costs: pickupCosts,
    delivery_costs: deliveryCosts,
  };

  const resp: BrokerEnvelope<AssignmentResultPayload> = {
    request_id: env.request_id,
    task_type: "assignment_result",
    payload: result,
  };

  await producer.send(resp);
  console.log(`task ${env.request_id} done, best cost=${bestCost.toFixed(2)}`);
}

async function main(): Promise<void> {
  const brokerAddr = getFlag("-broker", "amqp://localhost:5672");

  const producer = new Producer(brokerAddr, RESULTS_TOPIC);
  const connection = await withRetry("connect consumer", () => amqp.connect(brokerAddr));
  const consumer = await withRetry("create consumer channel", () => connection.createChannel());

  await withRetry("connect producer", () => producer.connect());
  await withRetry("assert tasks queue", () => consumer.assertQueue(TASKS_TOPIC, { durable: true }));
  await withRetry("configure prefetch", () => consumer.prefetch(1));

  console.log(`Worker started, broker=${brokerAddr}`);

  let stopping = false;
  const shutdown = async (): Promise<void> => {
    if (stopping) {
      return;
    }
    stopping = true;
    await consumer.close();
    await connection.close();
    await producer.close();
    process.exit(0);
  };

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);

  await consumer.consume(
    TASKS_TOPIC,
    async (message) => {
      if (!message) {
        return;
      }

      let env: BrokerEnvelope<AssignmentTaskPayload>;
      try {
        env = JSON.parse(message.content.toString()) as BrokerEnvelope<AssignmentTaskPayload>;
      } catch (err) {
        console.error("unmarshal error:", err);
        consumer.nack(message, false, false);
        return;
      }

      console.log(`task received: id=${env.request_id} type=${env.task_type}`);

      switch (env.task_type) {
        case "assignment":
          try {
            await handleAssignment(producer, env);
            consumer.ack(message);
          } catch (err) {
            console.error("handle assignment error:", err);
            consumer.nack(message, false, true);
          }
          break;
        default:
          console.log(`unknown task type: ${env.task_type}`);
          consumer.ack(message);
      }
    },
    { noAck: false }
  );
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
