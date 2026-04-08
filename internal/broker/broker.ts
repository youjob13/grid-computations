import amqp from "amqplib";

import { BrokerEnvelope } from "../models/models";

export const TASKS_TOPIC = "tasks";
export const RESULTS_TOPIC = "results";

export class Producer {
  private readonly brokerAddr: string;
  private readonly topic: string;
  private connection: amqp.ChannelModel | null;
  private channel: amqp.Channel | null;
  private connected: boolean;

  constructor(brokerAddr: string, topic: string) {
    this.brokerAddr = brokerAddr;
    this.topic = topic;
    this.connection = null;
    this.channel = null;
    this.connected = false;
  }

  async connect(): Promise<void> {
    if (!this.connected) {
      this.connection = await amqp.connect(this.brokerAddr);
      this.channel = await this.connection.createChannel();
      await this.channel.assertQueue(this.topic, { durable: true });
      this.connected = true;
    }
  }

  async send<TPayload>(env: BrokerEnvelope<TPayload>): Promise<void> {
    await this.connect();
    this.channel?.sendToQueue(this.topic, Buffer.from(JSON.stringify(env)), {
      persistent: true,
      contentType: "application/json",
    });
  }

  async close(): Promise<void> {
    if (this.connected && this.channel && this.connection) {
      await this.channel.close();
      await this.connection.close();
      this.channel = null;
      this.connection = null;
      this.connected = false;
    }
  }
}

type PendingResolver = (env: BrokerEnvelope<unknown>) => void;

export class Dispatcher {
  private readonly brokerAddr: string;
  private readonly producer: Producer;
  private readonly pending: Map<string, PendingResolver>;
  private connection: amqp.ChannelModel | null;
  private channel: amqp.Channel | null;
  private consumerTag: string | null;

  constructor(brokerAddr: string) {
    this.brokerAddr = brokerAddr;
    this.producer = new Producer(brokerAddr, TASKS_TOPIC);
    this.pending = new Map();
    this.connection = null;
    this.channel = null;
    this.consumerTag = null;
  }

  async startResultsConsumer(): Promise<void> {
    if (this.channel) {
      return;
    }

    this.connection = await amqp.connect(this.brokerAddr);
    this.channel = await this.connection.createChannel();
    await this.channel.assertQueue(RESULTS_TOPIC, { durable: true });

    const consumeResult = await this.channel.consume(
      RESULTS_TOPIC,
      (message) => {
        if (!message || !this.channel) {
          return;
        }

        let env: BrokerEnvelope<unknown>;
        try {
          env = JSON.parse(message.content.toString()) as BrokerEnvelope<unknown>;
        } catch (err) {
          console.error("results unmarshal:", err);
          this.channel.nack(message, false, false);
          return;
        }

        const resolver = this.pending.get(env.request_id);
        if (resolver) {
          resolver(env);
          this.pending.delete(env.request_id);
        } else {
          console.error("request not found");
        }

        this.channel.ack(message);
      },
      {
        noAck: false,
      }
    );

    this.consumerTag = consumeResult.consumerTag;
  }

  async dispatch<TPayload, TResult>(
    env: BrokerEnvelope<TPayload>,
    timeoutMs: number
  ): Promise<BrokerEnvelope<TResult>> {
    const resultPromise = new Promise<BrokerEnvelope<TResult>>((resolve) => {
      this.pending.set(env.request_id, (incomingEnv) => {
        resolve(incomingEnv as BrokerEnvelope<TResult>);
      });
    });

    try {
      await this.producer.send(env);
    } catch (err) {
      this.pending.delete(env.request_id);
      throw err;
    }

    let timer: NodeJS.Timeout | undefined;
    const timeoutPromise = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        this.pending.delete(env.request_id);
        reject(new Error("deadline exceeded"));
      }, timeoutMs);
    });

    try {
      return await Promise.race([resultPromise, timeoutPromise]);
    } finally {
      if (timer) {
        clearTimeout(timer);
      }
    }
  }

  async close(): Promise<void> {
    if (this.channel && this.connection) {
      if (this.consumerTag) {
        await this.channel.cancel(this.consumerTag);
      }
      await this.channel.close();
      await this.connection.close();
      this.consumerTag = null;
      this.channel = null;
      this.connection = null;
    }
    await this.producer.close();
  }
}
