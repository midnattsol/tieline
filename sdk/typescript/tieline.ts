// Node.js 24+ client. No runtime packages required.
import { setTimeout as sleep } from "node:timers/promises";
import { createConnection } from "node:net";
import type { Socket } from "node:net";

export type Params = Record<string, unknown>;
export type Options = { cursor?: number; timeout_ms?: number; max_bytes?: number; signal?: AbortSignal };
export type Checkpoint = { epoch: string; cursor: number };
export type Frame = { event: string; seq: number; data: Params; cursor?: number };
export type Subscription = { epoch: string; head: number; replayed: number; subscription_id: number };
export type Response<T> = { ok: true; data: T; cursor?: number; truncated?: boolean };
const limit = 256 * 1024;

export class ProtocolError extends Error {
  code: string;
  constructor(error: { code: string; message: string }) {
    super(error.message);
    this.code = error.code;
  }
}

async function* frames(socket: Socket) {
  let partial = Buffer.alloc(0);
  for await (const chunk of socket) {
    partial = Buffer.concat([partial, chunk]);
    let end;
    while ((end = partial.indexOf(10)) !== -1) {
      if (end > limit) throw new Error("frame exceeds limit");
      const frame = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(partial.subarray(0, end)));
      if (frame.ok === false) throw new ProtocolError(frame.error);
      yield frame;
      partial = partial.subarray(end + 1);
    }
    if (partial.length > limit) throw new Error("frame exceeds limit");
  }
  throw Object.assign(new Error("Tieline connection closed"), {code:"EOF"});
}

export class Client {
  path: string;
  token?: string;
  session?: string;
  constructor(path: string, token?: string, session?: string) {
    this.path = path;
    this.token = token;
    this.session = session;
  }

  private async *request(op: string, params: Params, options: Options) {
    if (this.session && op !== "subscribe" && op !== "describe")
      params = { ...params, session_id: this.session };
    const { signal, timeout_ms = 30000, cursor, max_bytes } = options;
    if (cursor !== undefined && !Number.isSafeInteger(cursor)) throw new Error("unsafe cursor");
    const line = JSON.stringify({ op, params, token: this.token, cursor, max_bytes, timeout_ms });
    if (Buffer.byteLength(line) > limit) throw new Error("request exceeds frame limit");
    const socket = createConnection({ path: this.path, signal });
    socket.setTimeout(timeout_ms + 2000, () => socket.destroy(Object.assign(new Error("timeout"), {code:"ETIMEDOUT"})));
    try {
      socket.write(line + "\n");
      for await (const frame of frames(socket)) {
        if (op === "subscribe") socket.setTimeout(0);
        yield frame;
      }
    } finally {
      socket.destroy();
    }
  }

  async call<T = Params>(op: string, params: Params = {}, options: Options = {}): Promise<Response<T>> {
    for await (const frame of this.request(op, params, options))
      if (frame.ok === true) return frame;
    throw new Error("missing response");
  }

  async identity() {
    return (await this.call<{ session_id: string; agent: string; address: string }>("agent.identity")).data;
  }

  async requestAccess(owner: string, resource: string, action: string, id: string, ttl_ms: number, reason = "") {
    return (await this.call("grant.request", { owner, resource, action, id, ttl_ms, reason })).data;
  }

  async allows(subject: string, resource: string, action: string) {
    return (await this.call("grant.check", { subject, resource, action })).data.allowed === true;
  }

  async ping(to: string, id: string) {
    return (await this.call("agent.ping", { to, id })).data;
  }

  async wake(point: Checkpoint, options: Pick<Options, "timeout_ms" | "signal"> &
    { senders?: string[]; kinds?: string[] } = {}): Promise<Checkpoint> {
    const { senders, kinds, ...wait } = options;
    const { data } = await this.call<Checkpoint>("agent.wake",
      { epoch: point.epoch, from: senders, kinds }, { ...wait, cursor: point.cursor });
    if (!Number.isSafeInteger(data.cursor) || data.epoch !== point.epoch)
      throw new Error("invalid wake checkpoint");
    return data;
  }

  async *subscribe(topics: string[], cursor = 0, epoch?: string, signal?: AbortSignal):
    AsyncGenerator<Subscription | Frame> {
    for await (const frame of this.request("subscribe", { topics, epoch }, { cursor, signal })) {
      if (frame.ok) {
        const { head, epoch, replayed } = frame.data;
        if (!Number.isSafeInteger(head) || typeof epoch !== "string" || !Number.isInteger(replayed))
          throw new Error("replay unavailable");
        yield frame.data;
      } else {
        if (!Number.isSafeInteger(frame.seq)) throw new Error("unsafe sequence");
        yield frame;
      }
    }
  }

  async *follow(topics: string[], cursor = 0, epoch?: string, signal?: AbortSignal, retries = 8) {
    const transient = new Set(["EOF", "EPIPE", "ENOENT", "ECONNRESET", "ECONNREFUSED", "ETIMEDOUT", "busy"]);
    let failures = 0;
    while (!signal?.aborted) {
      try {
        let remaining = 0, head = 0;
        for await (const item of this.subscribe(topics, cursor, epoch, signal)) {
          if ("head" in item) {
            epoch = item.epoch;
            remaining = item.replayed;
            head = item.head;
            if (!remaining) cursor = head;
          } else {
            failures = 0;
            yield {epoch, frame: item};
            cursor = item.seq;
            if (remaining > 0 && --remaining === 0) cursor = head;
          }
        }
      } catch (error) {
        if (signal?.aborted) return;
        if (!transient.has((error as NodeJS.ErrnoException).code ?? "") || failures >= retries) throw error;
        await sleep(Math.min(2000, 50 * 2 ** failures++), undefined, {signal});
      }
    }
  }
}
