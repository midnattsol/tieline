// Node.js 24+ client. No runtime packages required.
import { setTimeout as sleep } from "node:timers/promises";
import { createConnection } from "node:net";
import type { Socket } from "node:net";
import { isDeepStrictEqual } from "node:util";

export type Params = Record<string, unknown>;
export type Options = { id?: number; cursor?: number; timeout_ms?: number; deadline_ms?: number; max_bytes?: number; signal?: AbortSignal };
export type Checkpoint = { epoch: string; cursor: number };
export type Frame = { event: string; seq: number; data: Params; cursor?: number };
export type Subscription = { epoch: string; head: number; replayed: number; subscription_id: number };
export type Response<T> = { ok: true; id?: number; data: T; cursor?: number; truncated?: boolean };
export type Manifest = Params & {
  tool: string; version: string; protocol: string;
  ops: Array<Params & {op: string; usage: string; summary: string; requires_write: boolean}>;
};
const limit = 256 * 1024;

export class ProtocolError extends Error {
  code: string;
  reason?: string;
  constructor(error: { code: string; message: string }, reason?: string) {
    super(error.message);
    this.code = error.code;
    this.reason = reason;
  }
}

function unsigned(value: number) {
  return Number.isSafeInteger(value) && value >= 0;
}

function timeoutError() {
  return Object.assign(new Error("Tieline call deadline exceeded"), {code: "ETIMEDOUT"});
}

async function* frames(socket: Socket, checkDeadline: () => void) {
  const decoder = new TextDecoder("utf-8", { fatal: true });
  // Keep a single bounded scratch buffer only for fragmented frames. Holding
  // a slice per byte could pin many underlying socket buffers until LF.
  let scratch: Buffer | undefined;
  let length = 0;
  for await (const chunk of socket) {
    let start = 0;
    while (start < chunk.length) {
      checkDeadline();
      const end = chunk.indexOf(10, start);
      const slice = chunk.subarray(start, end === -1 ? chunk.length : end);
      if (length + slice.length > limit) throw new Error("frame exceeds limit");
      if (length || end === -1) {
        scratch ??= Buffer.allocUnsafe(limit);
        slice.copy(scratch, length);
        length += slice.length;
      }
      if (end === -1) break;
      start = end + 1;
      const line = decoder.decode(length ? scratch!.subarray(0, length) : slice);
      length = 0;
      if (!line.trim()) continue;
      const frame = JSON.parse(line);
      checkDeadline();
      if (!frame || typeof frame !== "object" || Array.isArray(frame))
        throw new Error("expected a frame object");
      yield {frame, bytes: Buffer.byteLength(line)};
    }
  }
  if (length) throw new Error("incomplete frame");
  throw Object.assign(new Error("Tieline connection closed"), {code:"EOF"});
}

function encode(request: Params) {
  const line = JSON.stringify(request);
  if (Buffer.byteLength(line) > limit) throw new Error("request exceeds frame limit");
  return line + "\n";
}

class Catalog {
  header?: Manifest;
  entries: Manifest["ops"] = [];
  names = new Set<string>();
  extras = new Map<string, string[]>([["projection", []], ["idempotency", []]]);
  remaining = limit;
  pages = 0;

  add(reply: Response<any>, bytes: number): Manifest | undefined {
    const page = reply.data?.manifest ?? reply.data;
    const caps = page?.metadata?.capabilities ?? {};
    this.remaining -= bytes;
    if (typeof caps !== "object" || Array.isArray(caps) || !unsigned(caps.max_frame_bytes ?? limit) ||
        this.remaining < 0 || bytes > (caps.max_frame_bytes ?? limit) ||
        page?.protocol !== "tieline/1" || !page.tool || !page.version || !Array.isArray(page.ops))
      throw new Error("invalid catalog page");
    const local = new Set<string>();
    for (const spec of page.ops) {
      if (typeof spec?.op !== "string" || !spec.op.trim() || this.names.has(spec.op) ||
          typeof spec.usage !== "string" || typeof spec.summary !== "string" ||
          typeof spec.requires_write !== "boolean") throw new Error("invalid or duplicate operation");
      this.names.add(spec.op);
      local.add(spec.op);
      this.entries.push(spec);
    }
    for (const [key, names] of this.extras) {
      const current = caps[key] ?? [];
      if (!Array.isArray(current) || !current.every(name => local.has(name)))
        throw new Error("unknown capability target");
      names.push(...current);
      delete caps[key];
    }
    if ((this.pages || reply.truncated !== undefined) &&
        (!page.ops.length || typeof reply.truncated !== "boolean" || reply.cursor !== this.entries.length))
      throw new Error("invalid catalog cursor");
    delete page.ops;
    this.header ??= page;
    if (!isDeepStrictEqual(this.header, page)) throw new Error("catalog changed during paging");
    this.pages++;
    if (reply.truncated) {
      if (this.pages >= 64) throw new Error("too many catalog pages");
      return;
    }
    for (const [key, names] of this.extras) if (names.length) caps[key] = names;
    page.ops = this.entries;
    return page;
  }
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

  private async *request(op: string, params: Params, options: Options, catalog?: Catalog) {
    if (this.session && op !== "subscribe" && op !== "describe")
      params = { ...params, session_id: this.session };
    const { signal, timeout_ms = 30000, cursor, max_bytes, id, deadline_ms } = options;
    for (const value of [timeout_ms, cursor, max_bytes, id, deadline_ms])
      if (value !== undefined && !unsigned(value)) throw new Error("expected an unsigned safe integer");
    const budget = Math.min(600000, deadline_ms ?? timeout_ms + 2000);
    const deadline = performance.now() + budget;
    let acknowledged = false;
    const checkDeadline = () => {
      if (!acknowledged && performance.now() >= deadline) throw timeoutError();
    };
    const query = { op, params, token: this.token, cursor, max_bytes, timeout_ms, id };
    const line = encode(query);
    signal?.throwIfAborted();
    checkDeadline();
    const socket = createConnection({ path: this.path, signal });
    const timer = setTimeout(() => socket.destroy(timeoutError()), Math.max(1, deadline - performance.now()));
    try {
      socket.write(line);
      for await (const {frame, bytes} of frames(socket, checkDeadline)) {
        if (!acknowledged) {
          if (typeof frame.event === "string" && frame.ok === undefined) continue;
          if (id !== undefined && frame.id !== id) throw new Error("response id mismatch");
          if (frame.ok === false) throw new ProtocolError(frame.error, frame.data?.reason);
          if (frame.ok !== true) throw new Error("expected a response");
          if (catalog) {
            const manifest = catalog.add(frame, bytes);
            checkDeadline();
            if (!manifest) {
              socket.write(encode({...query, cursor: frame.cursor}));
              continue;
            }
            frame.data = manifest;
          }
          acknowledged = true;
          clearTimeout(timer);
        } else if (frame.ok !== undefined) {
          throw new Error("unexpected second response");
        }
        yield frame;
      }
    } finally {
      clearTimeout(timer);
      socket.destroy();
    }
  }

  async call<T = Params>(op: string, params: Params = {}, options: Options = {}): Promise<Response<T>> {
    for await (const frame of this.request(op, params, options))
      if (frame.ok === true) return frame;
    throw new Error("missing response");
  }

  /** Fetch the complete manifest over one connection with one deadline. */
  async describe(options: Pick<Options, "deadline_ms" | "max_bytes" | "id" | "signal"> = {}): Promise<Manifest> {
    for await (const reply of this.request("describe", {}, options, new Catalog())) return reply.data;
    throw new Error("missing catalog");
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
    if (!unsigned(data.cursor) || data.cursor < point.cursor || data.epoch !== point.epoch)
      throw new Error("invalid wake checkpoint");
    return data;
  }

  async *subscribe(topics: string[], cursor = 0, epoch?: string, signal?: AbortSignal, deadline_ms?: number):
    AsyncGenerator<Subscription | Frame> {
    let remaining = 0, head = 0;
    for await (const frame of this.request("subscribe", { topics, epoch }, { cursor, signal, deadline_ms })) {
      if (frame.ok) {
        const ack = frame.data;
        if (!ack || !unsigned(ack.subscription_id) || !unsigned(ack.head) || typeof ack.epoch !== "string" || !ack.epoch
            || (epoch !== undefined && ack.epoch !== epoch) || !unsigned(ack.replayed)
            || ack.head < cursor + ack.replayed)
          throw new Error("invalid replay acknowledgement");
        remaining = ack.replayed;
        head = ack.head;
        yield ack;
      } else {
        if (typeof frame.event !== "string" || !unsigned(frame.seq) || frame.seq <= cursor
            || (frame.seq <= head) !== (remaining > 0))
          throw new Error("invalid event sequence");
        cursor = frame.seq;
        remaining = Math.max(0, remaining - 1);
        yield frame;
      }
    }
  }

  async *follow(topics: string[], cursor = 0, epoch?: string, signal?: AbortSignal, retries = 8) {
    const transient = new Set(["EOF", "EPIPE", "ENOENT", "ECONNRESET", "ECONNREFUSED", "ETIMEDOUT", "busy"]);
    let failures = 0;
    while (!signal?.aborted) {
      try {
        let remaining = 0, head = 0, first = true;
        for await (const item of this.subscribe(topics, cursor, epoch, signal)) {
          if (first && "head" in item) {
            first = false;
            epoch = item.epoch;
            remaining = item.replayed;
            head = item.head;
            if (!remaining) cursor = head;
          } else {
            if (!("event" in item)) throw new Error("missing subscription event");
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
