import type net from "node:net";
import type tls from "node:tls";
import { Buffer } from "node:buffer";
import { OverloadedError, RequestTimeoutError } from "./errors.js";
import {
  possiblySentConnectionClosedError,
  unsentConnectionClosedError
} from "./adapter-connection-errors.js";

interface QueuedWrite {
  readonly bytes: number;
  frame?: Buffer;
  readonly requestId: bigint;
}

/** A request waiting for room before it encodes its frame. */
interface RoomWaiter {
  readonly admit: () => void;
  readonly fail: (error: Error) => void;
  timer?: NodeJS.Timeout;
}

/**
 * Frames waiting behind socket backpressure, at most `maxQueuedWriteBytes` of
 * them and one frame more: past the limit, a request waits for room, in order,
 * before it encodes its frame, until its timeout (then it was never sent). A
 * limit of 0 refuses a frame at once instead.
 */
export class NativeWriteQueue {
  private readonly queuedWrites: QueuedWrite[] = [];
  private readonly queuedWritesByRequest = new Map<bigint, QueuedWrite>();
  private queuedWriteBytes = 0;
  private queuedWriteHead = 0;
  private queuedWriteTombstones = 0;
  private writeBlocked = false;
  private readonly roomWaiters: RoomWaiter[] = [];
  /** A request let in that has not yet written its frame: the next waits for it. */
  private admitting = false;

  constructor(
    private readonly socket: net.Socket | tls.TLSSocket,
    private readonly maxQueuedWriteBytes: number,
    private readonly isClosed: () => boolean,
    private readonly hasPending: (requestId: bigint) => boolean,
    private readonly rejectPending: (requestId: bigint, error: Error) => void
  ) {}

  cancel(requestId: bigint): void {
    const queued = this.queuedWritesByRequest.get(requestId);
    if (queued?.frame == null) return;
    queued.frame = undefined;
    this.queuedWritesByRequest.delete(requestId);
    this.queuedWriteBytes = Math.max(0, this.queuedWriteBytes - queued.bytes);
    this.queuedWriteTombstones += 1;
    this.compactTombstones();
    this.admitNext();
  }

  /**
   * Waits, in order, for room before a request encodes its frame; `undefined`
   * when it may go now. Resolves with the milliseconds waited; rejects after
   * `timeoutMs` (the request was never sent) or once the queue closes. A
   * request let in calls {@link admitted} once it wrote its frame or gave up.
   */
  room(timeoutMs: number | undefined): Promise<number> | undefined {
    if (this.maxQueuedWriteBytes === 0) return undefined;
    if (!this.admitting && this.roomWaiters.length === 0 && !this.full()) return undefined;
    const startedAtMs = Date.now();
    return new Promise<number>((resolve, reject) => {
      const waiter: RoomWaiter = { admit: () => resolve(Date.now() - startedAtMs), fail: reject };
      if (timeoutMs != null) {
        waiter.timer = setTimeout(() => {
          const index = this.roomWaiters.indexOf(waiter);
          if (index >= 0) this.roomWaiters.splice(index, 1);
          reject(new RequestTimeoutError(timeoutMs, "unsent"));
        }, timeoutMs);
        waiter.timer.unref();
      }
      this.roomWaiters.push(waiter);
      this.admitNext();
    });
  }

  /** The request let in wrote its frame or gave up: the next may go. */
  admitted(): void {
    this.admitting = false;
    this.admitNext();
  }

  clear(error: Error = unsentConnectionClosedError()): void {
    this.failWaiters(error);
    this.queuedWrites.length = 0;
    this.queuedWritesByRequest.clear();
    this.queuedWriteBytes = 0;
    this.queuedWriteHead = 0;
    this.queuedWriteTombstones = 0;
    this.writeBlocked = false;
  }

  flush(): void {
    if (this.isClosed()) {
      this.clear();
      return;
    }
    this.writeBlocked = false;
    while (!this.writeBlocked && this.queuedWriteHead < this.queuedWrites.length) {
      const queued = this.queuedWrites[this.queuedWriteHead];
      this.queuedWriteHead += 1;
      if (queued?.frame == null) {
        if (queued != null) {
          this.queuedWriteTombstones = Math.max(0, this.queuedWriteTombstones - 1);
        }
        continue;
      }
      const frame = queued.frame;
      queued.frame = undefined;
      this.queuedWritesByRequest.delete(queued.requestId);
      this.queuedWriteBytes = Math.max(0, this.queuedWriteBytes - queued.bytes);
      if (this.hasPending(queued.requestId)) this.writeFrame(queued.requestId, frame);
    }
    if (this.queuedWriteHead === this.queuedWrites.length) {
      this.queuedWrites.length = 0;
      this.queuedWriteHead = 0;
      this.queuedWriteTombstones = 0;
    } else if (this.queuedWriteHead >= 1_024 && this.queuedWriteHead * 2 >= this.queuedWrites.length) {
      this.queuedWrites.splice(0, this.queuedWriteHead);
      this.queuedWriteHead = 0;
    }
    this.admitNext();
  }

  has(requestId: bigint): boolean {
    return this.queuedWritesByRequest.has(requestId);
  }

  rejectQueued(error: Error): void {
    this.failWaiters(error);
    for (const requestId of [...this.queuedWritesByRequest.keys()]) {
      this.rejectPending(requestId, error);
      this.cancel(requestId);
    }
  }

  write(requestId: bigint, frame: Buffer): void {
    if (!this.writeBlocked) {
      this.writeFrame(requestId, frame);
      return;
    }
    // Every request waited for room before it encoded its frame (`room`), so
    // only a limit of 0 refuses one.
    if (this.maxQueuedWriteBytes === 0) {
      this.rejectPending(requestId, new OverloadedError(
        "FerricStore client write queue is full",
        { reason: "client_write_queue_full" }
      ));
      return;
    }
    const queued: QueuedWrite = { bytes: frame.byteLength, frame, requestId };
    this.queuedWrites.push(queued);
    this.queuedWritesByRequest.set(requestId, queued);
    this.queuedWriteBytes += queued.bytes;
  }

  private full(): boolean {
    return this.writeBlocked && this.queuedWriteBytes >= this.maxQueuedWriteBytes;
  }

  private admitNext(): void {
    if (this.admitting || this.full()) return;
    const waiter = this.roomWaiters.shift();
    if (waiter == null) return;
    clearTimeout(waiter.timer);
    this.admitting = true;
    waiter.admit();
  }

  private failWaiters(error: Error): void {
    for (const waiter of this.roomWaiters.splice(0)) {
      clearTimeout(waiter.timer);
      waiter.fail(error);
    }
    this.admitting = false;
  }

  private compactTombstones(): void {
    if (this.queuedWritesByRequest.size === 0) {
      this.queuedWrites.length = 0;
      this.queuedWriteHead = 0;
      this.queuedWriteTombstones = 0;
      return;
    }
    const remaining = this.queuedWrites.length - this.queuedWriteHead;
    if (this.queuedWriteTombstones < 1_024 || this.queuedWriteTombstones * 2 < remaining) return;
    let writeIndex = 0;
    for (let index = this.queuedWriteHead; index < this.queuedWrites.length; index += 1) {
      const queued = this.queuedWrites[index];
      if (queued?.frame != null) {
        this.queuedWrites[writeIndex] = queued;
        writeIndex += 1;
      }
    }
    this.queuedWrites.length = writeIndex;
    this.queuedWriteHead = 0;
    this.queuedWriteTombstones = 0;
  }

  private writeFrame(requestId: bigint, frame: Buffer): void {
    try {
      const accepted = this.socket.write(frame, (error) => {
        if (error != null) {
          this.rejectPending(requestId, possiblySentConnectionClosedError(error));
        }
      });
      if (!accepted) this.writeBlocked = true;
    } catch (error) {
      this.rejectPending(requestId, unsentConnectionClosedError(error));
    }
  }
}
