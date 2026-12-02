import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex } from "@noble/hashes/utils.js";
import * as encoding from "lib0/encoding";
import { messageYjsSyncStep2, messageYjsUpdate } from "y-protocols/sync";
import {
  durableSyncReceiptPrefix,
  readCollaborationUpdate,
} from "@shared/collaboration/durableSync";
import { splitSyncUpdate } from "./splitSyncUpdate";

/** Tracks exact persistence receipts independently of the provider's sync echo counter. */
export class DurableSyncReceipts {
  private readonly sent = new Set<string>();
  private handshakeConfirmed = false;
  private dirty = false;
  private awaitingVector = false;
  private nextPart?: () => void;
  private partKey?: string;

  /** Whether any local changes or the reconnect handshake still lack confirmation. */
  get pending() {
    return (
      !this.handshakeConfirmed ||
      this.dirty ||
      this.sent.size > 0 ||
      this.awaitingVector
    );
  }

  /** Whether a replay or a deferred local change already needs a state vector. */
  get deferLiveEdits() {
    return this.partKey !== undefined || this.awaitingVector || this.dirty;
  }

  /** Marks local edits that will be included in the next native handshake. */
  edited() {
    this.dirty = true;
  }

  /** Discards transport state. The Y.Doc retains every edit across reconnects. */
  reconnect() {
    this.sent.clear();
    this.handshakeConfirmed = false;
    this.awaitingVector = false;
    this.nextPart = undefined;
    this.partKey = undefined;
  }

  /** Requests one fresh vector once earlier writes are confirmed. */
  requestVectorIfDirty(request: () => void) {
    if (
      this.handshakeConfirmed &&
      this.dirty &&
      !this.sent.size &&
      !this.awaitingVector
    ) {
      this.awaitingVector = true;
      request();
    }
  }

  /**
   * Tracks one native frame written to the WebSocket.
   *
   * @param frame the serialized outgoing Hocuspocus frame.
   */
  sentFrame(frame: Uint8Array) {
    const update = readCollaborationUpdate(frame);
    if (update) {
      if (update.handshake) {
        this.startHandshake();
      }
      this.track(update.bytes, update.handshake);
    }
  }

  /**
   * Streams a large handshake one committed part at a time. Later local edits
   * stay in the Y.Doc until the next state-vector exchange.
   *
   * @param frame the native sync reply.
   * @param send writes one bounded frame to the open connection.
   * @returns false if a single CRDT value cannot fit in a frame.
   */
  sendLargeHandshake(
    frame: Uint8Array,
    send: (encoder: encoding.Encoder) => void
  ) {
    const update = readCollaborationUpdate(frame);
    const parts = update?.handshake ? splitSyncUpdate(update.bytes) : undefined;
    if (!parts?.length) {
      this.edited();
      return false;
    }
    this.startHandshake();
    let index = 0;
    this.nextPart = () => {
      const bytes = parts[index++];
      const last = index === parts.length;
      const encoder = encoding.createEncoder();
      encoding.writeVarUint(encoder, 0);
      encoding.writeVarUint(
        encoder,
        last ? messageYjsSyncStep2 : messageYjsUpdate
      );
      encoding.writeVarUint8Array(encoder, bytes);
      this.partKey = this.track(bytes, last);
      if (last) {
        this.nextPart = undefined;
      }
      send(encoder);
    };
    this.nextPart();
    return true;
  }

  /**
   * Confirms a frame only when the server reports its exact digest as committed.
   *
   * @param payload the stateless message from the collaboration server.
   */
  received(payload: string) {
    if (!payload.startsWith(durableSyncReceiptPrefix)) {
      return;
    }
    const key = payload.slice(durableSyncReceiptPrefix.length);
    if (!this.sent.delete(key)) {
      return;
    }
    if (key.startsWith("sync:")) {
      this.handshakeConfirmed = true;
    }
    if (key === this.partKey) {
      this.partKey = undefined;
      this.nextPart?.();
    }
  }

  private startHandshake() {
    this.handshakeConfirmed = false;
    this.dirty = false;
    this.awaitingVector = false;
    this.nextPart = undefined;
    this.partKey = undefined;
  }

  private track(bytes: Uint8Array, handshake: boolean) {
    const key = `${handshake ? "sync" : "edit"}:${bytesToHex(sha256(bytes))}`;
    this.sent.add(key);
    return key;
  }
}
