import {
  HocuspocusProvider,
  type HocuspocusProviderConfiguration,
  type OutgoingMessageArguments,
} from "@hocuspocus/provider";
import { toUint8Array } from "lib0/encoding";
import { DocumentValidation } from "@shared/validations";
import { durableSyncParameter } from "@shared/collaboration/durableSync";
import { maxSyncUpdateBytes } from "~/utils/multiplayer/durable/splitSyncUpdate";
import { DurableSyncReceipts } from "~/utils/multiplayer/durable/DurableSyncReceipts";
import { Second } from "@shared/utils/time";
import Logger from "~/utils/Logger";
import type { IndexeddbPersistence } from "./IndexeddbPersistence";

/** How long a local change may await the server echo before it is unsynced. */
const unsyncedGracePeriod = 2 * Second.ms;

/** The part of local persistence the provider relies on. */
type LocalProvider = Pick<IndexeddbPersistence, "stopped" | "onStop">;

export type CollaborationProviderConfiguration =
  HocuspocusProviderConfiguration & {
    /** Local persistence for the same document, if available. */
    localProvider?: LocalProvider;

    durableSync?: boolean;
  };

/** The state of the connection to the collaboration server. */
export type ConnectionStatus =
  | "connecting"
  | "connected"
  | "disconnected"
  | void;

/** Emitted when the connection status changes. */
export interface ConnectionStatusEvent {
  status: ConnectionStatus;
}

/** Emitted for incoming, outgoing and close messages of the connection. */
export interface ConnectionMessageEvent {
  message: string;
  event: Event & {
    code?: number;
  };
}

export interface SyncStateEvent {
  /** Whether there are local edits the server has not confirmed. */
  hasUnsyncedChanges: boolean;
  /** Whether edits are also stored in the browser, so they survive a reload. */
  hasLocalPersistence: boolean;
}

/**
 * A Hocuspocus provider that also tracks whether local edits have reached the
 * server, and emits a "syncStateChange" event whenever that changes.
 */
export class CollaborationProvider extends HocuspocusProvider {
  constructor(configuration: CollaborationProviderConfiguration) {
    const { localProvider, durableSync, ...rest } = configuration;
    super(
      durableSync
        ? {
            ...rest,
            parameters: { ...rest.parameters, [durableSyncParameter]: "1" },
          }
        : rest
    );
    if (durableSync) {
      const receipts = new DurableSyncReceipts();
      this.receipts = receipts;
      this.on(
        "outgoingMessage",
        ({ message }: { message: { toUint8Array: () => Uint8Array } }) => {
          receipts.sentFrame(message.toUint8Array());
          this.updateSyncState();
        }
      );
      this.on("stateless", ({ payload }: { payload: string }) => {
        receipts.received(payload);
        receipts.requestVectorIfDirty(() => this.forceSync());
        this.updateSyncState();
      });
      this.on("close", () => {
        receipts.reconnect();
        this.updateSyncState();
      });
    }
    this.localProvider = localProvider;
    this.localPersistence = !!localProvider && !localProvider.stopped;
    this.stopLocalProviderListener = localProvider?.onStop(() =>
      this.setLocalPersistence(false)
    );

    this.document.on("update", this.handleDocumentUpdate);
    this.on("synced", this.handleSynced);
    this.updateSyncState();
  }

  /** Whether there are local edits the server has not confirmed. */
  get hasPendingChanges(): boolean {
    return this.syncState.hasUnsyncedChanges;
  }

  /** Whether edits are also stored in the browser, so they survive a reload. */
  get hasLocalPersistence(): boolean {
    return this.localPersistence;
  }

  /**
   * Tracks the native handshake reply, whose bytes are provided in the encoder
   * rather than on the outgoing message object emitted by the provider.
   *
   * @param Message the native provider message constructor.
   * @param args the arguments for encoding the message.
   * @param broadcast whether the provider should notify other browser tabs.
   */
  send(
    Message: Parameters<HocuspocusProvider["send"]>[0],
    args: Partial<OutgoingMessageArguments>,
    broadcast?: boolean
  ) {
    const receipts = this.receipts;
    if (receipts && this.webSocket?.readyState === 1) {
      // Coalesce edits only during replay or its follow-up handshake.
      if (
        args.update &&
        (receipts.deferLiveEdits || args.update.byteLength > maxSyncUpdateBytes)
      ) {
        receipts.edited();
        receipts.requestVectorIfDirty(() => this.forceSync());
        this.updateSyncState();
        return;
      }
      if (args.encoder) {
        const frame = toUint8Array(args.encoder);
        if (frame.byteLength > DocumentValidation.maxStateLength) {
          if (
            !receipts.sendLargeHandshake(frame, (encoder) =>
              super.send(Message, { encoder })
            )
          ) {
            this.requiresDraftRecovery = true;
            this.disconnect();
            this.emit("draftRecovery");
          }
          this.updateSyncState();
          return;
        }
        receipts.sentFrame(frame);
        this.updateSyncState();
      }
    }
    super.send(Message, args, broadcast);
  }

  /** Whether an indivisible value requires recovery from the local editor. */
  requiresDraftRecovery = false;

  /** Stops automatic retries for a draft which cannot fit the protocol. */
  async connect() {
    if (this.requiresDraftRecovery) {
      return;
    }
    return super.connect();
  }

  /** Durable receipts and updates must come from the authenticated socket. */
  subscribeToBroadcastChannel() {
    if (!this.configuration.parameters[durableSyncParameter]) {
      super.subscribeToBroadcastChannel();
    }
  }

  onMessage(event: Parameters<HocuspocusProvider["onMessage"]>[0]) {
    if (this.receipts && !Object.is(event.target, this.webSocket)) {
      return;
    }
    super.onMessage(event);
    this.updateSyncState();
  }

  /**
   * Refreshes sync state after an update from another browser tab is processed.
   *
   * @param data the incoming broadcast message.
   */
  broadcastChannelSubscriber(data: ArrayBuffer) {
    super.broadcastChannelSubscriber(data);
    // The base constructor can receive broadcasts before our fields are set.
    if (this.syncState) {
      this.updateSyncState();
    }
  }

  destroy() {
    this.clearUnsyncedTimeout();
    this.stopLocalProviderListener?.();
    this.document.off("update", this.handleDocumentUpdate);
    super.destroy();
  }

  private receipts?: DurableSyncReceipts;

  private localProvider?: LocalProvider;

  private localPersistence: boolean;

  private stopLocalProviderListener?: () => void;

  /** The last state reported to listeners. */
  private syncState: SyncStateEvent = {
    hasUnsyncedChanges: false,
    hasLocalPersistence: true,
  };

  /** Whether an edit was made since the server last confirmed a full sync. */
  private editedSinceSync = false;

  /** Whether the server has confirmed a full sync since the provider was created. */
  private hasSyncedOnce = false;

  private unsyncedTimeout?: ReturnType<typeof setTimeout>;

  private handleDocumentUpdate = (_update: Uint8Array, origin: unknown) => {
    // Native outgoing messages are emitted from an earlier Y.Doc listener.
    // Only mark an edit separately when it could not be sent.
    if (this.receipts && origin !== this && this.webSocket?.readyState !== 1) {
      this.receipts.edited();
    }
    if (origin !== this && origin !== this.localProvider) {
      this.editedSinceSync = true;
    }
    this.updateSyncState();
  };

  // The sync handshake delivers every local edit, so the inherited count only
  // covers edits made from here on. It would otherwise keep counting edits
  // made while reconnecting, which are never echoed individually.
  private handleSynced = ({ state }: { state: boolean }) => {
    Logger.debug("collaboration", "synced", {
      state,
      unsyncedChanges: this.unsyncedChanges,
      editedSinceSync: this.editedSinceSync,
    });
    if (state) {
      this.unsyncedChanges = 0;
      this.hasSyncedOnce = true;
    }
    this.updateSyncState();
  };

  // While synced the inherited count is reliable, as the server echoes every
  // update back. Otherwise fall back to whether an edit was made since the
  // last confirmed sync.
  private updateSyncState = () => {
    if (this.receipts) {
      this.emitSyncState(this.receipts.pending);
      return;
    }
    if (this.synced && !this.hasUnsyncedChanges) {
      this.editedSinceSync = false;
    }
    const hasUnsyncedChanges = this.computeUnsyncedChanges();

    // A connected server echoes each update within milliseconds, so only
    // report changes as unsynced once they have been pending for a while.
    if (hasUnsyncedChanges && this.synced) {
      this.unsyncedTimeout ??= setTimeout(() => {
        this.unsyncedTimeout = undefined;
        this.emitSyncState(this.computeUnsyncedChanges());
      }, unsyncedGracePeriod);
      return;
    }
    this.clearUnsyncedTimeout();
    this.emitSyncState(hasUnsyncedChanges);
  };

  private computeUnsyncedChanges() {
    if (this.synced) {
      return this.hasUnsyncedChanges;
    }
    // Edits before the first sync are kept locally and are mostly load repairs.
    if (!this.hasSyncedOnce && this.localPersistence) {
      return false;
    }
    return this.editedSinceSync;
  }

  private emitSyncState(hasUnsyncedChanges: boolean) {
    const next: SyncStateEvent = {
      hasUnsyncedChanges,
      hasLocalPersistence: this.localPersistence,
    };
    if (
      next.hasUnsyncedChanges === this.syncState.hasUnsyncedChanges &&
      next.hasLocalPersistence === this.syncState.hasLocalPersistence
    ) {
      return;
    }
    this.syncState = next;
    Logger.debug("collaboration", "sync state", next);
    this.emit("syncStateChange", next);
  }

  private setLocalPersistence(value: boolean) {
    this.localPersistence = value;
    this.updateSyncState();
  }

  private clearUnsyncedTimeout() {
    if (this.unsyncedTimeout !== undefined) {
      clearTimeout(this.unsyncedTimeout);
      this.unsyncedTimeout = undefined;
    }
  }
}
