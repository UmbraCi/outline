import { Redis } from "@hocuspocus/extension-redis";
import {
  OutgoingMessage,
  type afterLoadDocumentPayload,
  type onAwarenessUpdatePayload,
} from "@hocuspocus/server";
import { toError } from "@shared/utils/error";
import Logger from "@server/logging/Logger";

/** Keeps cross-instance presence without using Redis to store collaborative state. */
export class JournalAwarenessRedis extends Redis {
  /**
   * Starts presence discovery independently of room admission.
   *
   * @param payload the room that was loaded from PostgreSQL.
   */
  async afterLoadDocument({
    documentName,
    document,
  }: afterLoadDocumentPayload) {
    this.documents.set(documentName, document);
    const { prefix, identifier } = this.configuration;
    const channel = `${prefix}:${documentName}`;
    void this.sub
      .psubscribe(`${channel}:*`)
      .then(async () => {
        if (this.documents.get(documentName) === document) {
          const query = new OutgoingMessage().writeQueryAwareness();
          await this.pub.publishBuffer(
            `${channel}:${identifier.replace(/:/g, "")}`,
            Buffer.from(query.toUint8Array())
          );
        }
      })
      .catch((error: unknown) => {
        Logger.warn("Unable to subscribe to collaboration presence", {
          documentId: documentName,
          message: toError(error).message,
        });
      });
  }

  /** PostgreSQL catch-up delivers document changes by sequence. */
  async onChange() {}

  /** There is no snapshot to lock in Redis when a room unloads. */
  async onStoreDocument() {}

  /** Closes both presence connections without waiting for Redis to recover. */
  async onDestroy() {
    this.sub.disconnect();
    this.pub.disconnect();
  }

  /**
   * Publishes online presence without turning a Redis outage into a socket failure.
   *
   * @param payload the room's awareness change.
   */
  async onAwarenessUpdate(payload: onAwarenessUpdatePayload) {
    try {
      return await super.onAwarenessUpdate(payload);
    } catch (error) {
      Logger.warn("Unable to publish collaboration presence", {
        documentId: payload.documentName,
        message: toError(error).message,
      });
      return 0;
    }
  }
}
