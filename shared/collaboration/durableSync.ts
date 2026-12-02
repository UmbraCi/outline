import { createDecoder, readVarUint, readVarUint8Array } from "lib0/decoding";
import { messageYjsSyncStep2, messageYjsUpdate } from "y-protocols/sync";

export const durableSyncParameter = "durableSync";
export const durableSyncReceiptPrefix = "outline:durable-receipt:";

const serverBroadcastMessageType = 6;

/**
 * Determines whether a collaboration frame uses Hocuspocus's server-only
 * broadcast type.
 *
 * @param frame the Hocuspocus frame.
 * @returns true when the frame must not originate from a client.
 */
export function isServerBroadcastFrame(
  frame: Uint8Array | ArrayBuffer
): boolean {
  const bytes = frame instanceof Uint8Array ? frame : new Uint8Array(frame);
  if (!bytes.byteLength) {
    return false;
  }
  return readVarUint(createDecoder(bytes)) === serverBroadcastMessageType;
}

/**
 * Identifies a Yjs update inside a native Hocuspocus sync frame.
 *
 * @param frame the Hocuspocus frame.
 * @returns the update and whether it belongs to the sync handshake, if present.
 */
export function readCollaborationUpdate(
  frame: Uint8Array | ArrayBuffer
): { bytes: Uint8Array; handshake: boolean } | undefined {
  const bytes = frame instanceof Uint8Array ? frame : new Uint8Array(frame);
  if (!bytes.byteLength) {
    return;
  }
  const decoder = createDecoder(bytes);
  const messageType = readVarUint(decoder);

  // Hocuspocus uses 0 for Sync and 4 for SyncReply.
  if (messageType !== 0 && messageType !== 4) {
    return;
  }

  const kind = readVarUint(decoder);
  if (kind === messageYjsSyncStep2 || kind === messageYjsUpdate) {
    return {
      bytes: readVarUint8Array(decoder),
      handshake: kind === messageYjsSyncStep2,
    };
  }
  return undefined;
}
