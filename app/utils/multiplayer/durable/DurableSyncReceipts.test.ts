import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex } from "@noble/hashes/utils.js";
import { createEncoder, toUint8Array, writeVarUint } from "lib0/encoding";
import * as Y from "yjs";
import { writeSyncStep2, writeUpdate } from "y-protocols/sync";
import {
  durableSyncReceiptPrefix,
  readCollaborationUpdate,
} from "@shared/collaboration/durableSync";
import { DurableSyncReceipts } from "./DurableSyncReceipts";

function frame(write: (encoder: ReturnType<typeof createEncoder>) => void) {
  const encoder = createEncoder();
  writeVarUint(encoder, 0);
  write(encoder);
  return toUint8Array(encoder);
}

function receipt(message: Uint8Array) {
  const update = readCollaborationUpdate(message);
  if (!update) {
    throw new Error("Expected update");
  }
  const digest = bytesToHex(sha256(update.bytes));
  return `${durableSyncReceiptPrefix}${update.handshake ? "sync" : "edit"}:${digest}`;
}

it("requires an exact PostgreSQL receipt for the handshake and each subsequent edit", () => {
  const doc = new Y.Doc();
  const receipts = new DurableSyncReceipts();
  const handshake = frame((encoder) => writeSyncStep2(encoder, doc));
  receipts.sentFrame(handshake);
  expect(receipts.pending).toBe(true);

  doc.getText("text").insert(0, "edit");
  const edit = frame((encoder) =>
    writeUpdate(encoder, Y.encodeStateAsUpdate(doc))
  );
  receipts.sentFrame(edit);
  receipts.received(receipt(handshake));
  expect(receipts.pending).toBe(true);
  receipts.received(receipt(edit));
  expect(receipts.pending).toBe(false);
  doc.destroy();
});

it("keeps offline edits pending until the reconnect handshake is committed", () => {
  const doc = new Y.Doc();
  const receipts = new DurableSyncReceipts();
  const first = frame((encoder) => writeSyncStep2(encoder, doc));
  receipts.sentFrame(first);
  receipts.received(receipt(first));
  expect(receipts.pending).toBe(false);

  receipts.reconnect();
  doc.getText("text").insert(0, "offline");
  receipts.edited();
  const replay = frame((encoder) => writeSyncStep2(encoder, doc));
  receipts.sentFrame(replay);
  receipts.received(receipt(first));
  expect(receipts.pending).toBe(true);
  receipts.received(receipt(replay));
  expect(receipts.pending).toBe(false);
  doc.destroy();
});
