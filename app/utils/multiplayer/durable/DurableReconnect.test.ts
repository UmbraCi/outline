import { MessageType } from "@hocuspocus/provider";
import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex } from "@noble/hashes/utils.js";
import * as encoding from "lib0/encoding";
import WebSocket from "ws";
import { writeSyncStep1 } from "y-protocols/sync";
import * as Y from "yjs";
import {
  durableSyncReceiptPrefix,
  readCollaborationUpdate,
} from "@shared/collaboration/durableSync";
import { DocumentValidation } from "@shared/validations";
import { CollaborationProvider } from "~/utils/multiplayer/CollaborationProvider";

import { splitSyncUpdate } from "./splitSyncUpdate";

function frame(type: MessageType, write: (encoder: encoding.Encoder) => void) {
  const encoder = encoding.createEncoder();
  encoding.writeVarUint(encoder, type);
  write(encoder);
  return new Uint8Array(encoding.toUint8Array(encoder)).buffer;
}

function connection(local: Y.Doc) {
  const provider = new CollaborationProvider({
    url: "ws://localhost",
    name: "durable",
    document: local,
    connect: false,
    durableSync: true,
    broadcast: false,
  });
  const sent: Uint8Array[] = [];
  const socket = Object.create(WebSocket.prototype);
  Object.defineProperties(socket, {
    readyState: { value: 1 },
    send: { value: (bytes: Uint8Array) => sent.push(bytes) },
    close: { value: () => undefined },
  });
  provider.webSocket = socket;
  function receive(data: ArrayBuffer) {
    provider.onMessage({ data, target: socket, type: "message" });
  }
  return { provider, receive, sent };
}

it("reconnects a restored offline draft in bounded frames and waits for the final receipt", () => {
  const local = new Y.Doc();
  const remote = new Y.Doc();
  const source = new Y.Doc();
  const text = source.getText("body");
  for (let i = 0; i < 16; i++) {
    text.insert(text.length, `[${i}]` + "雪😀".repeat(15000));
  }
  text.delete(0, 1);
  Y.applyUpdate(local, Y.encodeStateAsUpdate(source));
  const { provider, sent, receive } = connection(local);
  try {
    receive(
      frame(MessageType.Sync, (encoder) => writeSyncStep1(encoder, remote))
    );
    let count = 0;
    while (sent.length) {
      expect(sent).toHaveLength(1);
      const packet = sent.shift();
      if (!packet) {
        throw new Error("Expected a frame");
      }
      expect(packet.byteLength).toBeLessThanOrEqual(
        DocumentValidation.maxStateLength
      );
      const update = readCollaborationUpdate(packet);
      if (!update) {
        throw new Error("Expected a Yjs update");
      }
      Y.applyUpdate(remote, update.bytes);
      expect(provider.hasPendingChanges).toBe(true);
      acknowledge(packet, receive);
      count++;
    }
    expect(count).toBeGreaterThan(1);
    expect(provider.hasPendingChanges).toBe(false);
    expect(remote.getText("body").toJSON()).toBe(text.toJSON());
    expect(Y.encodeStateVector(remote)).toEqual(Y.encodeStateVector(local));
  } finally {
    provider.destroy();
    local.destroy();
    source.destroy();
    remote.destroy();
  }
});

it("sends two ordinary live edits as native updates before the first receipt arrives", () => {
  const doc = new Y.Doc();
  const { provider, sent, receive } = connection(doc);
  try {
    receive(frame(MessageType.Sync, (encoder) => writeSyncStep1(encoder, doc)));
    const handshake = sent.pop();
    if (!handshake) {
      throw new Error("Expected handshake");
    }
    acknowledge(handshake, receive);
    expect(provider.hasPendingChanges).toBe(false);
    doc.getText("body").insert(0, "a");
    doc.getText("body").insert(1, "b");
    expect(sent).toHaveLength(2);
    for (const packet of sent) {
      expect(readCollaborationUpdate(packet)?.handshake).toBe(false);
    }
    acknowledge(sent[0], receive);
    expect(provider.hasPendingChanges).toBe(true);
    expect(sent).toHaveLength(2);
    acknowledge(sent[1], receive);
    expect(provider.hasPendingChanges).toBe(false);
  } finally {
    provider.destroy();
    doc.destroy();
  }
});

function acknowledge(packet: Uint8Array, receive: (data: ArrayBuffer) => void) {
  const update = readCollaborationUpdate(packet);
  if (!update) {
    throw new Error("Expected a Yjs update");
  }
  const receipt =
    durableSyncReceiptPrefix +
    (update.handshake ? "sync:" : "edit:") +
    bytesToHex(sha256(update.bytes));
  receive(
    frame(MessageType.Stateless, (encoder) =>
      encoding.writeVarString(encoder, receipt)
    )
  );
}

it("coalesces edits during oversized replay and keeps them pending through the follow-up receipt", () => {
  const doc = new Y.Doc();
  const remote = new Y.Doc();
  const body = doc.getText("body");
  body.insert(0, "x".repeat(DocumentValidation.maxStateLength));
  const { provider, sent, receive } = connection(doc);
  try {
    const handshake = () =>
      receive(
        frame(MessageType.Sync, (encoder) => writeSyncStep1(encoder, remote))
      );
    handshake();
    for (let i = 0; i < 128; i++) {
      body.insert(body.length, "y");
    }
    expect(sent).toHaveLength(1);
    for (;;) {
      const packet = sent.shift();
      if (!packet) {
        throw new Error("No follow-up handshake");
      }
      expect(provider.hasPendingChanges).toBe(true);
      const update = readCollaborationUpdate(packet);
      if (!update) {
        break;
      }
      Y.applyUpdate(remote, update.bytes);
      acknowledge(packet, receive);
    }
    expect(sent).toHaveLength(0);
    handshake();
    expect(sent).toHaveLength(1);
    const final = readCollaborationUpdate(sent[0]);
    if (!final) {
      throw new Error("Expected final update");
    }
    Y.applyUpdate(remote, final.bytes);
    expect(remote.getText("body").toJSON()).toBe(body.toJSON());
    expect(provider.hasPendingChanges).toBe(true);
    acknowledge(sent[0], receive);
    expect(provider.hasPendingChanges).toBe(false);
  } finally {
    provider.destroy();
    doc.destroy();
    remote.destroy();
  }
});

it("stops retries and retains an indivisible value for local draft recovery", async () => {
  const doc = new Y.Doc();
  const empty = new Y.Doc();
  const value = "v".repeat(DocumentValidation.maxStateLength);
  doc.getMap("draft").set("value", value);
  const { provider, sent, receive } = connection(doc);
  try {
    const recover = vi.fn();
    provider.on("draftRecovery", recover);
    receive(
      frame(MessageType.Sync, (encoder) => writeSyncStep1(encoder, empty))
    );
    expect(recover).toHaveBeenCalledOnce();
    expect(provider.hasPendingChanges).toBe(true);
    expect(provider.shouldConnect).toBe(false);
    await provider.connect();
    expect(provider.shouldConnect).toBe(false);
    expect(
      sent.filter((packet) => readCollaborationUpdate(packet))
    ).toHaveLength(0);
    expect(doc.getMap("draft").get("value")).toBe(value);
  } finally {
    provider.destroy();
    doc.destroy();
    empty.destroy();
  }
});

it("batches small clock and delete ranges from earlier clients into bounded updates", () => {
  const local = new Y.Doc();
  const remote = new Y.Doc();
  try {
    for (let i = 0; i < 64; i++) {
      const previous = new Y.Doc();
      const text = previous.getText("body");
      text.insert(0, "ab");
      text.delete(1, 1);
      Y.applyUpdate(local, Y.encodeStateAsUpdate(previous));
      previous.destroy();
    }
    local.getText("long").insert(0, "雪".repeat(550000));
    const parts = splitSyncUpdate(Y.encodeStateAsUpdate(local));
    if (!parts) {
      throw new Error("Expected splittable draft");
    }
    expect(parts.length).toBeLessThan(10);
    for (const part of parts) {
      Y.applyUpdate(remote, part);
    }
    expect(remote.getText("body").toJSON()).toBe("a".repeat(64));
    expect(remote.getText("long").toJSON()).toBe(
      local.getText("long").toJSON()
    );
  } finally {
    local.destroy();
    remote.destroy();
  }
});
