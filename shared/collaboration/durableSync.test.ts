import { OutgoingMessage } from "@hocuspocus/server";
import { createEncoder, toUint8Array, writeVarUint } from "lib0/encoding";
import * as Y from "yjs";
import { writeUpdate } from "y-protocols/sync";
import { isServerBroadcastFrame, readCollaborationUpdate } from "./durableSync";

function collaborationFrame(
  write: (encoder: ReturnType<typeof createEncoder>) => void
) {
  const encoder = createEncoder();
  writeVarUint(encoder, 0);
  write(encoder);
  return toUint8Array(encoder);
}

it("decodes an ordinary collaboration update", () => {
  const document = new Y.Doc();
  document.getText("text").insert(0, "edit");
  const update = Y.encodeStateAsUpdate(document);
  const frame = collaborationFrame((encoder) => writeUpdate(encoder, update));

  expect(readCollaborationUpdate(frame)?.bytes).toEqual(update);
  expect(isServerBroadcastFrame(frame)).toBe(false);
  document.destroy();
});

it("identifies the server-only broadcast type", () => {
  const frame = new OutgoingMessage()
    .writeBroadcastStateless("server-only")
    .toUint8Array();

  expect(isServerBroadcastFrame(frame)).toBe(true);
  expect(readCollaborationUpdate(frame)).toBeUndefined();
});
