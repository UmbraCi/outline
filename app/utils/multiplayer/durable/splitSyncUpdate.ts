import * as encoding from "lib0/encoding";
import * as Y from "yjs";
import { DocumentValidation } from "@shared/validations";

type Struct = ReturnType<typeof Y.decodeUpdate>["structs"][number];

/** Payload budget at the socket limit: two tags and a three-byte varuint length. */
export const maxSyncUpdateBytes = DocumentValidation.maxStateLength - 5;

/**
 * Divides an oversized native Yjs V1 update at CRDT boundaries. Deletions go
 * first so an intermediate state cannot redisplay content the author deleted.
 * Decoding creates detached structs and never changes the editor's document.
 *
 * @param bytes the update from the native handshake or a live transaction.
 * @returns independently decodable updates, or undefined for an indivisible value.
 */
export function splitSyncUpdate(bytes: Uint8Array): Uint8Array[] | undefined {
  const { structs, ds } = Y.decodeUpdate(bytes);
  const deletions: Uint8Array[] = [];
  const parts: Uint8Array[] = [];

  // A V1 delete section uses at most two eight-byte varuints per range.
  const rangesPerPart = Math.floor((maxSyncUpdateBytes - 32) / 16);
  for (const [client, ranges] of ds.clients) {
    for (let i = 0; i < ranges.length; i += rangesPerPart) {
      const encoder = new Y.UpdateEncoderV1();
      const group = ranges.slice(i, i + rangesPerPart);
      encoding.writeVarUint(encoder.restEncoder, 0);
      encoding.writeVarUint(encoder.restEncoder, 1);
      encoder.writeClient(client);
      encoding.writeVarUint(encoder.restEncoder, group.length);
      for (const { clock, len } of group) {
        encoder.writeDsClock(clock);
        encoder.writeDsLen(len);
      }
      deletions.push(encoder.toUint8Array());
    }
  }

  // V1 stores one contiguous clock range per client.
  for (let start = 0; start < structs.length;) {
    let end = start + 1;
    while (
      end < structs.length &&
      structs[end].id.client === structs[start].id.client
    ) {
      end++;
    }
    if (!appendStructs(structs.slice(start, end), parts)) {
      return undefined;
    }
    start = end;
  }
  return packUpdates(deletions).concat(packUpdates(parts));
}

// Old client IDs each have a clock range. Pack small ranges together so a
// document with many former editors does not require one round trip per ID.
function packUpdates(parts: Uint8Array[]) {
  const result: Uint8Array[] = [];
  for (let start = 0; start < parts.length;) {
    let end = start + 1;
    let size = parts[start].byteLength;
    while (
      end < parts.length &&
      size + parts[end].byteLength <= maxSyncUpdateBytes
    ) {
      size += parts[end++].byteLength;
    }
    if (end === start + 1) {
      result.push(parts[start]);
    } else {
      const merged = Y.mergeUpdates(parts.slice(start, end));
      if (merged.byteLength <= maxSyncUpdateBytes) {
        result.push(merged);
      } else {
        for (let i = start; i < end; i++) {
          result.push(parts[i]);
        }
      }
    }
    start = end;
  }
  return result;
}

function appendStructs(structs: Struct[], parts: Uint8Array[]): boolean {
  const first = structs[0];
  const encoder = new Y.UpdateEncoderV1();
  encoding.writeVarUint(encoder.restEncoder, 1);
  encoding.writeVarUint(encoder.restEncoder, structs.length);
  encoder.writeClient(first.id.client);
  encoding.writeVarUint(encoder.restEncoder, first.id.clock);
  for (const struct of structs) {
    struct.write(encoder, 0);
  }
  encoding.writeVarUint(encoder.restEncoder, 0);
  if (encoding.length(encoder.restEncoder) <= maxSyncUpdateBytes) {
    parts.push(encoder.toUint8Array());
    return true;
  }

  if (structs.length > 1) {
    const middle = Math.floor(structs.length / 2);
    return (
      appendStructs(structs.slice(0, middle), parts) &&
      appendStructs(structs.slice(middle), parts)
    );
  }
  if (!(first instanceof Y.Item) || first.length < 2) {
    return false;
  }

  // Yjs can merge adjacent offline inserts into one Item. Keep its original
  // IDs and links on both halves, including UTF-16 surrogate pairs.
  let offset = Math.floor(first.length / 2);
  if (
    first.content instanceof Y.ContentString &&
    /[\uDC00-\uDFFF]/u.test(first.content.str.charAt(offset))
  ) {
    offset++;
  }
  if (offset === first.length) {
    return false;
  }
  const rightContent = first.content.splice(offset);
  const { client, clock } = first.id;
  first.length = offset;
  const right = new Y.Item(
    Y.createID(client, clock + offset),
    null,
    Y.createID(client, clock + offset - 1),
    null,
    first.rightOrigin,
    first.parent,
    first.parentSub,
    rightContent
  );
  return appendStructs([first], parts) && appendStructs([right], parts);
}
