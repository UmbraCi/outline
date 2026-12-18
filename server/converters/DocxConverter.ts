import path from "node:path";
import mammoth from "mammoth";
import env from "@server/env";
import { FileImportError } from "@server/errors";
import { traceFunction } from "@server/logging/tracing";
import ZipHelper from "@server/utils/ZipHelper";
import { BaseConverter } from "./BaseConverter";

/** Maximum number of entries a Word document may contain. */
const DOCX_MAX_ENTRIES = 5000;

/**
 * Maximum number of bytes that parts may grow by when uncompressed. Mammoth
 * holds a parsed tree of each XML part, which needs many times its size in
 * memory. Media is read for image conversion and remains subject to this
 * expansion limit.
 */
const DOCX_MAX_EXPANSION = 10 * 1024 * 1024;

/** Media parts are required to convert embedded images to data URIs. */
const DOCX_MEDIA_PATH_PREFIX = "word/media/";

/** XML and relationship parts are subject to the absolute uncompressed limit. */
const DOCX_READABLE_PART_EXTENSIONS = [".xml", ".rels"];

/** An opened archive that mammoth reads parts from. */
interface DocxArchive {
  exists(name: string): boolean;
  read(name: string, encoding?: string): Promise<Uint8Array | string>;
}

/**
 * Mammoth accepts an opened archive in place of a buffer, which its own tests
 * use, but its types do not include this input.
 */
const convertArchiveToHtml = mammoth.convertToHtml as unknown as (input: {
  file: DocxArchive;
}) => Promise<{ value: string }>;

/**
 * Converts Word (.docx) files to HTML.
 */
export class DocxConverter extends BaseConverter {
  /**
   * Convert a docx file to HTML using mammoth.
   *
   * @param content The docx file content as a Buffer.
   * @returns The HTML representation of the document.
   * @throws {FileImportError} if the file is not a readable Word document, or
   *   is too large when uncompressed.
   */
  public static async toHtml(content: Buffer | string): Promise<string> {
    if (!(content instanceof Buffer)) {
      throw FileImportError("Unsupported Word file");
    }

    const parts = await this.readParts(content);

    return traceFunction({ spanName: "convertToHtml" })(this.convertToHtml)(
      parts
    );
  }

  /**
   * Decompress parts needed by mammoth into memory. The archive is read here
   * rather than by mammoth, as mammoth does not limit or check the
   * uncompressed sizes. XML and relationship parts have an absolute byte
   * budget in addition to the expansion limit; binary parts not used by
   * mammoth are skipped.
   *
   * @param buffer The docx file content.
   * @returns The uncompressed parts, keyed by normalized path.
   * @throws {FileImportError} if the file is not a readable zip archive, or
   *   grows too large when uncompressed.
   */
  private static async readParts(buffer: Buffer): Promise<Map<string, Buffer>> {
    const parts = new Map<string, Buffer>();
    let expansion = 0;
    let totalSize = 0;
    let uncompressedSize = 0;
    let tooLarge = false;
    const maxUncompressedSize = env.DOCX_IMPORT_MAX_XML_BYTES;

    try {
      await ZipHelper.walk(
        buffer,
        async (entry) => {
          if (entry.isDirectory) {
            return;
          }

          const fileName = path.posix.normalize(entry.fileName);
          const lowerCaseFileName = fileName.toLowerCase();
          const isXmlPart = DOCX_READABLE_PART_EXTENSIONS.some((extension) =>
            lowerCaseFileName.endsWith(extension)
          );
          const isMediaPart =
            !isXmlPart && lowerCaseFileName.startsWith(DOCX_MEDIA_PATH_PREFIX);
          if (!isXmlPart && !isMediaPart) {
            return;
          }

          const remainingExpansion = DOCX_MAX_EXPANSION - expansion;
          const remainingUncompressed = maxUncompressedSize - uncompressedSize;

          // Entries can share stored data, so also bound the total bytes read.
          if (
            (isXmlPart && entry.uncompressedSize > remainingUncompressed) ||
            entry.uncompressedSize - entry.compressedSize >
              remainingExpansion ||
            totalSize + entry.uncompressedSize >
              buffer.length + DOCX_MAX_EXPANSION
          ) {
            tooLarge = true;
            throw FileImportError(
              "The Word document is too large to import when uncompressed"
            );
          }

          // The read limit also covers entries whose declared size is wrong.
          const data = await entry.readBuffer(
            isXmlPart
              ? Math.min(
                  entry.compressedSize + remainingExpansion,
                  remainingUncompressed
                )
              : entry.compressedSize + remainingExpansion
          );
          expansion += Math.max(0, data.length - entry.compressedSize);
          totalSize += data.length;
          if (isXmlPart) {
            uncompressedSize += data.length;
          }
          parts.set(fileName, data);
        },
        { maxEntries: DOCX_MAX_ENTRIES }
      );
    } catch (error) {
      if (tooLarge) {
        throw error;
      }
      throw FileImportError("The Word document could not be read");
    }

    return parts;
  }

  private static async convertToHtml(
    parts: Map<string, Buffer>
  ): Promise<string> {
    const file: DocxArchive = {
      exists: (name) => parts.has(name),
      read: async (name, encoding) => {
        const data = parts.get(name);
        if (!data) {
          throw new Error(`Missing part ${name}`);
        }
        if (encoding === "base64") {
          return data.toString("base64");
        }
        if (encoding) {
          return new TextDecoder(encoding).decode(data);
        }
        return data;
      },
    };

    try {
      const { value } = await convertArchiveToHtml({ file });
      return value;
    } catch {
      throw FileImportError("The Word document could not be read");
    }
  }
}
