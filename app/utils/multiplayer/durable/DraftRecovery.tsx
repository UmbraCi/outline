import { useState } from "react";
import { useTranslation } from "react-i18next";
import * as Y from "yjs";
import { ProsemirrorHelper } from "~/models/helpers/ProsemirrorHelper";
import { download } from "~/utils/download";

interface Props {
  doc: Y.Doc;
  id: string;
  canDownload: () => Promise<boolean>;
}

/**
 * Recovers a draft containing an indivisible value above the socket limit.
 *
 * @param props the local document and its download permission check.
 * @returns the draft recovery controls.
 */
export function DraftRecovery({ doc, id, canDownload }: Props) {
  const { t } = useTranslation();
  const [error, setError] = useState("");
  async function handleDownload(format: "md" | "yjs") {
    try {
      if (!(await canDownload())) {
        setError(t("You do not have permission to download this document."));
        return;
      }
      if (format === "yjs") {
        download(
          new Blob([Uint8Array.from(Y.encodeStateAsUpdate(doc))]),
          `${id}-draft.yjs`
        );
      } else {
        const markdown = ProsemirrorHelper.yDocToMarkdown(doc);
        download(markdown, `${id}-draft.md`, "text/markdown;charset=utf-8");
      }
      setError("");
    } catch {
      setError(
        t(
          "The draft could not be downloaded. Keep this tab open and try again."
        )
      );
    }
  }
  return (
    <section aria-label={t("Recover local draft")}>
      <p>
        {t(
          "An item in this draft is too large to sync. Keep this tab open until you have recovered your changes."
        )}
      </p>
      <button type="button" onClick={() => void handleDownload("md")}>
        {t("Download draft as Markdown")}
      </button>
      <button type="button" onClick={() => void handleDownload("yjs")}>
        {t("Download full Yjs draft")}
      </button>
      {error && <p role="alert">{error}</p>}
    </section>
  );
}
