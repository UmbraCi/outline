import { ValidationError } from "@server/errors";
import { DocumentHelper } from "@server/models/helpers/DocumentHelper";
import { ProsemirrorHelper } from "@server/models/helpers/ProsemirrorHelper";
import type { Context } from "@server/types";
import { stageDocumentContentWrite } from "./documentContentWrite";
import { prepareProjectionForWrite } from "./projectJournal";

interface AnchorOptions {
  commentId: string;
  anchorText?: string;
  anchorNodeId?: string;
  anchorPrefix?: string;
  anchorSuffix?: string;
}

/**
 * Adds a comment mark to the current collaborative state inside the comment transaction.
 *
 * @param ctx the authorized comment writer and write transaction.
 * @param documentId the canonical id of the locked and authorized document.
 * @param options the new comment's anchor.
 */
export async function anchorDocumentComment(
  ctx: Context,
  documentId: string,
  {
    commentId,
    anchorText,
    anchorNodeId,
    anchorPrefix,
    anchorSuffix,
  }: AnchorOptions
) {
  const { transaction } = ctx;
  const userId = ctx.auth.user.id;
  const document = await prepareProjectionForWrite(documentId, transaction);
  const docState = DocumentHelper.toState(document);

  const updated = anchorText
    ? ProsemirrorHelper.applyCommentMarkByText({
        docState,
        anchorText,
        commentId,
        userId,
        prefix: anchorPrefix,
        suffix: anchorSuffix,
      })
    : anchorNodeId
      ? ProsemirrorHelper.applyCommentMarkByNode({
          docState,
          anchorNodeId,
          commentId,
          userId,
        })
      : null;
  if (!updated) {
    throw ValidationError(
      "Could not anchor comment to the provided location in the document"
    );
  }

  document.state = updated.state;
  document.content = updated.content;
  await stageDocumentContentWrite(document, docState, userId, transaction);

  // Keep the optimistic revision counter without emitting a document-edit event.
  document.revisionCount += 1;
  await document.save({
    transaction,
    silent: true,
    hooks: false,
    fields: ["state", "content", "revisionCount"],
  });
}
