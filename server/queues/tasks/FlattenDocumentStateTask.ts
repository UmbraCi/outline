import { BaseTask } from "./base/BaseTask";

interface Props {
  /** The document ID to flatten. */
  documentId: string;
  /** The user that the notification to the collaboration server is from. */
  actorId: string;
}

/**
 * Drains flattening jobs queued before the journal replaced snapshots.
 */
export default class FlattenDocumentStateTask extends BaseTask<Props> {
  public async perform() {}

  protected jobId({ documentId }: Props) {
    return `flatten-document-state:${documentId}`;
  }
}
