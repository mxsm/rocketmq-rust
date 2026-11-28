import { usePageSnapshot } from "@/webmcp/usePageTool";

/** Mount object tools inside the same ObjectScopeBoundary as the visible detail. */
export function WorkflowSnapshot({ name, description, binding, snapshot }: {
  name: string;
  description: string;
  binding: string;
  snapshot: object | undefined;
}) {
  usePageSnapshot(name, description, binding, snapshot);
  return null;
}
