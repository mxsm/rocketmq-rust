import { usePageSnapshot } from "@/webmcp/usePageTool";

/** Mount inside the same ObjectScopeBoundary as the detail panel. */
export function ChangeDetailTool({ name, description, binding, summary }: {
  name: string;
  description: string;
  binding: string;
  summary: object;
}) {
  usePageSnapshot(name, description, binding, summary);
  return null;
}
