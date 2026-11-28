/** Mirrors the read roles for Fleet, governance, DR and FinOps in the Control Plane. */
export function canReadEnterprise(
  session: { roles: string[] } | undefined, domain: "fleet" | "dr" | "finops" = "fleet",
) {
  return session?.roles.some((role) =>
    ["diagnose", "rocketmq:diagnose", "operator", "approver"].includes(role) ||
    (domain !== "dr" && role === "model-governance") ||
    (domain === "finops" && role === "finops"));
}
