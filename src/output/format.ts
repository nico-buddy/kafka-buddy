import stringWidth from "string-width";
import type { ResolvedFormat, SuccessEnvelope } from "./envelope";

export interface RenderOptions {
  maxColWidth: number;
}

export function renderSuccess(
  envelope: SuccessEnvelope,
  format: ResolvedFormat,
  options: RenderOptions
): string {
  if (format === "json") return JSON.stringify(envelope, null, 2);

  if (Array.isArray(envelope.checks)) return renderDoctor(envelope.checks, envelope.healthy === true);
  if (Array.isArray(envelope.messages)) return renderMessages(envelope, options);
  if (Array.isArray(envelope.topics)) return renderTopics(envelope.topics as Array<Record<string, unknown>>, options);
  if (Array.isArray(envelope.groups)) return renderGroups(envelope.groups as Array<Record<string, unknown>>, options);
  if (Array.isArray(envelope.profiles)) {
    return renderProfiles(envelope.profiles as Array<Record<string, unknown>>, options);
  }
  if (envelope.topic && typeof envelope.topic === "object") return renderTopic(envelope.topic as Record<string, unknown>, options);
  if (envelope.group && typeof envelope.group === "object") return renderGroup(envelope.group as Record<string, unknown>, options);
  if (envelope.cluster && typeof envelope.cluster === "object") return renderCluster(envelope.cluster as Record<string, unknown>);
  if (envelope.produced) return renderProduced(envelope.produced as Array<Record<string, unknown>>);

  return JSON.stringify(envelope, null, 2);
}

function renderDoctor(checks: Array<Record<string, unknown>>, healthy: boolean): string {
  const rows = checks.map((c) => [String(c.check ?? ""), String(c.status ?? ""), String(c.detail ?? "")]);
  return `${renderTable(["CHECK", "STATUS", "DETAIL"], rows, Number.MAX_SAFE_INTEGER)}\n\n${
    healthy ? "All checks passed." : "Some checks failed."
  }`;
}

function renderMessages(envelope: SuccessEnvelope, options: RenderOptions): string {
  const messages = envelope.messages as Array<Record<string, unknown>>;
  const headers = ["#", "PARTITION", "OFFSET", "TIMESTAMP", "KEY", "VALUE"];
  const rows = messages.map((m, i) => [
    String(i + 1),
    String(m.partition ?? ""),
    String(m.offset ?? ""),
    String(m.timestamp ?? ""),
    String(m.key ?? ""),
    String(m.value ?? ""),
  ]);
  if (rows.length === 0) return `${renderTable(headers, [], options.maxColWidth)}\n(no messages)`;
  const meta = [
    `topic: ${String(envelope.topicName ?? "")}  count: ${rows.length}`,
    `from: ${String(envelope.readFrom ?? "")}  timeout: ${String(envelope.timeoutMs ?? "")}ms`,
  ].join("\n");
  return `${renderTable(headers, rows, options.maxColWidth)}\n${meta}`;
}

function renderTopics(topics: Array<Record<string, unknown>>, options: RenderOptions): string {
  const headers = ["TOPIC", "PARTITIONS", "REPLICAS", "UNDER-REPLICATED"];
  const rows = topics.map((t) => [
    String(t.name ?? ""),
    String(t.partitions ?? ""),
    String(t.replicationFactor ?? ""),
    String(t.underReplicatedPartitions ?? 0),
  ]);
  if (rows.length === 0) return `${renderTable(headers, [], options.maxColWidth)}\n(no topics)`;
  return renderTable(headers, rows, options.maxColWidth);
}

function renderGroups(groups: Array<Record<string, unknown>>, options: RenderOptions): string {
  const headers = ["GROUP", "STATE", "MEMBERS", "PROTOCOL"];
  const rows = groups.map((g) => [
    String(g.groupId ?? ""),
    String(g.state ?? ""),
    String(g.members ?? ""),
    String(g.protocolType ?? ""),
  ]);
  if (rows.length === 0) return `${renderTable(headers, [], options.maxColWidth)}\n(no groups)`;
  return renderTable(headers, rows, options.maxColWidth);
}

function renderProfiles(profiles: Array<Record<string, unknown>>, options: RenderOptions): string {
  const headers = ["PROFILE", "BROKERS", "SASL", "SSL", "PERMISSIONS"];
  const rows = profiles.map((p) => [
    String(p.name ?? ""),
    Array.isArray(p.brokers) ? (p.brokers as unknown[]).join(",") : "",
    String(p.saslMechanism ?? "-"),
    p.ssl ? "yes" : "no",
    String(p.permissions ?? ""),
  ]);
  if (rows.length === 0) return "(no profiles)";
  return renderTable(headers, rows, options.maxColWidth);
}

function renderTopic(topic: Record<string, unknown>, options: RenderOptions): string {
  const lines = [
    `name: ${String(topic.name ?? "")}`,
    `partitions: ${String(topic.partitions ?? "")}  replicas: ${String(topic.replicationFactor ?? "")}`,
  ];
  const partitions = Array.isArray(topic.partitionDetails) ? topic.partitionDetails as Array<Record<string, unknown>> : [];
  if (partitions.length > 0) {
    const rows = partitions.map((p) => [
      String(p.partition ?? ""),
      String(p.leader ?? ""),
      Array.isArray(p.replicas) ? (p.replicas as unknown[]).join(",") : "",
      Array.isArray(p.isr) ? (p.isr as unknown[]).join(",") : "",
    ]);
    lines.push("", renderTable(["PARTITION", "LEADER", "REPLICAS", "ISR"], rows, options.maxColWidth));
  }
  const configs = topic.configs && typeof topic.configs === "object" ? topic.configs as Record<string, unknown> : {};
  const entries = Object.entries(configs).filter(([, value]) => value !== undefined);
  if (entries.length > 0) {
    lines.push("", renderTable(["CONFIG", "VALUE"], entries.map(([key, value]) => [key, String(value)]), options.maxColWidth));
  }
  return lines.join("\n");
}

function renderGroup(group: Record<string, unknown>, options: RenderOptions): string {
  const lines = [
    `group: ${String(group.groupId ?? "")}  state: ${String(group.state ?? "")}`,
    `protocol: ${String(group.protocol ?? "")} (${String(group.protocolType ?? "")})`,
  ];
  const members = Array.isArray(group.members) ? group.members as Array<Record<string, unknown>> : [];
  if (members.length > 0) {
    lines.push("", renderTable(
      ["MEMBER", "CLIENT", "HOST", "ASSIGNMENT"],
      members.map((m) => [
        String(m.memberId ?? ""),
        String(m.clientId ?? ""),
        String(m.clientHost ?? ""),
        Array.isArray(m.assignment) ? (m.assignment as unknown[]).join(",") : "",
      ]),
      options.maxColWidth
    ));
  }
  const offsets = Array.isArray(group.offsets) ? group.offsets as Array<Record<string, unknown>> : [];
  if (offsets.length > 0) {
    lines.push("", renderTable(
      ["TOPIC", "PARTITION", "CURRENT", "LOG-END", "LAG"],
      offsets.map((o) => [
        String(o.topic ?? ""),
        String(o.partition ?? ""),
        String(o.currentOffset ?? "-"),
        String(o.logEndOffset ?? ""),
        String(o.lag ?? "-"),
      ]),
      options.maxColWidth
    ));
  }
  return lines.join("\n");
}

function renderCluster(cluster: Record<string, unknown>): string {
  const brokers = Array.isArray(cluster.brokers) ? cluster.brokers as Array<Record<string, unknown>> : [];
  return [
    `clusterId: ${String(cluster.clusterId ?? "")}  controller: ${String(cluster.controller ?? "")}`,
    ...brokers.map((b) => `broker ${String(b.nodeId ?? "")}: ${String(b.host ?? "")}:${String(b.port ?? "")}`),
  ].join("\n");
}

function renderProduced(rows: Array<Record<string, unknown>>): string {
  return rows.map((r) => `produced partition=${String(r.partition ?? "")} offset=${String(r.offset ?? "")}`).join("\n");
}

function renderTable(headers: string[], rows: string[][], maxColWidth: number): string {
  const normalize = (cell: string): string => String(cell ?? "").replace(/[\r\n\t]+/g, " ");
  const cleanHeaders = headers.map(normalize);
  const cleanRows = rows.map((row) => row.map(normalize));
  const widths = cleanHeaders.map((header, index) => {
    const contentWidth = Math.max(
      displayWidth(header),
      ...cleanRows.map((row) => displayWidth(row[index] ?? ""))
    );
    return Math.max(1, Math.min(contentWidth, maxColWidth));
  });
  const lines = [formatRow(cleanHeaders, widths), formatRow(widths.map((w) => "-".repeat(w)), widths)];
  for (const row of cleanRows) lines.push(formatRow(row, widths));
  return lines.join("\n");
}

function formatRow(cells: string[], widths: number[]): string {
  return cells
    .map((cell, i) => {
      const text = clip(String(cell ?? ""), widths[i]);
      return text + " ".repeat(Math.max(0, widths[i] - displayWidth(text)));
    })
    .join("  ")
    .replace(/\s+$/, "");
}

function clip(text: string, maxWidth: number): string {
  if (displayWidth(text) <= maxWidth) return text;
  if (maxWidth <= 1) return "…";
  let result = "";
  let used = 0;
  for (const ch of Array.from(text)) {
    const width = displayWidth(ch);
    if (used + width > maxWidth - 1) break;
    result += ch;
    used += width;
  }
  return `${result}…`;
}

function displayWidth(text: string): number {
  return stringWidth(text);
}
