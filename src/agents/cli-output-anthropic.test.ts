import { expect, it } from "vitest";
import { projectChatStatusEvent } from "../gateway/server-chat-live-text.js";
import { onAgentEvent, type AgentEventPayload } from "../infra/agent-events.js";
import type { CliBackendPlugin } from "../plugins/cli-backend.types.js";
import { loadBundledPluginFacade } from "../test-utils/bundled-plugin-public-surface.js";
import { createCliJsonlStreamingParser } from "./cli-output-stream.js";
import { createCliEventHandlers } from "./cli-runner/execute-events.js";
import {
  buildContext,
  buildToolTracking,
} from "./cli-runner/execute-events.tool-result-args.test-support.js";

async function loadClaudeBackend() {
  const { buildAnthropicCliBackend } = await loadBundledPluginFacade<{
    buildAnthropicCliBackend: () => CliBackendPlugin;
  }>({ pluginId: "anthropic", artifactBasename: "api.js" });
  return buildAnthropicCliBackend();
}

it("publishes one start and one completion per Claude automatic compaction", async () => {
  const backend = await loadClaudeBackend();
  const runId = "claude-auto-compaction-once";
  const handlers = createCliEventHandlers({
    context: buildContext(runId),
    toolTracking: buildToolTracking(),
    getRunState: () => ({ failed: false, error: undefined }),
  });
  const parser = createCliJsonlStreamingParser({
    backend: backend.config,
    providerId: backend.id,
    parseJsonlLifecycleEvent: backend.parseJsonlLifecycleEvent,
    onAssistantDelta: () => {},
    onCompaction: handlers.emitCliCompaction,
  });
  const phases: unknown[] = [];
  const dispose = onAgentEvent((event) => {
    if (event.runId === runId && event.stream === "compaction") {
      phases.push(event.data.phase);
    }
  });
  const status = { type: "system", subtype: "status", session_id: "session" };
  const boundary = {
    type: "system",
    subtype: "compact_boundary",
    session_id: "session",
    compact_metadata: { trigger: "auto", pre_tokens: 26_606 },
  };
  try {
    parser.push(
      [
        boundary,
        boundary,
        { ...status, status: "compacting" },
        { ...status, status: "compacting" },
        { ...status, status: "compacting" },
        { ...status, status: null, compact_result: "success" },
        boundary,
        { ...status, status: "compacting" },
        { ...status, status: "compacting" },
        { ...status, status: null, compact_result: "success" },
        boundary,
        boundary,
        { ...status, status: "compacting" },
        { ...status, status: "compacting" },
        { ...status, status: null, compact_result: "failed" },
        boundary,
        { type: "result", subtype: "success", result: "done", session_id: "session" },
      ]
        .map((frame) => JSON.stringify(frame))
        .join("\n"),
    );
    parser.finish();
  } finally {
    dispose();
  }

  expect(phases).toEqual([
    "end",
    "end",
    "start",
    "end",
    "start",
    "end",
    "end",
    "start",
    "end",
    "end",
  ]);
  expect(handlers.hasActiveCompaction()).toBe(false);
  expect(handlers.getNativeCompaction()).toEqual({
    compactionCount: 6,
    compactionTokensBefore: 26_606,
  });
});

it("ends each Claude compaction at its boundary and counts it with the reported sizes", async () => {
  const backend = await loadClaudeBackend();
  const runId = "claude-compaction-sizes";
  const handlers = createCliEventHandlers({
    context: buildContext(runId),
    toolTracking: buildToolTracking(),
    getRunState: () => ({ failed: false, error: undefined }),
  });
  const parser = createCliJsonlStreamingParser({
    backend: backend.config,
    providerId: backend.id,
    parseJsonlLifecycleEvent: backend.parseJsonlLifecycleEvent,
    onAssistantDelta: () => {},
    onCompaction: handlers.emitCliCompaction,
  });
  const ends: unknown[] = [];
  const dispose = onAgentEvent((event) => {
    if (event.runId === runId && event.stream === "compaction" && event.data.phase === "end") {
      ends.push(event.data);
    }
  });
  const status = { type: "system", subtype: "status", session_id: "session" };
  const boundary = (trigger: string, pre_tokens: number, post_tokens: number) => ({
    type: "system",
    subtype: "compact_boundary",
    session_id: "session",
    compact_metadata: { trigger, pre_tokens, post_tokens, duration_ms: 8_725 },
  });
  const stream = [
    { ...status, status: "compacting" },
    { ...status, status: null, compact_result: "success" },
    boundary("auto", 64_743, 9_874),
    { ...status, status: "compacting" },
    { ...status, status: null, compact_result: "success" },
    boundary("manual", 33_905, 6_173),
    { type: "result", subtype: "success", result: "continued after compaction" },
  ]
    .map((frame) => JSON.stringify(frame))
    .join("\n");
  try {
    parser.push(stream.slice(0, 40));
    parser.push(stream.slice(40));
    parser.finish();
  } finally {
    dispose();
  }

  expect(ends).toMatchObject([
    { completed: true, trigger: "auto", tokensBefore: 64_743, tokensAfter: 9_874 },
    { completed: true, trigger: "manual", tokensBefore: 33_905, tokensAfter: 6_173 },
  ]);
  expect(handlers.getNativeCompaction()).toEqual({
    compactionCount: 2,
    compactionTokensBefore: 33_905,
    compactionTokensAfter: 6_173,
  });
  expect(parser.getOutput()).toMatchObject({
    text: "continued after compaction",
    sessionId: "session",
  });
});

it.each([
  { error_status: 500, reason: "server_error" },
  { error_status: 401, reason: "server_error" },
  { error_status: 429, reason: "rate_limit" },
  { error_status: 529, reason: "overloaded" },
  { error_status: 408, reason: "timeout" },
  { error_status: null, reason: "timeout" },
  { error_status: 500, reason: "server_error", attempt: 12, max_retries: 15, shown: 10 },
])("shows a Claude API retry in chat: %j", async (retryCase) => {
  const { reason, shown = 3, ...fields } = retryCase;
  const backend = await loadClaudeBackend();
  const runId = "claude-api-retry";
  const handlers = createCliEventHandlers({
    context: buildContext(runId),
    toolTracking: buildToolTracking(),
    getRunState: () => ({ failed: false, error: undefined }),
  });
  const parser = createCliJsonlStreamingParser({
    backend: backend.config,
    providerId: backend.id,
    parseJsonlLifecycleEvent: backend.parseJsonlLifecycleEvent,
    onAssistantDelta: () => {},
    onCompaction: handlers.emitCliCompaction,
    onRetry: handlers.emitCliRetry,
  });
  const events: AgentEventPayload[] = [];
  const dispose = onAgentEvent((event) => {
    if (event.runId === runId) {
      events.push(event);
    }
  });
  const before = Date.now();
  try {
    parser.push(
      `${JSON.stringify({
        type: "system",
        subtype: "api_retry",
        attempt: 3,
        max_retries: 10,
        retry_delay_ms: 2_326,
        session_id: "session",
        ...fields,
      })}\n`,
    );
  } finally {
    dispose();
  }

  expect(events).toHaveLength(1);
  const [event] = events;
  expect(event).toMatchObject({
    stream: "run_status",
    data: { phase: "retrying", message: expect.stringContaining("3s") },
  });
  const status = projectChatStatusEvent(event!, { runId, sessionKey: "agent:main:main" });
  expect(status?.retry).toEqual({
    attempt: shown,
    maxAttempts: 10,
    reason,
    retryAt: expect.any(Number),
  });
  expect(status?.retry?.retryAt).toBeGreaterThanOrEqual(before + 2_326);
  expect(handlers.hasObservedCliActivity()).toBe(false);
});
