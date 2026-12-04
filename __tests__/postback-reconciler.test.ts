/**
 * Button-tap reconciliation: under Unified login Meta records a button tap in
 * the conversation (as a message with the button's title) but never sends the
 * postback webhook, so the sweep has to turn those messages into postbacks.
 */

import { beforeEach, describe, expect, it, vi } from "vitest";

const { mockPrisma, queueAdd, redisSet, lookupUser, readMessages } =
  vi.hoisted(() => ({
    mockPrisma: {
      automation: { findMany: vi.fn() },
      dmLog: { findMany: vi.fn() },
      operationalEvent: { create: vi.fn() },
    },
    queueAdd: vi.fn(),
    redisSet: vi.fn(),
    lookupUser: vi.fn(),
    readMessages: vi.fn(),
  }));

vi.mock("@/lib/queue/client", () => ({
  getDMQueue: () => ({ add: queueAdd }),
  getRedisConnection: () => ({ set: redisSet }),
  POSTBACK_JOB_NAME: "process-postback",
}));
vi.mock("@/lib/instagram/provider", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/instagram/provider")>()),
  createInstagramContext: async () => ({
    provider: "META",
    accessToken: "local-test",
    instagramId: "OWNER",
    unifiedLogin: true,
  }),
  getConversationMessages: readMessages,
}));
vi.mock("@/lib/meta/client", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/meta/client")>()),
  getConversationsWithUser: lookupUser,
}));
vi.mock("@/lib/db/client", () => ({ prisma: mockPrisma }));

import {
  checkIntervalSeconds,
  payloadForTap,
  reconcilePostbacks,
  type GateCampaign,
} from "../lib/polling/postback-reconciler";

const gated: GateCampaign = {
  id: "camp1",
  requireFollow: true,
  openingDmEnabled: true,
  openingDmButtonLabel: "FOLLOWING ME?",
  followPromptButtonLabel: null,
};

describe("checkIntervalSeconds", () => {
  it("checks DMs from the last 10 minutes on every sweep", () => {
    expect(checkIntervalSeconds(0)).toBe(0);
    expect(checkIntervalSeconds(9 * 60_000)).toBe(0);
  });

  it("backs off to 2 minutes, then 10, as the DM gets older", () => {
    expect(checkIntervalSeconds(10 * 60_000)).toBe(120);
    expect(checkIntervalSeconds(119 * 60_000)).toBe(120);
    expect(checkIntervalSeconds(2 * 60 * 60_000)).toBe(600);
  });
});

describe("payloadForTap", () => {
  it("maps the opening DM button to the follow check, marked as opening", () => {
    expect(payloadForTap(gated, "FOLLOWING ME?")).toBe("followcheck:camp1:open");
  });

  it("ignores case and surrounding space", () => {
    expect(payloadForTap(gated, "  following me?  ")).toBe(
      "followcheck:camp1:open"
    );
  });

  it("maps the default follow prompt button to a plain follow check", () => {
    expect(payloadForTap(gated, "i'm following")).toBe("followcheck:camp1");
  });

  it("uses a custom follow prompt label when one is set", () => {
    const custom = { ...gated, followPromptButtonLabel: "Done!" };
    expect(payloadForTap(custom, "done!")).toBe("followcheck:camp1");
    expect(payloadForTap(custom, "i'm following")).toBeNull();
  });

  it("reveals directly from the opening button when there is no follow gate", () => {
    const open = { ...gated, requireFollow: false };
    expect(payloadForTap(open, "FOLLOWING ME?")).toBe("reveal:camp1:open");
    // Without a gate there is no follow prompt button to match.
    expect(payloadForTap(open, "i'm following")).toBeNull();
  });

  it("ignores ordinary messages and empty text", () => {
    expect(payloadForTap(gated, "hello")).toBeNull();
    expect(payloadForTap(gated, "")).toBeNull();
    expect(payloadForTap(gated, undefined)).toBeNull();
  });
});

const NOW = Date.parse("2026-12-05T01:20:00Z");
const SENT_AT = new Date("2026-12-05T01:07:00Z");

function campaignRow(overrides: Partial<GateCampaign> = {}) {
  return {
    ...gated,
    ...overrides,
    workspaceId: "ws",
    instagramAccount: {
      id: "acct",
      instagramId: "OWNER",
      username: "owner",
      accessToken: "encrypted",
      provider: "META",
      metaLogin: "UNIFIED",
      workspaceId: "ws",
      zernioAccountId: null,
    },
  };
}

describe("reconcilePostbacks", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(NOW);
    queueAdd.mockReset().mockResolvedValue({});
    redisSet.mockReset().mockResolvedValue("OK");
    lookupUser.mockReset();
    readMessages.mockReset();
    mockPrisma.operationalEvent.create.mockReset().mockResolvedValue({});
    mockPrisma.automation.findMany.mockReset().mockResolvedValue([campaignRow()]);
    mockPrisma.dmLog.findMany.mockReset().mockResolvedValue([
      { automationId: "camp1", commenterId: "USER", createdAt: SENT_AT },
    ]);
    lookupUser.mockResolvedValue([
      { id: "conv1", updated_time: "2026-12-05T01:13:00Z" },
    ]);
  });

  it("queues a postback for a tap, carrying the tap's message id", async () => {
    readMessages.mockResolvedValue([
      { id: "m_tap", created_time: "2026-12-05T01:07:30Z", message: "FOLLOWING ME?", from: { id: "USER" } },
      { id: "m_dm", created_time: "2026-12-05T01:07:00Z", message: "HEYYAAA!", from: { id: "OWNER" } },
    ]);

    await reconcilePostbacks();

    expect(queueAdd).toHaveBeenCalledTimes(1);
    expect(queueAdd).toHaveBeenCalledWith(
      "process-postback",
      {
        instagramAccountId: "OWNER",
        accountConnectionId: "acct",
        userId: "USER",
        payload: "followcheck:camp1:open",
        mid: "m_tap",
      },
      { jobId: `postback_poll_OWNER_${Buffer.from("m_tap").toString("base64url")}` }
    );
    expect(redisSet).toHaveBeenCalledWith(
      "postback-poll:seen:OWNER:m_tap", "1", "EX", expect.any(Number), "NX"
    );
  });

  it("queues each tap in the thread, oldest first", async () => {
    readMessages.mockResolvedValue([
      { id: "m2", created_time: "2026-12-05T01:13:00Z", message: "i'm following", from: { id: "USER" } },
      { id: "m1", created_time: "2026-12-05T01:07:30Z", message: "FOLLOWING ME?", from: { id: "USER" } },
    ]);

    await reconcilePostbacks();

    expect(queueAdd.mock.calls.map((c) => c[1].payload)).toEqual([
      "followcheck:camp1:open",
      "followcheck:camp1",
    ]);
  });

  it("does not queue a tap a previous sweep already queued", async () => {
    redisSet.mockImplementation(async (key: string) =>
      key.startsWith("postback-poll:seen:") ? null : "OK"
    );
    readMessages.mockResolvedValue([
      { id: "m_tap", created_time: "2026-12-05T01:07:30Z", message: "FOLLOWING ME?", from: { id: "USER" } },
    ]);

    await reconcilePostbacks();

    expect(queueAdd).not.toHaveBeenCalled();
  });

  it("ignores the owner's own messages and taps from before the DM", async () => {
    readMessages.mockResolvedValue([
      { id: "own", created_time: "2026-12-05T01:08:00Z", message: "FOLLOWING ME?", from: { id: "OWNER" } },
      { id: "old", created_time: "2026-12-04T20:00:00Z", message: "FOLLOWING ME?", from: { id: "USER" } },
      { id: "chat", created_time: "2026-12-05T01:09:00Z", message: "thanks!", from: { id: "USER" } },
    ]);

    await reconcilePostbacks();

    expect(queueAdd).not.toHaveBeenCalled();
  });

  it("only looks up people who were sent a gated DM", async () => {
    readMessages.mockResolvedValue([]);

    await reconcilePostbacks();

    expect(lookupUser).toHaveBeenCalledTimes(1);
    expect(lookupUser).toHaveBeenCalledWith(expect.anything(), "OWNER", "USER");
  });

  it("checks a recent DM every sweep, without a back-off marker", async () => {
    vi.setSystemTime(Date.parse("2026-12-05T01:12:00Z"));
    readMessages.mockResolvedValue([]);

    await reconcilePostbacks();

    expect(lookupUser).toHaveBeenCalledTimes(1);
    expect(redisSet).not.toHaveBeenCalledWith(
      expect.stringMatching(/^postback-poll:checked:/), "1", "EX", expect.any(Number), "NX"
    );
  });

  it("backs off an older DM that was checked recently", async () => {
    redisSet.mockImplementation(async (key: string) =>
      key.startsWith("postback-poll:checked:") ? null : "OK"
    );

    await reconcilePostbacks();

    expect(redisSet).toHaveBeenCalledWith(
      "postback-poll:checked:OWNER:USER", "1", "EX", 120, "NX"
    );
    expect(lookupUser).not.toHaveBeenCalled();
  });

  it("skips conversations that have not changed since the DM", async () => {
    lookupUser.mockResolvedValue([
      { id: "conv1", updated_time: "2026-12-05T00:30:00Z" },
    ]);

    await reconcilePostbacks();

    expect(readMessages).not.toHaveBeenCalled();
  });

  it("does nothing, and reads nothing, when nobody is awaiting a tap", async () => {
    mockPrisma.dmLog.findMany.mockResolvedValue([]);

    await reconcilePostbacks();

    expect(lookupUser).not.toHaveBeenCalled();
    expect(queueAdd).not.toHaveBeenCalled();
  });

  it("only looks at Unified-login META accounts with gated campaigns", async () => {
    await reconcilePostbacks();

    expect(mockPrisma.automation.findMany).toHaveBeenCalledWith(
      expect.objectContaining({
        where: {
          isActive: true,
          OR: [{ openingDmEnabled: true }, { requireFollow: true }],
          instagramAccount: { provider: "META", metaLogin: "UNIFIED" },
        },
      })
    );
  });

  it("records a failed lookup without throwing", async () => {
    lookupUser.mockRejectedValue(new Error("Graph timeout"));

    await expect(reconcilePostbacks()).resolves.toBeUndefined();

    expect(mockPrisma.operationalEvent.create).toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({ level: "WARNING" }),
      })
    );
  });
});
