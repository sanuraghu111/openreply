/**
 * Button-tap reconciliation (polling stand-in for missing postback webhooks).
 *
 * Under Unified login, Meta delivers `comments` webhooks but, for apps without
 * Advanced Access, never delivers `messages` / `messaging_postbacks`, even when
 * every field is subscribed (upstream issues #138 and #141). The opening DM and
 * the follow prompt still go out, but a tap on their button never reaches
 * /api/webhook, so the reveal never sends.
 *
 * The taps are not lost, though: the Conversations API shows each one within
 * seconds, as a message from the user whose text is the button's title. This
 * sweep reads those conversations and turns each tap it finds into the same
 * POSTBACK job a webhook would have queued. Everything after that (follow
 * check, re-checks, reveal, follow-up, quota, durable send claim) is the
 * worker's existing processPostback, unchanged.
 *
 * It stays narrow on purpose:
 *   - only META accounts connected through Unified login (Instagram Login and
 *     Zernio accounts receive postback webhooks),
 *   - only active campaigns with an opening DM button or a follow gate,
 *   - only people who got a DM from such a campaign in the last 24 hours
 *     (Instagram's standard messaging window),
 *   - only conversations updated since that DM.
 *
 * Duplicates are stopped twice. A Redis marker per tap message id means a tap
 * is queued once, however many sweeps see it. And the tap's message id is the
 * job's `mid`, which processPostback folds into its durable send claim, so even
 * a re-queued tap (or the same tap later arriving by webhook) cannot send twice.
 *
 * Known edge: a user who TYPES a button's exact title is treated as tapping it.
 * That only ever re-runs the step the button itself would have run.
 */

import { prisma } from "@/lib/db/client";
import {
  getDMQueue,
  getRedisConnection,
  POSTBACK_JOB_NAME,
} from "@/lib/queue/client";
import {
  createInstagramContext,
  getConversationMessages,
  MetaApiError,
  type InstagramContext,
} from "@/lib/instagram/provider";
import { getConversationsWithUser } from "@/lib/meta/client";

export const DEFAULT_FOLLOW_PROMPT_BUTTON_LABEL = "i'm following";

// Instagram's standard messaging window: a reply after this cannot be sent.
const WINDOW_MS = 24 * 60 * 60 * 1000;
// Allowance for clock skew between our DmLog timestamps and Meta's.
const SKEW_MS = 2 * 60 * 1000;
// Upper bound on people looked up per account per sweep.
const MAX_THREADS_PER_SWEEP = Number(
  process.env.POSTBACK_POLL_MAX_THREADS ?? 40
);

/**
 * How long to leave someone before looking at their conversation again, by
 * how long ago they got their DM. Most taps come within minutes, so recent
 * DMs are checked every sweep; older ones back off, which keeps a busy day of
 * commenters inside Meta's rate limits. 0 means every sweep.
 */
export function checkIntervalSeconds(sinceDmMs: number): number {
  if (sinceDmMs < 10 * 60 * 1000) return 0;
  if (sinceDmMs < 2 * 60 * 60 * 1000) return 120;
  return 600;
}
// How long a seen-tap marker is kept: longer than the messaging window.
const SEEN_TTL_SECONDS = 48 * 60 * 60;

export interface GateCampaign {
  id: string;
  requireFollow: boolean;
  openingDmEnabled: boolean;
  openingDmButtonLabel: string | null;
  followPromptButtonLabel: string | null;
}

function normalize(text: string): string {
  return text.trim().toLowerCase();
}

/**
 * The postback payload a tap with this text stands for, or null if the text is
 * not one of the campaign's button titles. Mirrors the payloads the worker puts
 * on the buttons it sends (see processComment and processPostback).
 */
export function payloadForTap(
  campaign: GateCampaign,
  text: string | undefined
): string | null {
  if (!text) return null;
  const tapped = normalize(text);
  if (!tapped) return null;

  // The follow prompt's button. Checked first: if both buttons share a title,
  // a follow check is the right step either way.
  if (campaign.requireFollow) {
    const followLabel =
      campaign.followPromptButtonLabel || DEFAULT_FOLLOW_PROMPT_BUTTON_LABEL;
    if (normalize(followLabel) === tapped) return `followcheck:${campaign.id}`;
  }

  if (campaign.openingDmEnabled && campaign.openingDmButtonLabel) {
    if (normalize(campaign.openingDmButtonLabel) === tapped) {
      return `${campaign.requireFollow ? "followcheck" : "reveal"}:${campaign.id}:open`;
    }
  }

  return null;
}

interface Candidate {
  campaign: GateCampaign;
  sinceMs: number;
}

interface SweepStat {
  account: string;
  candidates: number;
  threadsRead: number;
  enqueued: number;
  errors: string[];
}

function errMessage(error: unknown): string {
  if (error instanceof MetaApiError)
    return `Meta ${error.code}: ${error.message}`;
  if (error instanceof Error) return error.message;
  return "Unknown error";
}

let sweepRunning = false;

/** One pass across every Unified-login account with a gated campaign. */
export async function reconcilePostbacks(): Promise<void> {
  // A slow Graph API must not stack sweeps on top of each other.
  if (sweepRunning) return;
  sweepRunning = true;
  try {
    const since = new Date(Date.now() - WINDOW_MS);
    const campaigns = await prisma.automation.findMany({
      where: {
        isActive: true,
        OR: [{ openingDmEnabled: true }, { requireFollow: true }],
        instagramAccount: { provider: "META", metaLogin: "UNIFIED" },
      },
      select: {
        id: true,
        requireFollow: true,
        openingDmEnabled: true,
        openingDmButtonLabel: true,
        followPromptButtonLabel: true,
        workspaceId: true,
        instagramAccount: {
          select: {
            id: true,
            instagramId: true,
            username: true,
            accessToken: true,
            provider: true,
            metaLogin: true,
            workspaceId: true,
            zernioAccountId: true,
          },
        },
      },
    });
    if (campaigns.length === 0) return;

    const byAccount = new Map<string, typeof campaigns>();
    for (const campaign of campaigns) {
      const list = byAccount.get(campaign.instagramAccount.id) ?? [];
      list.push(campaign);
      byAccount.set(campaign.instagramAccount.id, list);
    }

    for (const accountCampaigns of byAccount.values()) {
      const account = accountCampaigns[0].instagramAccount;
      const stat = await sweepAccount({
        account,
        campaigns: accountCampaigns,
        since,
      }).catch(
        (error): SweepStat => ({
          account: account.username,
          candidates: 0,
          threadsRead: 0,
          enqueued: 0,
          errors: [errMessage(error)],
        })
      );
      await recordSweep(account.workspaceId, stat);
    }
  } finally {
    sweepRunning = false;
  }
}

async function sweepAccount({
  account,
  campaigns,
  since,
}: {
  account: {
    id: string;
    instagramId: string;
    username: string;
    accessToken: string;
    provider: "META" | "ZERNIO";
    metaLogin: "INSTAGRAM" | "UNIFIED";
    workspaceId: string;
    zernioAccountId: string | null;
  };
  campaigns: GateCampaign[];
  since: Date;
}): Promise<SweepStat> {
  const stat: SweepStat = {
    account: account.username,
    candidates: 0,
    threadsRead: 0,
    enqueued: 0,
    errors: [],
  };

  // Who got a DM from a gated campaign inside the window, and since when.
  const logs = await prisma.dmLog.findMany({
    where: {
      automationId: { in: campaigns.map((c) => c.id) },
      status: "SENT",
      createdAt: { gte: since },
    },
    select: { automationId: true, commenterId: true, createdAt: true },
  });
  if (logs.length === 0) return stat;

  const campaignById = new Map(campaigns.map((c) => [c.id, c]));
  const candidates = new Map<string, Candidate[]>();
  for (const log of logs) {
    const campaign = campaignById.get(log.automationId);
    if (!campaign || log.commenterId === account.instagramId) continue;
    const list = candidates.get(log.commenterId) ?? [];
    const existing = list.find((c) => c.campaign.id === campaign.id);
    const sinceMs = log.createdAt.getTime() - SKEW_MS;
    if (existing) existing.sinceMs = Math.min(existing.sinceMs, sinceMs);
    else list.push({ campaign, sinceMs });
    candidates.set(log.commenterId, list);
  }
  stat.candidates = candidates.size;
  if (candidates.size === 0) return stat;

  let context: InstagramContext;
  try {
    context = await createInstagramContext(account);
  } catch {
    stat.errors.push("Failed to decrypt access token");
    return stat;
  }
  if (context.provider !== "META") return stat;

  const queue = getDMQueue();
  const redis = getRedisConnection();
  const now = Date.now();

  // Who to look at this sweep: people DM'd recently every time, older ones
  // less often (see checkIntervalSeconds), newest first, capped.
  const due: { userId: string; latestDmMs: number; earliestMs: number }[] = [];
  for (const [userId, list] of candidates) {
    const latestDmMs = Math.max(...list.map((c) => c.sinceMs)) + SKEW_MS;
    const earliestMs = Math.min(...list.map((c) => c.sinceMs));
    due.push({ userId, latestDmMs, earliestMs });
  }
  due.sort((a, b) => b.latestDmMs - a.latestDmMs);

  const threads: { conversationId: string; userId: string }[] = [];
  for (const person of due) {
    if (threads.length >= MAX_THREADS_PER_SWEEP) break;
    const interval = checkIntervalSeconds(now - person.latestDmMs);
    if (interval > 0) {
      const checkKey = `postback-poll:checked:${account.instagramId}:${person.userId}`;
      const free = await redis.set(checkKey, "1", "EX", interval, "NX");
      if (free !== "OK") continue;
    }

    let conversations;
    try {
      conversations = await getConversationsWithUser(
        context,
        account.instagramId,
        person.userId
      );
    } catch (error) {
      stat.errors.push(`Lookup ${person.userId}: ${errMessage(error)}`);
      continue;
    }
    for (const conversation of conversations) {
      const updated = conversation.updated_time
        ? Date.parse(conversation.updated_time)
        : NaN;
      // Nothing new since the DM: no tap to find.
      if (Number.isFinite(updated) && updated < person.earliestMs) continue;
      threads.push({ conversationId: conversation.id, userId: person.userId });
    }
  }

  for (const thread of threads) {
    let messages;
    try {
      messages = await getConversationMessages({
        context,
        conversationId: thread.conversationId,
      });
    } catch (error) {
      stat.errors.push(`Thread ${thread.conversationId}: ${errMessage(error)}`);
      continue;
    }
    stat.threadsRead += 1;

    // Oldest first, so a follow prompt tap is queued after the opening tap.
    const fromUser = messages
      .filter((m) => m.from?.id === thread.userId && m.id)
      .sort(
        (a, b) =>
          Date.parse(a.created_time ?? "") - Date.parse(b.created_time ?? "")
      );

    for (const message of fromUser) {
      const createdMs = Date.parse(message.created_time ?? "");
      for (const { campaign, sinceMs } of candidates.get(thread.userId)!) {
        if (Number.isFinite(createdMs) && createdMs < sinceMs) continue;
        const payload = payloadForTap(campaign, message.message);
        if (!payload) continue;

        const seenKey = `postback-poll:seen:${account.instagramId}:${message.id}`;
        const fresh = await redis.set(seenKey, "1", "EX", SEEN_TTL_SECONDS, "NX");
        if (fresh !== "OK") continue;

        await queue.add(
          POSTBACK_JOB_NAME,
          {
            instagramAccountId: account.instagramId,
            accountConnectionId: account.id,
            userId: thread.userId,
            payload,
            mid: message.id,
          },
          {
            // Same character rules as the webhook path's job ids.
            jobId: `postback_poll_${account.instagramId}_${Buffer.from(
              message.id
            ).toString("base64url")}`,
          }
        );
        stat.enqueued += 1;
        // One message is one tap: never queue it for a second campaign.
        break;
      }
    }
  }

  return stat;
}

async function recordSweep(
  workspaceId: string,
  stat: SweepStat
): Promise<void> {
  // Only log when something happened or something went wrong.
  if (stat.enqueued === 0 && stat.errors.length === 0) return;

  await prisma.operationalEvent
    .create({
      data: {
        workspaceId,
        source: "SYSTEM",
        level: stat.errors.length > 0 ? "WARNING" : "INFO",
        message:
          `Button tap sweep @${stat.account}: ${stat.enqueued} taps queued from ${stat.threadsRead} conversations (${stat.candidates} people awaiting a tap)` +
          (stat.errors.length > 0
            ? `. Errors: ${stat.errors.join(" | ").slice(0, 300)}`
            : ""),
        payload: { ...stat },
      },
    })
    .catch(() => {});
}
