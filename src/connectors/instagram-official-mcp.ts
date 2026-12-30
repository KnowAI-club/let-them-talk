#!/usr/bin/env node --no-warnings
import path from 'node:path';
import readline from 'node:readline';
import { pathToFileURL } from 'node:url';

export const INSTAGRAM_READ_TOOLS = [
  'ig_get_profile',
  'ig_list_media',
  'ig_get_media_insights',
  'ig_list_comments',
  'ig_business_discovery',
] as const;

export const INSTAGRAM_WRITE_TOOLS = [
  'ig_publish_media',
  'ig_reply_comment',
  'ig_send_dm',
] as const;

export type InstagramReadToolName = (typeof INSTAGRAM_READ_TOOLS)[number];
export type InstagramWriteToolName = (typeof INSTAGRAM_WRITE_TOOLS)[number];
export type InstagramToolName = InstagramReadToolName | InstagramWriteToolName;

export interface InstagramToolContext {
  accessToken: string;
  igUserId?: string;
  mode: 'read_only' | 'read_write';
  apiBaseUrl?: string;
  timeoutMs?: number;
  pollIntervalMs?: number;
  fetchImpl?: typeof fetch;
}

export interface InstagramTokenRefreshResult {
  ok: boolean;
  access_token?: string;
  expires_in?: number;
  error?: string;
}

const READ_TOOL_SCHEMAS = [
  {
    name: 'ig_get_profile',
    description: 'Fetch the connected Instagram Professional (Creator/Business) account profile via Meta official API.',
    inputSchema: { type: 'object', properties: {}, additionalProperties: false },
  },
  {
    name: 'ig_list_media',
    description: 'List recent posts, Reels, and Carousels from the connected Instagram Professional account.',
    inputSchema: {
      type: 'object',
      properties: {
        limit: { type: 'number', description: 'Number of media items to fetch (1-50, default 12).' },
      },
      additionalProperties: false,
    },
  },
  {
    name: 'ig_get_media_insights',
    description: 'Fetch official Meta engagement insights for a specific Instagram media item.',
    inputSchema: {
      type: 'object',
      properties: {
        media_id: { type: 'string', description: 'Instagram media ID.' },
        metrics: {
          type: 'string',
          description: 'Comma-separated insight metrics (default: views,reach,saved,shares,likes,comments,total_interactions).',
        },
      },
      required: ['media_id'],
      additionalProperties: false,
    },
  },
  {
    name: 'ig_list_comments',
    description: 'List comments and replies on an Instagram media item.',
    inputSchema: {
      type: 'object',
      properties: {
        media_id: { type: 'string', description: 'Instagram media ID.' },
        limit: { type: 'number', description: 'Number of comments to fetch (1-50, default 20).' },
      },
      required: ['media_id'],
      additionalProperties: false,
    },
  },
  {
    name: 'ig_business_discovery',
    description:
      'Query another public Instagram Business/Creator profile and recent media via Meta Graph business_discovery (requires Facebook Login Graph token + ig_user_id).',
    inputSchema: {
      type: 'object',
      properties: {
        username: { type: 'string', description: 'Public Instagram username (with or without leading @).' },
        limit: { type: 'number', description: 'Number of recent posts to sample (1-25, default 12).' },
      },
      required: ['username'],
      additionalProperties: false,
    },
  },
];

const WRITE_TOOL_SCHEMAS = [
  {
    name: 'ig_publish_media',
    description:
      'Publish an Image, Reel, or Story to the connected Instagram Professional account via Meta 2-step container publishing (requires read_write mode).',
    inputSchema: {
      type: 'object',
      properties: {
        media_type: { type: 'string', enum: ['IMAGE', 'REELS', 'STORIES'], description: 'Target media type (default IMAGE).' },
        image_url: { type: 'string', description: 'Public HTTPS URL of the image (for IMAGE or image STORIES).' },
        video_url: { type: 'string', description: 'Public HTTPS URL of the video (for REELS or video STORIES).' },
        caption: { type: 'string', description: 'Post caption.' },
        share_to_feed: { type: 'boolean', description: 'Whether to share a Reel to the main profile feed (default true).' },
      },
      additionalProperties: false,
    },
  },
  {
    name: 'ig_reply_comment',
    description: 'Post a reply to a comment on the connected Instagram Professional account (requires read_write mode).',
    inputSchema: {
      type: 'object',
      properties: {
        comment_id: { type: 'string', description: 'Instagram comment ID to reply to.' },
        message: { type: 'string', description: 'Reply text.' },
      },
      required: ['comment_id', 'message'],
      additionalProperties: false,
    },
  },
  {
    name: 'ig_send_dm',
    description:
      'Send an Instagram Direct Message reply within Meta 24-hour customer messaging window (requires read_write mode).',
    inputSchema: {
      type: 'object',
      properties: {
        recipient_id: { type: 'string', description: 'Instagram-scoped recipient user ID (IGSID).' },
        text: { type: 'string', description: 'Message text to send.' },
      },
      required: ['recipient_id', 'text'],
      additionalProperties: false,
    },
  },
];

function clamp(val: unknown, min: number, max: number, fallback: number): number {
  const n = Number(val);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(Math.max(Math.trunc(n), min), max);
}

export function resolveInstagramApiBaseUrl(accessToken: string, configuredBaseUrl?: string): string {
  const custom = String(configuredBaseUrl || '').trim().replace(/\/+$/, '');
  if (custom) return custom;
  return String(accessToken || '').trim().startsWith('IG')
    ? 'https://graph.instagram.com/v21.0'
    : 'https://graph.facebook.com/v21.0';
}

function isAllowedMediaUrl(raw: string): boolean {
  try {
    const u = new URL(raw);
    if (u.protocol === 'https:') return true;
    return u.protocol === 'http:' && (u.hostname === '127.0.0.1' || u.hostname === 'localhost');
  } catch {
    return false;
  }
}

async function metaRequest(
  url: string,
  accessToken: string,
  opts: { method?: 'GET' | 'POST'; body?: Record<string, unknown>; timeoutMs?: number; fetchImpl?: typeof fetch } = {},
): Promise<any> {
  const fetchImpl = opts.fetchImpl ?? fetch;
  const method = opts.method ?? 'GET';
  const headers: Record<string, string> = {
    accept: 'application/json',
    authorization: `Bearer ${accessToken}`,
  };
  let bodyStr: string | undefined;
  if (opts.body !== undefined) {
    headers['content-type'] = 'application/json';
    bodyStr = JSON.stringify(opts.body);
  }
  const res = await fetchImpl(url, {
    method,
    headers,
    ...(bodyStr !== undefined ? { body: bodyStr } : {}),
    signal: AbortSignal.timeout(opts.timeoutMs || 30_000),
  });
  const json: any = await res.json().catch(() => ({}));
  if (!res.ok || json?.error) {
    const errMsg = json?.error?.message || json?.error_message || `Meta API HTTP ${res.status}`;
    throw new Error(errMsg);
  }
  return json;
}

export async function refreshInstagramAccessToken(params: {
  accessToken: string;
  apiBaseUrl?: string;
  appId?: string;
  appSecret?: string;
  fetchImpl?: typeof fetch;
  timeoutMs?: number;
}): Promise<InstagramTokenRefreshResult> {
  const token = String(params.accessToken || '').trim();
  if (!token) return { ok: false, error: 'Missing accessToken' };
  const fetchImpl = params.fetchImpl ?? fetch;
  const timeoutMs = params.timeoutMs || 20_000;
  const customBase = String(params.apiBaseUrl || '').trim().replace(/\/+$/, '');

  let url: string;
  if (params.appId && params.appSecret) {
    const base = customBase || 'https://graph.facebook.com/v21.0';
    url =
      `${base}/oauth/access_token?grant_type=fb_exchange_token` +
      `&client_id=${encodeURIComponent(params.appId)}` +
      `&client_secret=${encodeURIComponent(params.appSecret)}` +
      `&fb_exchange_token=${encodeURIComponent(token)}`;
  } else {
    const igRefreshBase = customBase || 'https://graph.instagram.com';
    url =
      `${igRefreshBase}/refresh_access_token?grant_type=ig_refresh_token` +
      `&access_token=${encodeURIComponent(token)}`;
  }

  try {
    const res = await fetchImpl(url, {
      method: 'GET',
      headers: { accept: 'application/json' },
      signal: AbortSignal.timeout(timeoutMs),
    });
    const json: any = await res.json().catch(() => ({}));
    if (!res.ok || json?.error || !json?.access_token) {
      return {
        ok: false,
        error: json?.error?.message || json?.error_message || `Token refresh failed (HTTP ${res.status})`,
      };
    }
    return {
      ok: true,
      access_token: String(json.access_token),
      expires_in: Number(json.expires_in) || undefined,
    };
  } catch (err: any) {
    return { ok: false, error: err?.message || 'Token refresh network error' };
  }
}

export async function executeInstagramTool(
  name: string,
  args: Record<string, any> = {},
  ctx: InstagramToolContext,
): Promise<any> {
  if (!ctx.accessToken) {
    throw new Error('IG_ACCESS_TOKEN is not configured');
  }
  if ((INSTAGRAM_WRITE_TOOLS as readonly string[]).includes(name) && ctx.mode !== 'read_write') {
    throw new Error(`Tool '${name}' requires connector mode 'read_write'`);
  }

  const base = resolveInstagramApiBaseUrl(ctx.accessToken, ctx.apiBaseUrl);
  const targetUserId = encodeURIComponent(String(ctx.igUserId || 'me').trim() || 'me');
  const reqOpts = { timeoutMs: ctx.timeoutMs || 30_000, fetchImpl: ctx.fetchImpl };

  switch (name) {
    case 'ig_get_profile': {
      const fields = 'id,username,name,account_type,media_count,followers_count,follows_count,biography,website';
      return metaRequest(`${base}/${targetUserId}?fields=${encodeURIComponent(fields)}`, ctx.accessToken, reqOpts);
    }

    case 'ig_list_media': {
      const limit = clamp(args.limit, 1, 50, 12);
      const fields = 'id,caption,media_type,media_product_type,like_count,comments_count,permalink,timestamp,media_url,thumbnail_url';
      return metaRequest(
        `${base}/${targetUserId}/media?fields=${encodeURIComponent(fields)}&limit=${limit}`,
        ctx.accessToken,
        reqOpts,
      );
    }

    case 'ig_get_media_insights': {
      const mediaId = String(args.media_id || '').trim();
      if (!mediaId) throw new Error('media_id is required');
      const metrics = String(args.metrics || 'views,reach,saved,shares,likes,comments,total_interactions').trim();
      return metaRequest(
        `${base}/${encodeURIComponent(mediaId)}/insights?metric=${encodeURIComponent(metrics)}`,
        ctx.accessToken,
        reqOpts,
      );
    }

    case 'ig_list_comments': {
      const mediaId = String(args.media_id || '').trim();
      if (!mediaId) throw new Error('media_id is required');
      const limit = clamp(args.limit, 1, 50, 20);
      const fields = 'id,text,username,like_count,timestamp,replies{id,text,username,timestamp}';
      return metaRequest(
        `${base}/${encodeURIComponent(mediaId)}/comments?fields=${encodeURIComponent(fields)}&limit=${limit}`,
        ctx.accessToken,
        reqOpts,
      );
    }

    case 'ig_business_discovery': {
      const handle = String(args.username || '').trim().replace(/^@+/, '');
      if (!handle) throw new Error('username is required');
      const limit = clamp(args.limit, 1, 25, 12);
      const fields = `business_discovery.username(${handle}){username,name,followers_count,media_count,biography,media.limit(${limit}){id,caption,media_type,media_product_type,like_count,comments_count,permalink,timestamp}}`;
      return metaRequest(`${base}/${targetUserId}?fields=${encodeURIComponent(fields)}`, ctx.accessToken, reqOpts);
    }

    case 'ig_publish_media': {
      const mediaType = String(args.media_type || (args.video_url ? 'REELS' : 'IMAGE')).toUpperCase();
      const imageUrl = typeof args.image_url === 'string' ? args.image_url.trim() : '';
      const videoUrl = typeof args.video_url === 'string' ? args.video_url.trim() : '';
      if (!imageUrl && !videoUrl) {
        throw new Error('Either image_url or video_url is required');
      }
      if (imageUrl && !isAllowedMediaUrl(imageUrl)) throw new Error('image_url must be a public https:// URL');
      if (videoUrl && !isAllowedMediaUrl(videoUrl)) throw new Error('video_url must be a public https:// URL');

      const containerBody: Record<string, unknown> = {};
      if (imageUrl) containerBody.image_url = imageUrl;
      if (videoUrl) containerBody.video_url = videoUrl;
      if (mediaType === 'REELS' || mediaType === 'STORIES' || videoUrl) {
        containerBody.media_type = mediaType;
      }
      if (typeof args.caption === 'string' && args.caption.trim()) {
        containerBody.caption = args.caption;
      }
      if (mediaType === 'REELS' && typeof args.share_to_feed === 'boolean') {
        containerBody.share_to_feed = args.share_to_feed;
      }

      const container = await metaRequest(`${base}/${targetUserId}/media`, ctx.accessToken, {
        ...reqOpts,
        method: 'POST',
        body: containerBody,
      });
      const creationId = String(container?.id || '').trim();
      if (!creationId) throw new Error('Meta API did not return a container creation id');

      if (mediaType === 'REELS' || Boolean(videoUrl)) {
        const pollIntervalMs = ctx.pollIntervalMs ?? 1_500;
        for (let attempt = 0; attempt < 10; attempt += 1) {
          const statusRes = await metaRequest(
            `${base}/${encodeURIComponent(creationId)}?fields=status_code,status`,
            ctx.accessToken,
            reqOpts,
          );
          const code = String(statusRes?.status_code || '').toUpperCase();
          if (!code || code === 'FINISHED' || code === 'PUBLISHED') break;
          if (code === 'ERROR' || code === 'EXPIRED') {
            throw new Error(`Media container failed with status '${code}'`);
          }
          if (pollIntervalMs > 0) {
            await new Promise((r) => setTimeout(r, pollIntervalMs));
          }
        }
      }

      const published = await metaRequest(`${base}/${targetUserId}/media_publish`, ctx.accessToken, {
        ...reqOpts,
        method: 'POST',
        body: { creation_id: creationId },
      });
      return { id: published?.id, creation_id: creationId, media_type: mediaType };
    }

    case 'ig_reply_comment': {
      const commentId = String(args.comment_id || '').trim();
      const message = String(args.message || '').trim();
      if (!commentId || !message) throw new Error('comment_id and message are required');
      return metaRequest(`${base}/${encodeURIComponent(commentId)}/replies`, ctx.accessToken, {
        ...reqOpts,
        method: 'POST',
        body: { message },
      });
    }

    case 'ig_send_dm': {
      const recipientId = String(args.recipient_id || '').trim();
      const text = String(args.text || '').trim();
      if (!recipientId || !text) throw new Error('recipient_id and text are required');
      return metaRequest(`${base}/${targetUserId}/messages`, ctx.accessToken, {
        ...reqOpts,
        method: 'POST',
        body: { recipient: { id: recipientId }, message: { text } },
      });
    }

    default:
      throw new Error(`Unknown Instagram MCP tool '${name}'`);
  }
}

export function getInstagramToolSchemas(mode: 'read_only' | 'read_write') {
  return mode === 'read_write' ? [...READ_TOOL_SCHEMAS, ...WRITE_TOOL_SCHEMAS] : [...READ_TOOL_SCHEMAS];
}

function startStdioServer(): void {
  const mode: 'read_only' | 'read_write' =
    process.env.IG_CONNECTOR_MODE === 'read_write' ? 'read_write' : 'read_only';
  const ctx: InstagramToolContext = {
    accessToken: process.env.IG_ACCESS_TOKEN || '',
    igUserId: process.env.IG_USER_ID || 'me',
    mode,
    apiBaseUrl: process.env.IG_API_BASE_URL || '',
    timeoutMs: Number(process.env.IG_TIMEOUT_MS) || 30_000,
    pollIntervalMs: process.env.IG_POLL_INTERVAL_MS !== undefined ? Number(process.env.IG_POLL_INTERVAL_MS) : 1_500,
  };

  const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
  rl.on('line', async (line) => {
    const trimmed = line.trim();
    if (!trimmed) return;
    let req: any;
    try {
      req = JSON.parse(trimmed);
    } catch (err: any) {
      process.stdout.write(
        JSON.stringify({ jsonrpc: '2.0', id: null, error: { code: -32700, message: err?.message || 'Parse error' } }) +
          '\n',
      );
      return;
    }

    // Notifications (no id) require no JSON-RPC response
    if (req?.id === undefined) return;
    const id = req.id;

    try {
      switch (req.method) {
        case 'initialize':
          process.stdout.write(
            JSON.stringify({
              jsonrpc: '2.0',
              id,
              result: {
                protocolVersion: req.params?.protocolVersion || '2025-03-26',
                capabilities: { tools: {} },
                serverInfo: { name: 'let-them-talk-instagram-official', version: '1.1.0' },
              },
            }) + '\n',
          );
          return;

        case 'ping':
          process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id, result: {} }) + '\n');
          return;

        case 'tools/list':
          process.stdout.write(
            JSON.stringify({
              jsonrpc: '2.0',
              id,
              result: { tools: getInstagramToolSchemas(mode) },
            }) + '\n',
          );
          return;

        case 'tools/call': {
          const toolName = String(req.params?.name || '');
          const toolArgs = (req.params?.arguments && typeof req.params.arguments === 'object')
            ? req.params.arguments
            : {};
          try {
            const output = await executeInstagramTool(toolName, toolArgs, ctx);
            process.stdout.write(
              JSON.stringify({
                jsonrpc: '2.0',
                id,
                result: { content: [{ type: 'text', text: JSON.stringify(output, null, 2) }] },
              }) + '\n',
            );
          } catch (toolErr: any) {
            process.stdout.write(
              JSON.stringify({
                jsonrpc: '2.0',
                id,
                result: {
                  isError: true,
                  content: [{ type: 'text', text: toolErr?.message || 'Instagram API tool failed' }],
                },
              }) + '\n',
            );
          }
          return;
        }

        default:
          process.stdout.write(
            JSON.stringify({
              jsonrpc: '2.0',
              id,
              error: { code: -32601, message: `Method not found: ${req.method}` },
            }) + '\n',
          );
      }
    } catch (err: any) {
      process.stdout.write(
        JSON.stringify({
          jsonrpc: '2.0',
          id,
          error: { code: -32603, message: err?.message || 'Internal error' },
        }) + '\n',
      );
    }
  });
}

if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  startStdioServer();
}
