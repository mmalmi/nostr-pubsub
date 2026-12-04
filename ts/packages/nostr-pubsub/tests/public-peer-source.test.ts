import { finalizeEvent, generateSecretKey } from 'nostr-tools/pure';
import { expect, it, vi } from 'vitest';
import {
  FipsNostrPubsubClient, FipsNostrPubsubEventSource, localIndexSource,
  openPublicPeerFeedSource, publicPeerSource, subscribePublicPeerFeed, type NostrFilter, type QueryEvent, type RuntimeSource,
} from '../src/index.js';
import { MemoryFipsNetwork } from './helpers/memory-fips.js';

const a = '02' + '11'.repeat(32), b = '03' + '22'.repeat(32);
const sign = (kind: number, tags: string[][] = []) =>
  finalizeEvent({ kind, tags, created_at: Math.floor(Date.now() / 1000), content: '' }, generateSecretKey());

it('opens only the independently selected feed on the peer and delivers a public publication', async () => {
  const network = new MemoryFipsNetwork();
  const reader = new FipsNostrPubsubClient({ node: network.node(a), localPeerId: a, peers: () => [b] }).start();
  const author = new FipsNostrPubsubClient({ node: network.node(b), localPeerId: b, peers: () => [a] }).start();
  try {
    const post = sign(1), contacts = sign(3, [['p', post.pubkey]]);
    const raw = new FipsNostrPubsubEventSource(reader), app = publicPeerSource(raw);
    const viewed: NostrFilter[] = [{ ids: [post.id] }, { authors: [post.pubkey], kinds: [0] },
      { kinds: [1], authors: [post.pubkey] }, { '#e': [post.id] }, { kinds: [1] }];
    const sent = vi.spyOn(reader, 'subscribe');
    await app.query!(viewed);
    const view = await app.subscribe!(viewed, vi.fn());
    view.close();
    expect(sent).not.toHaveBeenCalled();
    const receive = vi.fn();
    const feed = await subscribePublicPeerFeed(raw, { type: 'following', contacts, owner: contacts.pubkey }, receive);
    await vi.waitFor(() => expect(author.peerSubscriptionCount(a)).toBe(1));
    expect(sent.mock.calls.map(args => args[0])).toEqual([[{ kinds: [1], authors: [post.pubkey] }]]);
    await app.query!([{ ids: [post.id] }]);
    const publishing = publicPeerSource(new FipsNostrPubsubEventSource(author));
    expect(publishing.publishAcceptance).toBe('queued');
    await publishing.publish!(post, localIndexSource('outbox'));
    await vi.waitFor(() => expect(receive.mock.calls[0]?.[0].event.id).toBe(post.id));
    expect(sent).toHaveBeenCalledTimes(1);
    feed.close();
  } finally {
    await Promise.all([reader.stop(), author.stop()]);
  }
});

it('requires verified public follows and sends no global fallback for an empty list', async () => {
  const subscribe = vi.fn(() => ({ close() {} })), source: RuntimeSource = { id: 'test', subscribe };
  const contacts = sign(3), handler = vi.fn();
  await subscribePublicPeerFeed(source, { type: 'following', owner: contacts.pubkey, contacts }, handler);
  await expect(subscribePublicPeerFeed(source, { type: 'following', owner: a, contacts }, handler)).rejects.toThrow();
  await expect(subscribePublicPeerFeed(source, { type: 'following', owner: contacts.pubkey,
    contacts: { ...contacts, tags: [['p', b.slice(2)]] } }, handler)).rejects.toThrow();
  expect(subscribe).not.toHaveBeenCalled();
  await subscribePublicPeerFeed(source, { type: 'latest' }, handler);
  expect(subscribe).toHaveBeenCalledWith([{ kinds: [1] }], expect.any(Function));
});

it('matches exact lookups locally and drops old history and late callbacks when the feed rotates', async () => {
  const subscriptions: Array<{close: ReturnType<typeof vi.fn>; push: (event: QueryEvent) => void}> = [];
  const wirePublish = vi.fn(async () => ({ accepted: true, priority: 10 }));
  const source: RuntimeSource = { id: 'fips', publish: wirePublish, subscribe: (_, push) => {
    const s = { close: vi.fn(), push }; subscriptions.push(s); return s;
  } };
  const feed = await openPublicPeerFeedSource(source, { type: 'latest' });
  const post = sign(1), info = { event: post, source: localIndexSource('test'), priority: 1 };
  const handler = vi.fn();
  const handle = await feed.subscribe!([{ ids: [post.id] }], handler);
  subscriptions[0]!.push(info);
  expect(handler).toHaveBeenCalledOnce();
  expect((await feed.query!([{ authors: [post.pubkey] }])).events.map(e => e.event.id)).toEqual([post.id]);
  expect(subscriptions).toHaveLength(1);
  const contacts = sign(3);
  await feed.replaceFeed({ type: 'following', contacts, owner: contacts.pubkey });
  expect(subscriptions[0]!.close).toHaveBeenCalledOnce();
  subscriptions[0]!.push(info);
  expect(handler).toHaveBeenCalledOnce();
  expect((await feed.query!([{ ids: [post.id] }])).events).toEqual([]);
  await expect(feed.publish!(sign(1059), localIndexSource('outbox'))).rejects.toThrow('Private event');
  expect(wirePublish).not.toHaveBeenCalled();
  await feed.replaceFeed({ type: 'latest' });
  subscriptions[1]!.push(info);
  expect(handler).toHaveBeenCalledTimes(2);
  handle.close();
  feed.close();
  subscriptions[1]!.push(info);
  expect(handler).toHaveBeenCalledTimes(2);
  expect(subscriptions[1]!.close).toHaveBeenCalledOnce();
});

it('batches every signed follow deterministically and cleans up when a carrier rejects a batch', async () => {
  const authors = Array.from({ length: 600 }, (_, i) => (i + 1).toString(16).padStart(64, '0'));
  const contacts = sign(3, [...authors].reverse().map(author => ['p', author]).concat([
    ['p', authors[0]!], ['p', 'invalid'], ['e', 'ff'.repeat(32)],
  ]));
  const feed = { type: 'following' as const, owner: contacts.pubkey, contacts };
  const close = vi.fn(), filters: NostrFilter[] = [];
  const subscribe = vi.fn((batch: NostrFilter[]) => {
    filters.push(...batch);
    if (filters.length === 2) throw new Error('rejected');
    return { close };
  });
  await expect(subscribePublicPeerFeed({ id: 'fips', subscribe }, feed, vi.fn())).rejects.toThrow('rejected');
  expect(filters.map(filter => filter.authors!.length)).toEqual([256, 256, 88]);
  expect(filters.flatMap(filter => filter.authors!)).toEqual(authors);
  expect(close).toHaveBeenCalledTimes(2);
});

it('keeps notification and bulk feeds independent, deduplicates overlaps, and erases all windows on owner transitions', async () => {
  const feeds: Array<{ filters: NostrFilter[]; emit: (record: QueryEvent) => void; close: ReturnType<typeof vi.fn> }> = [];
  const source: RuntimeSource = { id: 'test', subscribe(filters, emit) {
    const entry = { filters, emit, close: vi.fn() }; feeds.push(entry); return entry;
  } };
  const latest = { type: 'latest' as const }, alice = sign(3), bob = sign(3), kinds = [1, 6, 7, 16, 20, 1111, 9735, 30023];
  const notifications = { type: 'notifications' as const, owner: alice.pubkey, kinds };
  const combined = await openPublicPeerFeedSource(source, [latest, notifications]);
  const note = sign(1, [['p', alice.pubkey]]), handler = vi.fn(), origin = localIndexSource('test');
  const record = { event: note, source: origin, priority: 1 };
  await combined.subscribe!([{}], handler);
  expect(feeds.map(f => f.filters)).toEqual([[{ kinds: [1] }], [{ kinds, '#p': [alice.pubkey] }]]);
  feeds[0].emit(record); feeds[1].emit(record);
  expect(handler).toHaveBeenCalledTimes(1);
  await combined.replaceFeed([notifications, { type: 'following', owner: alice.pubkey, contacts: alice }]);
  expect(feeds[0].close).toHaveBeenCalledOnce(); expect(feeds[1].close).not.toHaveBeenCalled();
  expect((await combined.query!([{}])).events).toHaveLength(1);
  await combined.replaceFeed([latest, { ...notifications, owner: bob.pubkey }]);
  feeds[1].emit(record);
  expect((await combined.query!([{}])).events).toEqual([]);
  feeds.at(-2)!.emit(record);
  await combined.replaceFeed(latest);
  expect((await combined.query!([{}])).events).toEqual([]);
  feeds.at(-1)!.emit(record);
  await combined.replaceFeed([latest, notifications]);
  expect((await combined.query!([{}])).events).toEqual([]);
  await expect(combined.replaceFeed([notifications, { ...notifications, owner: bob.pubkey }])).rejects.toThrow('one account');
  await expect(combined.replaceFeed({ ...notifications, kinds: [1059] })).rejects.toThrow();
  await expect(combined.replaceFeed({ ...notifications, kinds: [0] })).rejects.toThrow();
  await expect(combined.replaceFeed({ ...notifications, owner: 'bad' })).rejects.toThrow();
  combined.close();
});

it('gossips arbitrary public kinds on wildcard public feeds while blocking private and ephemeral kinds', async () => {
  const network = new MemoryFipsNetwork();
  const reader = new FipsNostrPubsubClient({ node: network.node(a), localPeerId: a, peers: () => [b] }).start();
  const author = new FipsNostrPubsubClient({ node: network.node(b), localPeerId: b, peers: () => [a] }).start();
  try {
    const readerFeed = await openPublicPeerFeedSource(new FipsNostrPubsubEventSource(reader), { type: 'public' });
    const authorFeed = await openPublicPeerFeedSource(new FipsNostrPubsubEventSource(author), { type: 'public' });
    await vi.waitFor(() => expect(author.peerSubscriptionCount(a)).toBe(1));
    const received: number[] = [];
    await readerFeed.subscribe!([{}], record => received.push(record.event.kind));
    for (const kind of [1, 1311, 30064, 30311, 34235]) {
      await authorFeed.publish!(sign(kind), localIndexSource('outbox'));
    }
    await author.publish(sign(24242)); // ephemeral Blossom auth should never cross public feeds
    await author.publish(sign(37368, [['type', 'group_roster']]));
    await vi.waitFor(() => expect(received).toEqual([1, 1311, 30064, 30311, 34235]));
    expect(received).not.toContain(24242);
    expect(received).not.toContain(37368);
    readerFeed.close();
    authorFeed.close();
  } finally {
    await Promise.all([reader.stop(), author.stop()]);
  }
});
