import type { Lock, QueueEntry, StateAdapter } from "chat";

export interface SqlStorageLike {
  exec(query: string, ...bindings: unknown[]): {
    toArray(): Record<string, unknown>[];
    one(): Record<string, unknown>;
  };
}

/**
 * Durable Object SQLite `StateAdapter` for Vercel's `chat` SDK.
 *
 * Replaces Redis/Postgres with the Durable Object's own embedded SQLite DB,
 * which `workerd` replicates page-by-page to the shared S3/R2 bucket.
 * Result: zero external state servers, and any Slack/WhatsApp/Discord thread
 * stays subscribed, locked, and deduped even after your laptop closes and
 * the Durable Object teleports to the cloud.
 */
export class DurableObjectChatStateAdapter implements StateAdapter {
  private sql: SqlStorageLike;

  constructor(sql: SqlStorageLike) {
    this.sql = sql;
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS chat_kv (
        k TEXT PRIMARY KEY,
        v TEXT NOT NULL,
        expires_at INTEGER
      );
      CREATE TABLE IF NOT EXISTS chat_subs (
        thread_id TEXT PRIMARY KEY,
        subscribed_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS chat_locks (
        thread_id TEXT PRIMARY KEY,
        token TEXT NOT NULL,
        expires_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS chat_lists (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        k TEXT NOT NULL,
        v TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS chat_queue (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        thread_id TEXT NOT NULL,
        entry_json TEXT NOT NULL
      );
    `);
  }

  async connect(): Promise<void> {}
  async disconnect(): Promise<void> {}

  async subscribe(threadId: string): Promise<void> {
    this.sql.exec(
      `INSERT OR REPLACE INTO chat_subs (thread_id, subscribed_at) VALUES (?, ?)`,
      threadId,
      Date.now(),
    );
  }

  async unsubscribe(threadId: string): Promise<void> {
    this.sql.exec(`DELETE FROM chat_subs WHERE thread_id = ?`, threadId);
  }

  async isSubscribed(threadId: string): Promise<boolean> {
    const rows = this.sql
      .exec(`SELECT thread_id FROM chat_subs WHERE thread_id = ?`, threadId)
      .toArray();
    return rows.length > 0;
  }

  async acquireLock(threadId: string, ttlMs: number): Promise<Lock | null> {
    const now = Date.now();
    const existing = this.sql
      .exec(`SELECT token, expires_at FROM chat_locks WHERE thread_id = ?`, threadId)
      .toArray();
    if (existing[0] && Number(existing[0].expires_at) > now) {
      return null;
    }
    const token = crypto.randomUUID();
    const expiresAt = now + ttlMs;
    this.sql.exec(
      `INSERT OR REPLACE INTO chat_locks (thread_id, token, expires_at) VALUES (?, ?, ?)`,
      threadId,
      token,
      expiresAt,
    );
    return { threadId, token, expiresAt };
  }

  async extendLock(lock: Lock, ttlMs: number): Promise<boolean> {
    const now = Date.now();
    const existing = this.sql
      .exec(`SELECT token, expires_at FROM chat_locks WHERE thread_id = ?`, lock.threadId)
      .toArray();
    if (!existing[0] || existing[0].token !== lock.token || Number(existing[0].expires_at) <= now) {
      return false;
    }
    this.sql.exec(
      `UPDATE chat_locks SET expires_at = ? WHERE thread_id = ? AND token = ?`,
      now + ttlMs,
      lock.threadId,
      lock.token,
    );
    return true;
  }

  async releaseLock(lock: Lock): Promise<void> {
    this.sql.exec(
      `DELETE FROM chat_locks WHERE thread_id = ? AND token = ?`,
      lock.threadId,
      lock.token,
    );
  }

  async forceReleaseLock(threadId: string): Promise<void> {
    this.sql.exec(`DELETE FROM chat_locks WHERE thread_id = ?`, threadId);
  }

  async get<T = unknown>(key: string): Promise<T | null> {
    const rows = this.sql
      .exec(`SELECT v, expires_at FROM chat_kv WHERE k = ?`, key)
      .toArray();
    const row = rows[0];
    if (!row) return null;
    if (row.expires_at && Number(row.expires_at) <= Date.now()) {
      this.sql.exec(`DELETE FROM chat_kv WHERE k = ?`, key);
      return null;
    }
    return JSON.parse(String(row.v)) as T;
  }

  async set<T = unknown>(key: string, value: T, ttlMs?: number): Promise<void> {
    const expiresAt = ttlMs ? Date.now() + ttlMs : null;
    this.sql.exec(
      `INSERT OR REPLACE INTO chat_kv (k, v, expires_at) VALUES (?, ?, ?)`,
      key,
      JSON.stringify(value),
      expiresAt,
    );
  }

  async setIfNotExists(key: string, value: unknown, ttlMs?: number): Promise<boolean> {
    const existing = await this.get(key);
    if (existing !== null) return false;
    await this.set(key, value, ttlMs);
    return true;
  }

  async delete(key: string): Promise<void> {
    this.sql.exec(`DELETE FROM chat_kv WHERE k = ?`, key);
  }

  async appendToList(
    key: string,
    value: unknown,
    options?: { maxLength?: number; ttlMs?: number },
  ): Promise<void> {
    this.sql.exec(`INSERT INTO chat_lists (k, v) VALUES (?, ?)`, key, JSON.stringify(value));
    if (options?.maxLength) {
      this.sql.exec(
        `DELETE FROM chat_lists WHERE k = ? AND id NOT IN (SELECT id FROM chat_lists WHERE k = ? ORDER BY id DESC LIMIT ?)`,
        key,
        key,
        options.maxLength,
      );
    }
  }

  async getList<T = unknown>(key: string): Promise<T[]> {
    return this.sql
      .exec(`SELECT v FROM chat_lists WHERE k = ? ORDER BY id ASC`, key)
      .toArray()
      .map((r) => JSON.parse(String(r.v)) as T);
  }

  async enqueue(threadId: string, entry: QueueEntry, maxSize: number): Promise<number> {
    this.sql.exec(
      `INSERT INTO chat_queue (thread_id, entry_json) VALUES (?, ?)`,
      threadId,
      JSON.stringify(entry),
    );
    this.sql.exec(
      `DELETE FROM chat_queue WHERE thread_id = ? AND id NOT IN (SELECT id FROM chat_queue WHERE thread_id = ? ORDER BY id DESC LIMIT ?)`,
      threadId,
      threadId,
      maxSize,
    );
    const rows = this.sql
      .exec(`SELECT COUNT(*) AS cnt FROM chat_queue WHERE thread_id = ?`, threadId)
      .one();
    return Number(rows.cnt);
  }

  async dequeue(threadId: string): Promise<QueueEntry | null> {
    const rows = this.sql
      .exec(`SELECT id, entry_json FROM chat_queue WHERE thread_id = ? ORDER BY id ASC LIMIT 1`, threadId)
      .toArray();
    const row = rows[0];
    if (!row) return null;
    this.sql.exec(`DELETE FROM chat_queue WHERE id = ?`, row.id);
    return JSON.parse(String(row.entry_json)) as QueueEntry;
  }

  async queueDepth(threadId: string): Promise<number> {
    const rows = this.sql
      .exec(`SELECT COUNT(*) AS cnt FROM chat_queue WHERE thread_id = ?`, threadId)
      .one();
    return Number(rows.cnt);
  }
}
