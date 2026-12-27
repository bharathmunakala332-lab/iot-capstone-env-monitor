'use strict';

/**
 * Bounded FIFO offline buffer with atomic JSONL disk persistence.
 * Uses a drop-oldest overflow policy so memory/flash stay bounded while
 * keeping the newest telemetry readings.
 */

const fs = require('node:fs');
const path = require('node:path');

class OfflineBuffer {
  constructor({ maxSize = 200, persistPath = null } = {}) {
    if (!Number.isInteger(maxSize) || maxSize < 1) {
      throw new Error('maxSize must be a positive integer');
    }
    this.maxSize = maxSize;
    this.persistPath = persistPath;
    this.items = [];
    this.droppedCount = 0;

    if (this.persistPath) {
      this._loadFromDisk();
    }
  }

  get size() {
    return this.items.length;
  }

  isEmpty() {
    return this.items.length === 0;
  }

  push(reading) {
    let dropped = null;
    if (this.items.length >= this.maxSize) {
      dropped = this.items.shift();
      this.droppedCount += 1;
    }
    this.items.push(reading);
    this._saveToDisk();
    return { dropped };
  }

  peek() {
    return this.items.length > 0 ? this.items[0] : null;
  }

  shift() {
    if (this.items.length === 0) return null;
    const item = this.items.shift();
    this._saveToDisk();
    return item;
  }

  updateHead(patch) {
    if (this.items.length === 0) return;
    this.items[0] = { ...this.items[0], ...patch };
    this._saveToDisk();
  }

  markAllBuffered() {
    let changed = false;
    for (const item of this.items) {
      if (!item.buffered) {
        item.buffered = true;
        changed = true;
      }
    }
    if (changed) this._saveToDisk();
  }

  clear() {
    this.items = [];
    this._saveToDisk();
  }

  _loadFromDisk() {
    if (!fs.existsSync(this.persistPath)) return;
    const raw = fs.readFileSync(this.persistPath, 'utf8');
    const lines = raw.split(/\r?\n/).filter(Boolean);
    const loaded = [];
    for (const line of lines) {
      try {
        loaded.push(JSON.parse(line));
      } catch {
        // Safely discard truncated trailing line caused by sudden power loss.
      }
    }
    if (loaded.length > this.maxSize) {
      const overflow = loaded.length - this.maxSize;
      this.droppedCount += overflow;
      this.items = loaded.slice(overflow);
    } else {
      this.items = loaded;
    }
  }

  _saveToDisk() {
    if (!this.persistPath) return;
    const dir = path.dirname(this.persistPath);
    fs.mkdirSync(dir, { recursive: true });
    const content = this.items.map((item) => JSON.stringify(item)).join('\n');
    const tmpPath = `${this.persistPath}.tmp`;
    fs.writeFileSync(tmpPath, content ? `${content}\n` : '', 'utf8');
    fs.renameSync(tmpPath, this.persistPath);
  }
}

module.exports = { OfflineBuffer };
