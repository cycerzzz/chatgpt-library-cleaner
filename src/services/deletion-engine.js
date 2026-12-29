/**
 * @fileoverview Deletion Workflow Orchestrator Engine for Vault Clean.
 * Implements DOM-based library file token scanning, network request calibration,
 * and high-concurrency parallel delete request replay.
 * Based on the proven Library Cleaner reference extension approach.
 * @module services/deletion-engine
 */

import { storageService } from './storage-service.js';
import { memoryStore } from './memory-store.js';
import { rateLimiter } from './rate-limiter.js';
import { stateStore, EXECUTION_STATES } from '../core/state-store.js';
import { eventBus, SYSTEM_EVENTS } from '../core/event-bus.js';
import { secureBridge } from '../core/secure-bridge.js';
import { MESSAGE_ACTIONS, MESSAGE_DIRECTIONS } from '../core/message-types.js';
import { TASK_LIMITS, DELAYS } from '../config/timings.js';
import { ROUTE_PATTERNS } from '../config/selectors.js';
import { UI_ELEMENT_IDS } from '../config/ui-constants.js';
import { isElementVisible } from '../utils/dom-utils.js';
import { sleep, pollUntil } from '../utils/async-utils.js';
import { STORAGE_KEYS } from '../config/storage-keys.js';
import { logger } from '../core/logger.js';

/** Tab-scoped sessionStorage keys (cleared when tab closes or run stops) */
const TEMPLATE_SESSION_KEY = 'vault_clean_delete_template_v1';
const AUTO_RESUME_SESSION_KEY = 'vault_clean_auto_resume_v1';
const NO_PROGRESS_SESSION_KEY = 'vault_clean_no_progress_v1';

class DeletionEngine {
  /** @type {boolean} Whether a deletion cycle is currently running */
  #cycleRunning = false;

  /** @type {boolean} Whether a stop has been requested */
  #stopping = false;

  /** @type {Set<AbortController>} Active in-flight request controllers */
  #activeControllers = new Set();

  /** @type {number} Timestamp when network capture started */
  #captureStartedAt = 0;

  /** @type {Array<Object>} Buffer of captured network requests */
  #capturedRequests = [];

  /** @type {number} Cycles completed with no items deleted */
  #noProgressCycles = 0;

  /** @type {number} Total deleted this run */
  #runDeleted = 0;

  /** @type {number} Cycle count */
  #cyclesCompleted = 0;

  /** @type {number|null} Run start timestamp */
  #startedAt = null;

  /** @type {string|null} In-memory Authorization header captured during calibration */
  #calibratedAuthHeader = null;

  /** @type {Set<string>} Observed backend-api method + pathname entries (no credentials) */
  #observedEndpoints = new Set();

  recordObservedEndpoint(endpoint) {
    if (typeof endpoint === 'string' && this.#observedEndpoints.size < 50) {
      this.#observedEndpoints.add(endpoint);
    }
  }

  async #ensureAuthToken() {
    const existing = memoryStore.getAuthToken();
    if (existing) return existing;
    try {
      const res = await fetch('https://chatgpt.com/api/auth/session', {
        credentials: 'include',
        cache: 'no-store'
      });
      if (!res.ok) return null;
      const data = await res.json();
      if (data && typeof data.accessToken === 'string' && data.accessToken.length >= 20) {
        memoryStore.setAuthHeaders({ authorization: `Bearer ${data.accessToken}` });
        return data.accessToken;
      }
    } catch { /* ignore */ }
    return null;
  }

  #readSessionJson(key) {
    try {
      const raw = sessionStorage.getItem(key);
      return raw ? JSON.parse(raw) : null;
    } catch {
      return null;
    }
  }

  #writeSessionJson(key, value) {
    try {
      if (value == null) sessionStorage.removeItem(key);
      else sessionStorage.setItem(key, JSON.stringify(value));
    } catch { /* ignore sessionStorage quota/security errors */ }
  }

  #setAutoResume(active) {
    try {
      if (active) sessionStorage.setItem(AUTO_RESUME_SESSION_KEY, '1');
      else {
        sessionStorage.removeItem(AUTO_RESUME_SESSION_KEY);
        sessionStorage.removeItem(NO_PROGRESS_SESSION_KEY);
      }
    } catch { /* ignore */ }
  }

  #isAutoResumeActive() {
    try {
      return sessionStorage.getItem(AUTO_RESUME_SESSION_KEY) === '1';
    } catch {
      return false;
    }
  }

  #getNoProgressCount() {
    try {
      return Number(sessionStorage.getItem(NO_PROGRESS_SESSION_KEY)) || 0;
    } catch {
      return this.#noProgressCycles;
    }
  }

  #setNoProgressCount(count) {
    this.#noProgressCycles = count;
    try {
      sessionStorage.setItem(NO_PROGRESS_SESSION_KEY, String(count));
    } catch { /* ignore */ }
  }

  constructor() {
    // Listen for network request captures from MAIN world
    secureBridge.onMessage((envelope) => {
      if (envelope.action === MESSAGE_ACTIONS.NETWORK_REQUEST_CAPTURED) {
        const payload = /** @type {Object} */ (envelope.payload);
        if (payload) {
          this.#capturedRequests.push(payload);
          // Keep buffer bounded
          if (this.#capturedRequests.length > 300) {
            this.#capturedRequests.splice(0, this.#capturedRequests.length - 300);
          }
        }
      }
    });
  }

  // ─── DOM Scanning ───────────────────────────────────────────────

  /**
   * Extracts a library file token from a checkbox bridge button's data-testid.
   * @param {Element|null} bridge - The button element.
   * @returns {string} The token string or empty string.
   */
  #extractToken(el) {
    const testID = el?.getAttribute('data-testid') || '';
    const prefix = 'artifact-checkbox-bridge-';
    if (testID.startsWith(prefix)) return testID.slice(prefix.length);
    const match = /libfile_[A-Za-z0-9_-]+/.exec(testID || el?.getAttribute('data-id') || '');
    return match ? match[0] : '';
  }

  /**
   * Gets all visible library file tokens from the DOM.
   * @returns {string[]} Array of token strings.
   */
  #getVisibleTokens() {
    const nodes = [
      ...document.querySelectorAll('button[data-testid^="artifact-checkbox-bridge-libfile_"]'),
      ...document.querySelectorAll('[data-testid*="libfile_"], [data-id^="libfile_"]')
    ];
    return [...new Set(nodes.map(el => this.#extractToken(el)).filter(Boolean))];
  }

  /**
   * Gets all visible library table rows.
   * @returns {Element[]}
   */
  #getRows() {
    return [
      ...document.querySelectorAll(
        '[data-page-table-row-item="true"] [data-page-table-selectable-row="true"]'
      )
    ].filter(isElementVisible);
  }

  /**
   * Gets the scroll root element.
   * @returns {Element}
   */
  #getScrollRoot() {
    return (
      document.querySelector('[data-scroll-root]') ||
      document.scrollingElement ||
      document.documentElement
    );
  }

  /**
   * Checks if we are on the exact /library page.
   * @returns {boolean}
   */
  #isLibraryPage() {
    return (
      location.origin === 'https://chatgpt.com' &&
      ROUTE_PATTERNS.LIBRARY_PAGE.test(location.pathname)
    );
  }

  /**
   * Normalizes text content for matching.
   * @param {Element|null} element
   * @returns {string}
   */
  #normalizedText(element) {
    return (element?.textContent || '').replace(/\s+/g, ' ').trim();
  }

  /**
   * Describes an element with its text, aria-label, title, and data-testid.
   * @param {Element|null} element
   * @returns {string}
   */
  #describe(element) {
    return [
      this.#normalizedText(element),
      element?.getAttribute?.('aria-label') || '',
      element?.getAttribute?.('title') || '',
      element?.getAttribute?.('data-testid') || ''
    ]
      .join(' ')
      .replace(/\s+/g, ' ')
      .trim();
  }

  /**
   * Switches the library view to "All" files tab.
   */
  async #switchToAll() {
    const controls = document.querySelector(
      '[data-testid="artifacts-surface-top-controls"]'
    );
    if (!controls) return;

    const allButton = [...controls.querySelectorAll('button')].find(
      btn => isElementVisible(btn) && /^(all|все)$/i.test(this.#normalizedText(btn))
    );

    if (allButton && allButton.getAttribute('aria-current') !== 'page') {
      this.#emitStatus('Switching to All files...');
      allButton.click();
      await sleep(500);
    }
  }

  /**
   * Scans the currently loaded library chunk by scrolling and collecting tokens.
   * @returns {Promise<string[]>} Array of discovered file tokens.
   */
  async #scanCurrentChunk() {
    const root = this.#getScrollRoot();
    const tokens = new Set();
    let stableRounds = 0;
    let previousCount = -1;
    let previousHeight = -1;

    root.scrollTop = 0;
    await sleep(DELAYS.SCROLL_SETTLE_DELAY_MS);

    while (!this.#stopping && this.#isLibraryPage()) {
      for (const token of this.#getVisibleTokens()) {
        tokens.add(token);
      }

      this.#emitStatus(`Scanning the loaded chunk... ${tokens.size} found`);

      const maximumTop = Math.max(0, root.scrollHeight - root.clientHeight);
      const atBottom = root.scrollTop >= maximumTop - 5;

      if (atBottom) {
        await sleep(DELAYS.SCROLL_SETTLE_DELAY_MS);

        for (const token of this.#getVisibleTokens()) {
          tokens.add(token);
        }

        const unchanged =
          tokens.size === previousCount && root.scrollHeight === previousHeight;

        stableRounds = unchanged ? stableRounds + 1 : 0;
        previousCount = tokens.size;
        previousHeight = root.scrollHeight;

        if (stableRounds >= TASK_LIMITS.SCAN_STABLE_ROUNDS) {
          break;
        }

        root.scrollTop = maximumTop;
      } else {
        root.scrollTop = Math.min(
          maximumTop,
          root.scrollTop + Math.max(500, root.clientHeight * 0.9)
        );
      }

      await sleep(DELAYS.SCROLL_STEP_DELAY_MS);
    }

    root.scrollTop = 0;
    await sleep(DELAYS.SCROLL_SETTLE_DELAY_MS);

    return [...tokens];
  }

  // ─── Network Capture & Calibration ──────────────────────────────

  /**
   * Starts capturing network requests by signaling the MAIN world.
   */
  #startCapture() {
    this.#capturedRequests = [];
    this.#captureStartedAt = Date.now();
    secureBridge.postMessage(
      MESSAGE_DIRECTIONS.ISOLATED_TO_MAIN,
      MESSAGE_ACTIONS.CAPTURE_START,
      {}
    );
  }

  /**
   * Stops capturing network requests.
   */
  #stopCapture() {
    secureBridge.postMessage(
      MESSAGE_DIRECTIONS.ISOLATED_TO_MAIN,
      MESSAGE_ACTIONS.CAPTURE_STOP,
      {}
    );
  }

  /**
   * Finds the best matching delete request from captured network traffic.
   * @param {string} sourceFull - Full token (e.g. "libfile_abc123")
   * @param {string} sourceRaw - Raw token without prefix (e.g. "abc123")
   * @returns {Object|null} Best matching captured request or null.
   */
  #chooseCapturedDeleteRequest(sourceFull, sourceRaw) {
    const candidates = this.#capturedRequests.filter(request => {
      if (request.startedAt < this.#captureStartedAt - 250) return false;
      if (['GET', 'HEAD', 'OPTIONS'].includes(request.method)) return false;

      const combined = `${request.url}\n${request.body}`;
      return combined.includes(sourceFull) || combined.includes(sourceRaw);
    });

    if (candidates.length === 0) return null;

    const scored = candidates
      .map(request => {
        const combined = `${request.url}\n${request.body}`;
        let score = 0;

        if (combined.includes(sourceFull)) score += 120;
        if (combined.includes(sourceRaw)) score += 80;
        if (request.method === 'DELETE') score += 80;
        if (/delete|trash|recall/i.test(request.url)) score += 50;
        if (/library|file|artifact/i.test(request.url)) score += 25;
        if (request.ok) score += 15;
        if (/telemetry|analytics|track|event|log/i.test(request.url)) score -= 200;

        return { request, score };
      })
      .sort((a, b) => b.score - a.score);

    return scored[0]?.score > 0 ? scored[0].request : null;
  }

  /**
   * Finds a visible delete button (not inside the panel or row actions).
   * @returns {Element|null}
   */
  #findDeleteButton() {
    const candidates = [...document.querySelectorAll('button')].filter(button => {
      if (!isElementVisible(button)) return false;
      if (button.closest(`#${UI_ELEMENT_IDS.HOST_CONTAINER}`)) return false;
      if (button.closest('[data-page-table-row-actions]')) return false;
      if (button.matches('[data-testid="confirm-delete-recall-file-button"]')) return false;
      return /(?:^|[\s(])(delete|trash|remove|удалить|корзин\p{L}*)(?:$|[\s)])/iu.test(this.#describe(button));
    });

    candidates.sort((first, second) => {
      const firstExact = /^(delete|удалить)(?:\s*\(\d+\))?$/i.test(this.#normalizedText(first)) ? 1 : 0;
      const secondExact = /^(delete|удалить)(?:\s*\(\d+\))?$/i.test(this.#normalizedText(second)) ? 1 : 0;
      return secondExact - firstExact;
    });

    return candidates[0] || null;
  }

  /**
   * Calibrates the delete request by performing one real deletion through the UI
   * and capturing the network request that ChatGPT makes.
   * @returns {Promise<Object>} Template data with { template, sourceFull, sourceRaw }.
   */
  #findConfirmDeleteButton() {
    const direct = document.querySelector('[data-testid="confirm-delete-recall-file-button"]');
    if (direct) return direct;

    const dialog = document.querySelector('[role="dialog"], [role="alertdialog"]');
    if (!dialog) return null;

    return [...dialog.querySelectorAll('button')].find(btn => {
      if (!isElementVisible(btn)) return false;
      return /(?:^|[\s(])(delete|remove|confirm|удалить|подтвердить|корзин\p{L}*)(?:$|[\s)])/iu.test(this.#describe(btn));
    }) || null;
  }

  async #calibrateDeleteRequest() {
    const rows = this.#getRows();
    const row = rows[0];
    if (!row) throw new Error('No visible file is available for calibration.');

    const bridge =
      row.querySelector('button[data-testid^="artifact-checkbox-bridge-libfile_"]') ||
      row.querySelector('[data-testid*="libfile_"]') ||
      row.querySelector('[role="checkbox"]');
    const sourceFull = this.#extractToken(bridge) || this.#extractToken(row);
    if (!bridge || !sourceFull) throw new Error('Could not read the calibration file ID.');

    const sourceRaw = sourceFull.replace(/^libfile_/, '');

    this.#emitStatus('Learning the current delete request...');
    this.#startCapture();

    bridge.click();

    await pollUntil(
      () =>
        row.getAttribute('aria-selected') === 'true' ||
        bridge.getAttribute('aria-checked') === 'true' ||
        Boolean(this.#findDeleteButton()),
      50,
      5000
    );

    const deleteButton = await pollUntil(
      () => this.#findDeleteButton(),
      50,
      8000
    );
    deleteButton.click();

    await pollUntil(
      () => this.#findConfirmDeleteButton(),
      50,
      15000
    );

    const enabledButton = await pollUntil(() => {
      const btn = this.#findConfirmDeleteButton();
      if (!btn) return null;

      const disabled =
        btn.disabled ||
        btn.hasAttribute('disabled') ||
        btn.getAttribute('aria-disabled') === 'true' ||
        btn.hasAttribute('data-visually-disabled');

      return disabled ? null : btn;
    }, 50, DELAYS.DELETE_CONFIRM_TIMEOUT_MS);

    this.#captureStartedAt = Date.now();
    enabledButton.click();

    const template = await pollUntil(
      () => this.#chooseCapturedDeleteRequest(sourceFull, sourceRaw),
      50,
      DELAYS.CALIBRATION_CAPTURE_TIMEOUT_MS
    );

    this.#stopCapture();

    const sanitizedHeaders = [];
    for (const [name, value] of template.headers || []) {
      if (String(name).toLowerCase() === 'authorization') {
        this.#calibratedAuthHeader = String(value);
      } else {
        sanitizedHeaders.push([name, value]);
      }
    }

    const templateData = {
      template: {
        url: template.url,
        method: template.method,
        headers: sanitizedHeaders,
        body: template.body
      },
      sourceFull,
      sourceRaw
    };

    this.#writeSessionJson(TEMPLATE_SESSION_KEY, templateData);

    try {
      await pollUntil(
        () => !this.#findConfirmDeleteButton(),
        50,
        DELAYS.DELETE_CONFIRM_TIMEOUT_MS
      );
    } catch { /* dialog may have already closed */ }

    return templateData;
  }

  // ─── Request Replay ─────────────────────────────────────────────

  /**
   * Replaces all occurrences of source tokens with target tokens in a string.
   * @param {string} value - Input string.
   * @param {string} sourceFull - Source full token (e.g. "libfile_abc").
   * @param {string} sourceRaw - Source raw token (e.g. "abc").
   * @param {string} targetFull - Target full token.
   * @returns {string}
   */
  #replaceEverywhere(value, sourceFull, sourceRaw, targetFull) {
    if (typeof value !== 'string') return value;
    const targetRaw = targetFull.replace(/^libfile_/, '');
    return value.split(sourceFull).join(targetFull).split(sourceRaw).join(targetRaw);
  }

  /**
   * Builds a replay fetch request from a saved template, substituting the target token.
   * @param {Object} savedTemplate - Template data from calibration.
   * @param {string} targetFull - Target file token to delete.
   * @returns {{ url: string, init: RequestInit }}
   */
  #buildReplayRequest(savedTemplate, targetFull) {
    const { template, sourceFull, sourceRaw } = savedTemplate;

    const blockedHeaders = new Set([
      'accept-encoding', 'connection', 'content-length', 'cookie',
      'host', 'origin', 'referer', 'sec-fetch-dest', 'sec-fetch-mode',
      'sec-fetch-site', 'user-agent'
    ]);

    const headers = new Headers();
    for (const [name, value] of template.headers || []) {
      if (!blockedHeaders.has(String(name).toLowerCase())) {
        try { headers.set(name, value); } catch { /* browser-controlled header */ }
      }
    }

    const liveAuth = memoryStore.getHeaders().authorization || this.#calibratedAuthHeader;
    if (liveAuth && !headers.has('authorization')) {
      try { headers.set('authorization', liveAuth); } catch { /* ignore */ }
    }

    const url = this.#replaceEverywhere(template.url, sourceFull, sourceRaw, targetFull);
    const body = this.#replaceEverywhere(template.body || '', sourceFull, sourceRaw, targetFull);

    const init = {
      method: template.method,
      headers,
      credentials: 'include',
      cache: 'no-store'
    };

    if (!['GET', 'HEAD'].includes(template.method) && body !== '') {
      init.body = body;
    }

    return { url, init };
  }

  /**
   * Calculates retry delay with exponential backoff and optional Retry-After header.
   * @param {number} attempt - Current attempt number.
   * @param {Response} [response] - HTTP response for Retry-After header.
   * @returns {number} Delay in ms.
   */
  #retryDelay(attempt, response) {
    const retryAfter = Number(response?.headers?.get?.('retry-after'));
    if (Number.isFinite(retryAfter) && retryAfter > 0) {
      return Math.min(30000, retryAfter * 1000);
    }
    return Math.min(20000, 350 * (2 ** attempt) + Math.floor(Math.random() * 300));
  }

  /**
   * Deletes a single token by replaying the calibrated request.
   * @param {string} token - File token to delete.
   * @param {Object} savedTemplate - Calibrated template.
   * @returns {Promise<{ complete: boolean, deleted: boolean }>}
   */
  async #deleteToken(token, savedTemplate) {
    for (let attempt = 0; attempt <= TASK_LIMITS.MAX_RETRIES_PER_TASK; attempt++) {
      if (this.#stopping || !this.#isLibraryPage()) {
        throw new Error('Stopped.');
      }

      const { url, init } = this.#buildReplayRequest(savedTemplate, token);

      const controller = new AbortController();
      this.#activeControllers.add(controller);
      init.signal = controller.signal;

      let response;
      try {
        await rateLimiter.throttle(controller.signal);
        response = await fetch(url, init);
      } catch (error) {
        this.#activeControllers.delete(controller);
        if (this.#stopping || error?.name === 'AbortError') throw error;
        if (attempt >= TASK_LIMITS.MAX_RETRIES_PER_TASK) throw error;
        await sleep(this.#retryDelay(attempt));
        continue;
      }

      this.#activeControllers.delete(controller);

      if (response.ok) {
        rateLimiter.registerSuccess();
        return { complete: true, deleted: true };
      }

      if (response.status === 404 || response.status === 409) {
        return { complete: true, deleted: false };
      }

      if (response.status === 429 || response.status >= 500) {
        if (response.status === 429) rateLimiter.registerRateLimitError();
        if (attempt >= TASK_LIMITS.MAX_RETRIES_PER_TASK) {
          throw new Error(`Request failed with ${response.status}.`);
        }
        await sleep(this.#retryDelay(attempt, response));
        continue;
      }

      if (response.status === 401 || response.status === 403) {
        const error = new Error(`Saved request expired (${response.status}).`);
        error.expiredTemplate = true;
        throw error;
      }

      let details = '';
      try { details = (await response.text()).slice(0, 180); } catch { details = ''; }
      throw new Error(`Delete failed (${response.status})${details ? `: ${details}` : ''}`);
    }

    return { complete: false, deleted: false };
  }

  /**
   * Runs a concurrent worker pool to delete multiple tokens in parallel.
   * @param {string[]} tokens - Array of tokens to delete.
   * @param {Object} savedTemplate - Calibrated template.
   * @returns {Promise<{ deleted: number, completed: number, failed: number, expiredTemplate: boolean }>}
   */
  async #runWorkerPool(tokens, savedTemplate) {
    let nextIndex = 0;
    let deleted = 0;
    let completed = 0;
    let failed = 0;
    let expiredTemplate = false;
    const totalDeleted = (await storageService.get(STORAGE_KEYS.TOTAL_DELETED_COUNT)) || 0;

    stateStore.setState({
      currentBatchTotal: tokens.length,
      currentBatchProcessed: 0
    });

    const worker = async () => {
      while (!this.#stopping && this.#isLibraryPage()) {
        const index = nextIndex++;
        if (index >= tokens.length) return;

        const token = tokens[index];
        try {
          const result = await this.#deleteToken(token, savedTemplate);
          if (result.complete) completed++;
          if (result.deleted) deleted++;
        } catch (error) {
          failed++;
          if (error?.expiredTemplate) expiredTemplate = true;
          logger.warn(`Failed to delete token: ${token}`, error);
        }

        stateStore.setState({ currentBatchProcessed: completed + failed });
        this.#emitStatus(
          `Current chunk: ${completed + failed}/${tokens.length} processed. ` +
          `${totalDeleted + deleted} deleted in total.`
        );
      }
    };

    const workerCount = Math.min(TASK_LIMITS.MAX_CONCURRENT_DELETIONS, tokens.length);
    await Promise.all(Array.from({ length: workerCount }, () => worker()));

    return { deleted, completed, failed, expiredTemplate };
  }

  // ─── Lifecycle ──────────────────────────────────────────────────

  async #fetchLibraryNodesDirect(token) {
    const headers = { Authorization: `Bearer ${token}`, Accept: 'application/json' };
    const collected = [];
    const seen = new Set();
    let cursor = null;
    let offset = 0;

    for (let page = 0; page < 200; page++) {
      if (this.#stopping) break;
      const url = new URL('https://chatgpt.com/backend-api/files/library/nodes');
      url.searchParams.set('limit', '100');
      if (cursor) url.searchParams.set('cursor', cursor);
      else if (offset > 0) url.searchParams.set('offset', String(offset));

      const res = await fetch(url.toString(), { headers, credentials: 'include', cache: 'no-store' });
      if (!res.ok) {
        return page === 0 ? { supported: false, status: res.status, ids: [] } : { supported: true, status: 200, ids: collected };
      }

      const data = await res.json();
      const rawList = Array.isArray(data?.items)
        ? data.items
        : Array.isArray(data?.nodes)
          ? data.nodes
          : Array.isArray(data)
            ? data
            : null;

      if (!rawList) return { supported: false, status: 200, ids: [] };

      let addedThisPage = 0;
      for (const item of rawList) {
        if (!item || typeof item !== 'object') continue;
        const kind = String(item.type || item.kind || item.node_type || '').toLowerCase();
        if (kind === 'folder' || kind === 'directory') continue;
        const id = item.id || item.file_id || item.node_id;
        if (typeof id === 'string' && id && !seen.has(id)) {
          seen.add(id);
          collected.push(id);
          addedThisPage++;
        }
      }

      this.#emitStatus(`API scan: ${collected.length} files found...`);

      const nextCursor = data?.cursor || data?.next_cursor || null;
      if (nextCursor && nextCursor !== cursor) {
        cursor = nextCursor;
      } else if (Array.isArray(data?.nodes) && addedThisPage === 100) {
        offset += rawList.length;
      } else {
        break;
      }
    }

    return { supported: true, status: 200, ids: collected };
  }

  async #deleteViaDirectApi(fileId, token, useSoftDeleteBody) {
    const url = `https://chatgpt.com/backend-api/files/library/files/${encodeURIComponent(fileId)}`;
    for (let attempt = 0; attempt <= TASK_LIMITS.MAX_RETRIES_PER_TASK; attempt++) {
      if (this.#stopping || !this.#isLibraryPage()) throw new Error('Stopped.');

      const controller = new AbortController();
      this.#activeControllers.add(controller);

      const headers = { Authorization: `Bearer ${token}` };
      const init = {
        method: 'DELETE',
        headers,
        credentials: 'include',
        cache: 'no-store',
        signal: controller.signal
      };
      if (useSoftDeleteBody) {
        headers['Content-Type'] = 'application/json';
        init.body = JSON.stringify({ soft_delete: true });
      }

      let response;
      try {
        await rateLimiter.throttle(controller.signal);
        response = await fetch(url, init);
      } catch (error) {
        this.#activeControllers.delete(controller);
        if (this.#stopping || error?.name === 'AbortError') throw error;
        if (attempt >= TASK_LIMITS.MAX_RETRIES_PER_TASK) throw error;
        await sleep(this.#retryDelay(attempt));
        continue;
      }

      this.#activeControllers.delete(controller);

      if (response.ok) {
        rateLimiter.registerSuccess();
        return { complete: true, deleted: true, status: response.status };
      }
      if (response.status === 404 || response.status === 409) {
        return { complete: true, deleted: false, status: response.status };
      }
      if (response.status === 429 || response.status >= 500) {
        if (response.status === 429) rateLimiter.registerRateLimitError();
        if (attempt >= TASK_LIMITS.MAX_RETRIES_PER_TASK) {
          return { complete: false, deleted: false, status: response.status };
        }
        await sleep(this.#retryDelay(attempt, response));
        continue;
      }
      return { complete: false, deleted: false, status: response.status };
    }
    return { complete: false, deleted: false, status: 0 };
  }

  async #tryDirectApiClean() {
    const token = await this.#ensureAuthToken();
    if (!token) return false;

    this.#emitStatus('Checking direct Space/Library API...');
    const scan = await this.#fetchLibraryNodesDirect(token);
    if (!scan.supported) {
      logger.info(`Direct API /files/library/nodes unavailable (HTTP ${scan.status}); falling back to DOM mode.`);
      return false;
    }

    const ids = scan.ids;
    if (ids.length === 0) {
      if (this.#getVisibleTokens().length > 0 || this.#getRows().length > 0) {
        logger.info('Direct API returned 0 items while DOM shows rows; falling back to DOM mode.');
        return false;
      }
      this.#setAutoResume(false);
      stateStore.setState({ executionState: EXECUTION_STATES.COMPLETED });
      const totalDeleted = (await storageService.get(STORAGE_KEYS.TOTAL_DELETED_COUNT)) || 0;
      this.#emitStatus(`Finished. ${totalDeleted.toLocaleString()} files deleted in total.`, 'success');
      return true;
    }

    // Verify delete endpoint on the first file before fanning out workers.
    let useSoftDeleteBody = true;
    let firstRes = await this.#deleteViaDirectApi(ids[0], token, true);
    if (!firstRes.complete && (firstRes.status === 400 || firstRes.status === 422)) {
      useSoftDeleteBody = false;
      firstRes = await this.#deleteViaDirectApi(ids[0], token, false);
    }
    if (!firstRes.complete) {
      logger.warn(`Direct API DELETE failed on probe (HTTP ${firstRes.status}); falling back to DOM calibration.`);
      return false;
    }

    let deleted = firstRes.deleted ? 1 : 0;
    let completed = 1;
    let failed = 0;

    if (deleted > 0) {
      const newTotal = await storageService.incrementTotalDeleted(1);
      await storageService.set(STORAGE_KEYS.LAST_CLEANUP_TIMESTAMP, Date.now());
      this.#runDeleted += 1;
      stateStore.setState({ totalDeletedCount: newTotal });
    }

    const remaining = ids.slice(1);
    const baseTotal = (await storageService.get(STORAGE_KEYS.TOTAL_DELETED_COUNT)) || 0;
    stateStore.setState({ currentBatchTotal: ids.length, currentBatchProcessed: completed });

    let nextIndex = 0;
    let batchDeleted = 0;
    const worker = async () => {
      while (!this.#stopping && this.#isLibraryPage()) {
        const idx = nextIndex++;
        if (idx >= remaining.length) return;
        try {
          const res = await this.#deleteViaDirectApi(remaining[idx], token, useSoftDeleteBody);
          if (res.complete) completed++;
          else failed++;
          if (res.deleted) {
            deleted++;
            batchDeleted++;
          }
        } catch (err) {
          failed++;
          logger.warn(`Direct delete failed for ${remaining[idx]}`, err);
        }
        stateStore.setState({ currentBatchProcessed: completed + failed });
        this.#emitStatus(`API clean: ${completed + failed}/${ids.length} processed. ${baseTotal + batchDeleted} deleted.`);
      }
    };

    const workerCount = Math.min(TASK_LIMITS.MAX_CONCURRENT_DELETIONS, remaining.length);
    if (workerCount > 0) {
      await Promise.all(Array.from({ length: workerCount }, () => worker()));
    }

    if (batchDeleted > 0) {
      const newTotal = await storageService.incrementTotalDeleted(batchDeleted);
      await storageService.set(STORAGE_KEYS.LAST_CLEANUP_TIMESTAMP, Date.now());
      this.#runDeleted += batchDeleted;
      stateStore.setState({ totalDeletedCount: newTotal });
    }

    this.#setAutoResume(false);
    this.#writeSessionJson(TEMPLATE_SESSION_KEY, null);
    stateStore.setState({
      executionState: this.#stopping ? EXECUTION_STATES.CANCELLED : EXECUTION_STATES.COMPLETED
    });
    const finalTotal = (await storageService.get(STORAGE_KEYS.TOTAL_DELETED_COUNT)) || 0;
    this.#emitStatus(
      `Done via API: ${deleted} deleted (${failed} failed). Total: ${finalTotal.toLocaleString()}.`,
      failed > 0 ? 'error' : 'success'
    );
    return true;
  }

  /**
   * Waits for Space/Library content to be loaded and visible.
   * @returns {Promise<boolean>}
   */
  async #waitForLibraryContent() {
    try {
      await pollUntil(
        () =>
          this.#isLibraryPage() &&
          (
            document.querySelector('[data-testid="artifacts-surface-library-toolbar-controls"]') ||
            this.#getVisibleTokens().length > 0 ||
            this.#getRows().length > 0 ||
            document.querySelector('main')
          ),
        100,
        10000
      );
    } catch { /* continue to file check */ }

    for (let attempt = 0; attempt < 12; attempt++) {
      if (this.#getVisibleTokens().length > 0) return true;
      this.#emitStatus(`Waiting for Space/Library files... ${attempt + 1}/12`);
      await sleep(400);
    }

    return this.#getVisibleTokens().length > 0;
  }

  /**
   * Emits a status update via the event bus.
   * @param {string} message - Status message.
   * @param {'normal'|'success'|'error'} [type='normal'] - Status type.
   */
  #emitStatus(message, type = 'normal') {
    eventBus.emit(SYSTEM_EVENTS.TASK_PROGRESS, {
      statusMessage: message,
      statusType: type,
      runDeleted: this.#runDeleted,
      cyclesCompleted: this.#cyclesCompleted,
      startedAt: this.#startedAt
    });
    logger.info(`[Status] ${message}`);
  }

  /**
   * Runs a single deletion cycle: scan → calibrate → parallel delete → reload.
   * @returns {Promise<void>}
   */
  async #runOneCycle() {
    if (this.#cycleRunning || !this.#isLibraryPage()) return;

    this.#cycleRunning = true;
    this.#stopping = false;

    stateStore.setState({ executionState: EXECUTION_STATES.RUNNING });

    try {
      const handledByApi = await this.#tryDirectApiClean();
      if (handledByApi) {
        this.#cycleRunning = false;
        return;
      }

      await this.#waitForLibraryContent();
      await this.#switchToAll();

      const tokens = await this.#scanCurrentChunk();

      if (tokens.length === 0) {
        this.#setAutoResume(false);
        this.#writeSessionJson(TEMPLATE_SESSION_KEY, null);
        stateStore.setState({ executionState: EXECUTION_STATES.COMPLETED });
        const totalDeleted = (await storageService.get(STORAGE_KEYS.TOTAL_DELETED_COUNT)) || 0;
        this.#emitStatus(
          `No files detected in DOM. Click Diag to inspect Space endpoints. Total: ${totalDeleted.toLocaleString()}.`,
          'error'
        );
        this.#cycleRunning = false;
        return;
      }

      this.#emitStatus(`Found ${tokens.length} files in this chunk.`);

      // Load or calibrate the delete request template
      let savedTemplate = this.#readSessionJson(TEMPLATE_SESSION_KEY);
      let calibrationToken = null;
      let calibrationDeleted = 0;

      if (savedTemplate && !memoryStore.getAuthToken() && !this.#calibratedAuthHeader) {
        try {
          await pollUntil(() => memoryStore.getAuthToken(), 100, 5000);
        } catch {
          savedTemplate = null;
        }
      }

      if (!savedTemplate) {
        savedTemplate = await this.#calibrateDeleteRequest();
        calibrationToken = savedTemplate.sourceFull;
        calibrationDeleted = 1;

        const newTotal = await storageService.incrementTotalDeleted(1);
        await storageService.set(STORAGE_KEYS.LAST_CLEANUP_TIMESTAMP, Date.now());
        this.#runDeleted++;
        stateStore.setState({ totalDeletedCount: newTotal });
      }

      // Filter out the calibration token if we just used it
      const remainingTokens = calibrationToken
        ? tokens.filter(t => t !== calibrationToken)
        : tokens;

      let results = { deleted: 0, completed: 0, failed: 0, expiredTemplate: false };

      if (remainingTokens.length > 0) {
        this.#emitStatus(
          `Starting ${Math.min(TASK_LIMITS.MAX_CONCURRENT_DELETIONS, remainingTokens.length)} parallel deletion workers...`
        );
        results = await this.#runWorkerPool(remainingTokens, savedTemplate);
      }

      // Clear expired template
      if (results.expiredTemplate) {
        this.#writeSessionJson(TEMPLATE_SESSION_KEY, null);
        this.#calibratedAuthHeader = null;
      }

      const cycleDeleted = calibrationDeleted + results.deleted;
      const madeProgress = cycleDeleted > 0 || results.completed > 0;
      const nextNoProgress = madeProgress ? 0 : this.#getNoProgressCount() + 1;
      this.#setNoProgressCount(nextNoProgress);

      // Update persistent metrics
      if (results.deleted > 0) {
        const newTotal = await storageService.incrementTotalDeleted(results.deleted);
        await storageService.set(STORAGE_KEYS.LAST_CLEANUP_TIMESTAMP, Date.now());
        this.#runDeleted += results.deleted;
        stateStore.setState({ totalDeletedCount: newTotal });
      }
      this.#cyclesCompleted++;

      // Check if we should stop due to no progress
      if (nextNoProgress >= TASK_LIMITS.MAX_NO_PROGRESS_CYCLES) {
        this.#setAutoResume(false);
        this.#writeSessionJson(TEMPLATE_SESSION_KEY, null);
        stateStore.setState({ executionState: EXECUTION_STATES.COMPLETED });
        this.#emitStatus(
          `Stopped after ${TASK_LIMITS.MAX_NO_PROGRESS_CYCLES} cycles without progress. ` +
          'Reload the Library and press Start again.',
          'error'
        );
        this.#cycleRunning = false;
        return;
      }

      const totalDeleted = (await storageService.get(STORAGE_KEYS.TOTAL_DELETED_COUNT)) || 0;
      this.#emitStatus(
        `Deleted ${cycleDeleted.toLocaleString()} in this cycle. ` +
        `${totalDeleted.toLocaleString()} deleted in total. Reloading...`,
        results.failed ? 'error' : 'success'
      );

      this.#cycleRunning = false;
      await sleep(DELAYS.RELOAD_DELAY_MS);

      if (!this.#stopping && this.#isLibraryPage()) {
        location.reload();
      }
    } catch (error) {
      this.#cycleRunning = false;

      const message = error instanceof Error ? error.message : String(error);

      if (!this.#stopping && this.#isLibraryPage()) {
        const nextNoProgress = this.#getNoProgressCount() + 1;
        this.#setNoProgressCount(nextNoProgress);
        this.#writeSessionJson(TEMPLATE_SESSION_KEY, null);
        this.#calibratedAuthHeader = null;

        if (nextNoProgress >= TASK_LIMITS.MAX_NO_PROGRESS_CYCLES) {
          this.#setAutoResume(false);
          this.#emitStatus(`Stopped after repeated errors: ${message}`, 'error');
          stateStore.setState({ executionState: EXECUTION_STATES.ERROR });
        } else {
          this.#emitStatus(`Cycle error: ${message} Reloading and retrying...`, 'error');
          await sleep(1500);
          location.reload();
        }
      } else {
        this.#setAutoResume(false);
        this.#emitStatus(`Stopped: ${message}`, 'error');
        stateStore.setState({ executionState: EXECUTION_STATES.CANCELLED });
      }

      logger.error('[DeletionEngine] Cycle error:', error);
    }
  }

  // ─── Public API ─────────────────────────────────────────────────

  /**
   * Starts the deletion process with user confirmation.
   * @returns {Promise<void>}
   */
  async startCleaning() {
    if (this.#cycleRunning || !this.#isLibraryPage()) return;

    const confirmation = prompt(
      'This will continuously delete every ChatGPT Library file.\n\n' +
      'It will reload the Library after each loaded chunk and continue automatically.\n\n' +
      'Type DELETE ALL to begin:'
    );

    if (confirmation !== 'DELETE ALL') {
      this.#emitStatus('Cancelled. Nothing was changed.');
      return;
    }

    this.#stopping = false;
    this.#runDeleted = 0;
    this.#cyclesCompleted = 0;
    this.#setNoProgressCount(0);
    this.#startedAt = Date.now();
    this.#calibratedAuthHeader = null;

    this.#writeSessionJson(TEMPLATE_SESSION_KEY, null);
    this.#setAutoResume(true);

    this.#emitStatus('Starting...');
    this.#runOneCycle();
  }

  /**
   * Automatically resumes cleaning after a cycle reload if this tab was mid-run.
   */
  maybeAutoResume() {
    if (this.#isAutoResumeActive() && this.#isLibraryPage()) {
      this.resumeAfterReload();
    }
  }

  /**
   * Resumes an active deletion (e.g. after page reload).
   */
  resumeAfterReload() {
    if (this.#cycleRunning || !this.#isLibraryPage()) return;

    const totalDeleted = stateStore.getState().totalDeletedCount;
    this.#emitStatus(`Resuming automatically. ${totalDeleted.toLocaleString()} deleted so far...`);

    setTimeout(() => this.#runOneCycle(), DELAYS.CYCLE_START_DELAY_MS);
  }

  /** Pauses active cleaning process */
  pauseCleaning() {
    this.#stopping = true;
    this.#setAutoResume(false);

    for (const controller of this.#activeControllers) {
      try { controller.abort(); } catch { /* ignore */ }
    }
    this.#activeControllers.clear();
    this.#stopCapture();
    this.#cycleRunning = false;

    stateStore.setState({ executionState: EXECUTION_STATES.PAUSED });
    this.#emitStatus('Paused. Press Resume to continue.');
  }

  /** Resumes paused cleaning process */
  resumeCleaning() {
    this.#stopping = false;
    this.#setAutoResume(true);
    this.#runOneCycle();
  }

  /** Cancels and stops active cleaning process */
  cancelCleaning() {
    this.#stopping = true;
    this.#setAutoResume(false);
    this.#writeSessionJson(TEMPLATE_SESSION_KEY, null);
    this.#calibratedAuthHeader = null;

    for (const controller of this.#activeControllers) {
      try { controller.abort(); } catch { /* ignore */ }
    }
    this.#activeControllers.clear();
    this.#stopCapture();

    stateStore.setState({ executionState: EXECUTION_STATES.CANCELLED });

    if (this.#isLibraryPage()) {
      const totalDeleted = stateStore.getState().totalDeletedCount;
      this.#emitStatus(
        `Stopped. ${totalDeleted.toLocaleString()} files deleted in total.`,
        'error'
      );
    }

    this.#cycleRunning = false;
  }

  /**
   * Runs read-only diagnostics on the current Space/Library page and copies safe JSON to clipboard.
   */
  async runDiagnostics() {
    const token = await this.#ensureAuthToken();
    const apiProbes = {};
    const probeUrls = [
      '/backend-api/files/library/nodes?limit=5',
      '/backend-api/files?limit=5',
      '/backend-api/my_files?limit=5'
    ];

    if (token) {
      for (const pathUrl of probeUrls) {
        try {
          const res = await fetch(`https://chatgpt.com${pathUrl}`, {
            headers: { Authorization: `Bearer ${token}`, Accept: 'application/json' },
            credentials: 'include',
            cache: 'no-store'
          });
          let keys = [];
          let sampleItemKeys = [];
          if (res.ok) {
            try {
              const json = await res.json();
              keys = json && typeof json === 'object' ? Object.keys(json).slice(0, 10) : [];
              const arr = json?.items || json?.nodes || json?.data || (Array.isArray(json) ? json : null);
              if (Array.isArray(arr) && arr[0] && typeof arr[0] === 'object') {
                sampleItemKeys = Object.keys(arr[0]).slice(0, 12);
              }
            } catch { /* non-JSON */ }
          }
          apiProbes[pathUrl] = { status: res.status, keys, sampleItemKeys };
        } catch (err) {
          apiProbes[pathUrl] = { error: String(err) };
        }
      }
    }

    const mainRoot = document.querySelector('main') || document.body;
    const testIds = [...new Set(
      [...mainRoot.querySelectorAll('[data-testid]')]
        .map(el => el.getAttribute('data-testid'))
        .filter(Boolean)
    )].slice(0, 35);

    const report = {
      pathname: location.pathname,
      hasAuthToken: Boolean(token),
      visibleLibfileTokens: this.#getVisibleTokens().length,
      visibleRows: this.#getRows().length,
      checkboxesInMain: mainRoot.querySelectorAll('[role="checkbox"], input[type="checkbox"]').length,
      apiProbes,
      observedBackendApis: [...this.#observedEndpoints].slice(0, 25),
      sampleTestIds: testIds
    };

    const jsonText = JSON.stringify(report, null, 2);
    logger.info(`Diag: path=${report.pathname} auth=${report.hasAuthToken} tokens=${report.visibleLibfileTokens} rows=${report.visibleRows} probes=${JSON.stringify(apiProbes)}`);
    logger.info(`Observed APIs: ${report.observedBackendApis.join(' | ') || 'none yet (scroll/refresh)'}`);

    try {
      await navigator.clipboard.writeText(jsonText);
      this.#emitStatus('Diagnostics copied to clipboard.', 'success');
    } catch {
      console.info('[VaultClean:Diag]', jsonText);
      this.#emitStatus('Diagnostics logged to Console (F12).', 'normal');
    }
    return report;
  }

  /**
   * Returns whether a cycle is currently running.
   * @returns {boolean}
   */
  get isRunning() {
    return this.#cycleRunning;
  }
}

export const deletionEngine = new DeletionEngine();
