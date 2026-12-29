/**
 * @fileoverview ISOLATED World Content Script Entry Point for Vault Clean.
 * Bootstraps the application, sets up secure communication, and initializes UI/observers.
 * Also initializes the deletion engine for auto-resume on page reload.
 * @module entrypoints/isolated-content
 */

import { secureBridge } from '../src/core/secure-bridge.js';
import { lifecycleManager } from '../src/core/lifecycle-manager.js';
import { uiManager } from '../src/ui/ui-manager.js';
import { routeObserver } from '../src/observers/route-observer.js';
import { domObserver } from '../src/observers/dom-observer.js';
import { memoryStore } from '../src/services/memory-store.js';
import { deletionEngine } from '../src/services/deletion-engine.js';
import { storageService } from '../src/services/storage-service.js';
import { stateStore } from '../src/core/state-store.js';
import { MESSAGE_ACTIONS, MESSAGE_DIRECTIONS } from '../src/core/message-types.js';
import { logger } from '../src/core/logger.js';

(function bootstrapVaultClean() {
  if (window.__VAULT_CLEAN_BOOTSTRAPPED__) return;
  window.__VAULT_CLEAN_BOOTSTRAPPED__ = true;

  logger.info('Bootstrapping Vault Clean in ISOLATED content script...');

  // 1. Initialize secure bridge to accept messages from MAIN world
  secureBridge.initialize();

  // 2. Register handler for intercepted authentication headers
  secureBridge.onMessage((envelope) => {
    if (envelope.action === MESSAGE_ACTIONS.AUTH_HEADERS_CAPTURED) {
      const payload = /** @type {{ headers?: Record<string, string> }} */ (envelope.payload);
      if (payload && payload.headers) {
        memoryStore.setAuthHeaders(payload.headers);
      }
    } else if (envelope.action === MESSAGE_ACTIONS.API_URL_OBSERVED) {
      const payload = /** @type {{ endpoint?: string }} */ (envelope.payload);
      if (payload && payload.endpoint) {
        deletionEngine.recordObservedEndpoint(payload.endpoint);
      }
    }
  });

  async function hydrateAuthFromSession() {
    if (memoryStore.getAuthToken()) return;
    try {
      const res = await fetch('https://chatgpt.com/api/auth/session', {
        credentials: 'include',
        cache: 'no-store'
      });
      if (!res.ok) return;
      const data = await res.json();
      if (data && typeof data.accessToken === 'string' && data.accessToken.length >= 20) {
        memoryStore.setAuthHeaders({ authorization: `Bearer ${data.accessToken}` });
      }
    } catch { /* fallback to intercepted headers */ }
  }

  if (typeof chrome !== 'undefined' && chrome.runtime?.onMessage) {
    chrome.runtime.onMessage.addListener((message, _sender, sendResponse) => {
      if (message && message.type === 'VAULT_CLEAN_POPUP_STATUS_REQUEST') {
        const hasAuth = Boolean(memoryStore.getAuthToken());
        sendResponse({
          alive: true,
          isAuthenticated: hasAuth,
          route: window.location.pathname
        });
      }
      return false;
    });
  }

  storageService.get('vault_clean_total_deleted_count').then((total) => {
    if (typeof total === 'number' && total > 0) {
      stateStore.setState({ totalDeletedCount: total });
    }
  }).catch(() => {});

  // Content script runs at document_start, so DOM mounting must wait for document.body.
  const mountWhenBodyReady = () => {
    uiManager.initialize();
    lifecycleManager.initialize();
    routeObserver.startObserving();
    domObserver.startObserving();

    window.postMessage({
      direction: MESSAGE_DIRECTIONS.ISOLATED_TO_MAIN,
      action: MESSAGE_ACTIONS.BRIDGE_PING,
      nonce: secureBridge.getSessionNonce(),
      timestamp: Date.now(),
      payload: {}
    }, 'https://chatgpt.com');

    hydrateAuthFromSession();
    deletionEngine.maybeAutoResume();
    logger.info('Vault Clean initialization complete.');
  };

  if (document.body) {
    mountWhenBodyReady();
  } else {
    document.addEventListener('DOMContentLoaded', mountWhenBodyReady, { once: true });
  }
})();
