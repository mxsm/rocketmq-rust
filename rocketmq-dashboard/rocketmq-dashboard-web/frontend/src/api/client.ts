import { t, type Message } from '../i18n';
import type { ApiResponse } from '../types/api';

const apiBaseUrl = import.meta.env.VITE_API_BASE_URL ?? '';
export const auditWarningMessage = 'The operation completed, but its audit record could not be stored.';

export class AuditWriteWarning extends CustomEvent<string> {
  constructor() {
    super('rocketmq-audit-warning', { detail: auditWarningMessage });
  }
}

export class ApiClientError extends Error {
  private messageKey?: Message;

  static localized(code: string, message: Message, options?: { status?: number; details?: Record<string, unknown> }) {
    const error = new ApiClientError(code, message, options);
    error.messageKey = message;
    return error;
  }

  get displayMessage() {
    return this.messageKey ? t(this.messageKey) : this.message;
  }

  readonly code: string;
  readonly status: number | null;
  readonly details: Readonly<Record<string, unknown>>;

  constructor(
    code: string,
    message: string,
    options: { status?: number; details?: Record<string, unknown> } = {}
  ) {
    super(message);
    this.name = 'ApiClientError';
    this.code = code;
    this.status = options.status ?? null;
    this.details = options.details ?? {};
  }
}

export function userErrorMessage(error: unknown, fallback: string): string {
  return error instanceof ApiClientError ? error.displayMessage : fallback;
}

function notifyAuthenticationExpired() {
  window.dispatchEvent(new Event('rocketmq-auth-expired'));
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function decodeResponse<T>(value: unknown): ApiResponse<T> | null {
  if (!isRecord(value)
    || typeof value.success !== 'boolean'
    || typeof value.code !== 'string'
    || typeof value.message !== 'string') {
    return null;
  }
  if (value.details !== undefined && !isRecord(value.details)) return null;
  return value as unknown as ApiResponse<T>;
}

/** The user-facing text for a public error code from the backend. */
export function safeServerErrorMessage(code: string, status: number): Message {
  switch (code) {
    case 'AUTH_ERROR':
    case 'AUTH_TOKEN_AMBIGUOUS':
      return 'Authentication failed.';
    case 'FORBIDDEN':
      return 'Permission was denied.';
    case 'VALIDATION_ERROR':
    case 'core.argument.invalid':
    case 'INVALID_JSON':
    case 'INVALID_JSON_DATA':
    case 'INVALID_QUERY':
    case 'INVALID_PATH':
      return 'The request is invalid.';
    case 'UNSUPPORTED_MEDIA_TYPE':
      return 'The request must use JSON.';
    case 'PAYLOAD_TOO_LARGE':
      return 'The request is too large.';
    case 'NOT_FOUND':
    case 'API_ROUTE_NOT_FOUND':
      return 'The requested resource was not found.';
    case 'METHOD_NOT_ALLOWED':
      return 'The requested operation is not allowed.';
    case 'client.lifecycle.not_started':
    case 'client.component.unavailable':
      return 'The admin service is unavailable.';
    case 'client.lifecycle.invalid_state':
      return 'The admin operation cannot continue because its target state changed.';
    case 'tools.operation.failed':
      return 'The RocketMQ administration operation failed.';
    case 'CONFIG_ERROR':
      return 'Dashboard configuration is invalid.';
    case 'NOT_IMPLEMENTED':
      return 'The requested operation is not implemented.';
    case 'INTERNAL_ERROR':
    case 'MISSING_REQUEST_CONTEXT':
    case 'REQUEST_BODY_ERROR':
      return 'The dashboard request could not be completed.';
    default:
      if (status === 401) return 'Authentication failed.';
      if (status === 403) return 'Permission was denied.';
      if (status === 404) return 'The requested resource was not found.';
      return 'The dashboard request failed.';
  }
}

async function request<T>(path: string, init: RequestInit, headers?: Record<string, string>): Promise<T> {
  init.signal?.throwIfAborted();
  let response: Response;
  try {
    response = await fetch(`${apiBaseUrl}${path}`, {
      ...init,
      credentials: 'include',
      headers: {
        'Content-Type': 'application/json',
        ...headers
      }
    });
  } catch {
    init.signal?.throwIfAborted();
    throw ApiClientError.localized('NETWORK_ERROR', 'Unable to reach the dashboard backend.');
  }

  init.signal?.throwIfAborted();
  if (response.status === 401) notifyAuthenticationExpired();
  if (response.headers.get('x-dashboard-audit') === 'failed') {
    window.dispatchEvent(new AuditWriteWarning());
  }

  const responseText = await response.text();
  init.signal?.throwIfAborted();
  if (responseText.trim() === '') {
    throw ApiClientError.localized(
      'EMPTY_RESPONSE',
      response.ok ? 'The dashboard backend returned no data.' : 'The dashboard request failed.',
      { status: response.status }
    );
  }

  let decoded: unknown;
  try {
    decoded = JSON.parse(responseText);
  } catch {
    throw ApiClientError.localized('INVALID_RESPONSE', 'The dashboard backend returned an invalid response.', {
      status: response.status
    });
  }
  const payload = decodeResponse<T>(decoded);
  if (!payload) {
    throw ApiClientError.localized('INVALID_RESPONSE', 'The dashboard backend returned an invalid response.', {
      status: response.status
    });
  }

  if (!response.ok || !payload.success) {
    if (response.status === 401 || payload.code === 'AUTH_ERROR' || payload.code === 'AUTH_TOKEN_AMBIGUOUS') {
      notifyAuthenticationExpired();
    }
    throw ApiClientError.localized(payload.code, safeServerErrorMessage(payload.code, response.status), {
      status: response.status,
      details: payload.details
    });
  }
  if (payload.data === undefined || payload.data === null) {
    throw ApiClientError.localized('EMPTY_RESPONSE', 'The server returned no data.', { status: response.status });
  }
  return payload.data;
}

export function createApiClient(options?: { headers?: Record<string, string>; signal?: AbortSignal }) {
  const headers = { ...options?.headers };
  const signal = options?.signal;
  return {
    get: <T>(path: string) => request<T>(path, signal ? { signal } : {}, headers),
    post: <T>(path: string, body?: unknown) =>
      request<T>(path, {
        method: 'POST',
        body: body === undefined ? undefined : JSON.stringify(body),
        ...(signal && { signal })
      }, headers),
    put: <T>(path: string, body?: unknown) =>
      request<T>(path, {
        method: 'PUT',
        body: body === undefined ? undefined : JSON.stringify(body),
        ...(signal && { signal })
      }, headers),
    delete: <T>(path: string, body?: unknown) =>
      request<T>(path, {
        method: 'DELETE',
        body: body === undefined ? undefined : JSON.stringify(body),
        ...(signal && { signal })
      }, headers)
  };
}

export const apiClient = createApiClient();
