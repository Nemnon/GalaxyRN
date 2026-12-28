/**
 * @format
 * Regression tests for JanusMqtt failure handling.
 *
 * These cover the paths that used to hang the room forever after a network
 * glitch: a Janus transaction without a reply, a transaction that was never
 * sent, and a cleanup of an old session that raced with a new one.
 */

const mockWaitConnection = jest.fn(() => Promise.resolve(true));
jest.mock('../src/libs/connection-monitor', () => ({
  waitConnection: (...args) => mockWaitConnection(...args),
}));

jest.mock('../src/libs/mqtt', () => ({
  __esModule: true,
  default: {
    mq: { on: jest.fn(), removeListener: jest.fn(), connected: true },
    sub: jest.fn(() => Promise.resolve({})),
    exit: jest.fn(() => Promise.resolve({})),
    send: jest.fn(() => Promise.resolve({})),
  },
}));

const mockSendGxydbState = jest.fn();
jest.mock('../src/zustand/user', () => ({
  useUserStore: { getState: () => ({ sendGxydbState: mockSendGxydbState }) },
}));

const mockRestartRoom = jest.fn();
jest.mock('../src/zustand/inRoom', () => ({
  useInRoomStore: { getState: () => ({ restartRoom: mockRestartRoom }) },
}));

jest.mock('../src/libs/sentry/sentryHelper', () => ({
  addFinishSpan: jest.fn(),
  addSpan: jest.fn(() => ({})),
  finishSpan: jest.fn(),
  finishTransaction: jest.fn(),
  setSpanAttributes: jest.fn(),
  setTransactionAttributes: jest.fn(),
  startTransaction: jest.fn(),
}));

import { JanusMqtt } from '../src/libs/janus-mqtt';
import mockMqtt from '../src/libs/mqtt';

const user = { id: 'user-1', email: 'u@example.com' };
const flush = async () => {
  for (let i = 0; i < 10; i++) await Promise.resolve();
};

const connectedJanus = (srv = 'srv-1') => {
  const janus = new JanusMqtt(user, srv);
  janus.isConnected = true;
  janus.sessionId = 'session-1';
  return janus;
};

const initJanus = async (janus, sessionId) => {
  const initPromise = janus.init();
  await flush();
  janus.connect();
  await flush();
  const transactionId = Object.keys(janus.transactions)[0];
  expect(transactionId).toBeTruthy();
  janus.onMessage(
    JSON.stringify({
      janus: 'success',
      transaction: transactionId,
      data: { id: sessionId },
    })
  );
  await initPromise;
};

beforeEach(() => {
  jest.useFakeTimers();
  jest.clearAllMocks();
  mockWaitConnection.mockResolvedValue(true);
  mockMqtt.send.mockResolvedValue({});
  mockMqtt.mq = { on: jest.fn(), removeListener: jest.fn(), connected: true };
});

afterEach(() => {
  jest.useRealTimers();
});

describe('JanusMqtt.transaction', () => {
  it('rejects when Janus does not answer (no permanent hang)', async () => {
    const janus = connectedJanus();
    const pending = janus.transaction('message', { body: {} }, 'event');
    const assertion = expect(pending).rejects.toThrow(/timeout/i);
    await flush();
    jest.advanceTimersByTime(10000);
    await assertion;
    expect(Object.keys(janus.transactions)).toHaveLength(0);
  });

  it('rejects when the request could not be sent', async () => {
    mockMqtt.send.mockResolvedValue(undefined);
    const janus = connectedJanus();
    await expect(
      janus.transaction('message', { body: {} }, 'event')
    ).rejects.toThrow(/Failed to send/i);
    expect(Object.keys(janus.transactions)).toHaveLength(0);
  });

  it('rejects when the Janus session is not connected', async () => {
    const janus = connectedJanus();
    janus.isConnected = false;
    await expect(
      janus.transaction('message', { body: {} }, 'event')
    ).rejects.toThrow(/not connected/i);
  });

  it('rejects pending transactions on session cleanup', async () => {
    const janus = connectedJanus();
    const reject = jest.fn();
    janus.transactions = { t1: { reject, resolve: jest.fn() } };
    janus._cleanupTransactions();
    expect(reject).toHaveBeenCalled();
    expect(janus.transactions).toEqual({});
  });
});

describe('JanusMqtt.keepAlive', () => {
  it('declares the session dead after several missed keepalives', async () => {
    const janus = connectedJanus();
    janus.onOffline = jest.fn();
    janus.transaction = jest.fn(() => Promise.reject(new Error('timeout')));

    await janus.keepAlive();
    await janus.keepAlive();
    expect(janus.onOffline).not.toHaveBeenCalled();

    await janus.keepAlive();
    expect(janus.onOffline).toHaveBeenCalledTimes(1);
    expect(janus.isConnected).toBe(false);
  });
});

describe('JanusMqtt cleanup race', () => {
  it('old session cleanup does not unsubscribe topics of a new session', async () => {
    const oldJanus = new JanusMqtt(user, 'same-srv');
    await initJanus(oldJanus, 'session-old');

    const newJanus = new JanusMqtt(user, 'same-srv');
    await initJanus(newJanus, 'session-new');

    mockMqtt.exit.mockClear();
    await oldJanus._cleanupMqtt();
    expect(mockMqtt.exit).not.toHaveBeenCalled();

    await newJanus._cleanupMqtt();
    expect(mockMqtt.exit).toHaveBeenCalled();
  });
});
