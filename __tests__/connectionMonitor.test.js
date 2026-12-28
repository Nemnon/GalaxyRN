/**
 * @format
 * Regression tests for the network connection monitor.
 *
 * Covers the "connected forever, sound never comes back" cases:
 * - waitConnection() waiters must resolve when MQTT reconnects on its own;
 * - overlapping NetInfo events must share one recovery loop instead of
 *   cancelling each other's timers;
 * - the unstable-network modal must be cleared after recovery.
 */

const mockNet = { listener: null };
jest.mock('@react-native-community/netinfo', () => ({
  __esModule: true,
  default: {
    addEventListener: jest.fn(cb => {
      mockNet.listener = cb;
      return jest.fn();
    }),
  },
}));

jest.mock('../src/libs/mqtt', () => ({
  __esModule: true,
  default: {
    mq: { connected: true },
    reconnect: jest.fn(() => Promise.resolve()),
  },
}));

const mockExitRoom = jest.fn(() => Promise.resolve());
const mockRestartRoom = jest.fn();
const mockInRoom = { isInRoom: false };
jest.mock('../src/zustand/inRoom', () => ({
  useInRoomStore: {
    getState: () => ({
      exitRoom: mockExitRoom,
      restartRoom: mockRestartRoom,
      isInRoom: mockInRoom.isInRoom,
    }),
  },
}));

const mockSetNetIsOn = jest.fn();
const mockSetMqttIsOn = jest.fn();
const mockTerminateApp = jest.fn(() => Promise.resolve());
const mockSetAppInitState = jest.fn();
const mockInitApp = jest.fn();
jest.mock('../src/zustand/inits', () => ({
  useInitsStore: {
    getState: () => ({
      setNetIsOn: mockSetNetIsOn,
      setMqttIsOn: mockSetMqttIsOn,
      terminateApp: mockTerminateApp,
      setAppInitState: mockSetAppInitState,
      initApp: mockInitApp,
    }),
  },
}));

const mockSetNetWIP = jest.fn();
jest.mock('../src/zustand/settings', () => ({
  useSettingsStore: {
    getState: () => ({ setNetWIP: mockSetNetWIP }),
  },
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

import BackgroundTimer from '../src/services/BackgroundTimer';
import mockMqtt from '../src/libs/mqtt';
import {
  addConnectionListener,
  initConnectionMonitor,
  notifyConnectionRestored,
  notifyMqttConnected,
  removeConnectionMonitor,
  waitConnection,
} from '../src/libs/connection-monitor';

const flush = async () => {
  for (let i = 0; i < 10; i++) await Promise.resolve();
};

beforeEach(() => {
  jest.useFakeTimers();
  jest.clearAllMocks();
  mockMqtt.mq = { connected: true };
  mockNet.listener = null;
  mockInRoom.isInRoom = false;
});

afterEach(() => {
  removeConnectionMonitor();
  jest.useRealTimers();
});

describe('waitConnection', () => {
  it('resolves when MQTT reconnects without a NetInfo change', async () => {
    initConnectionMonitor();
    mockMqtt.mq.connected = false;

    const pending = waitConnection();
    let resolved;
    pending.then(value => {
      resolved = value;
    });
    await flush();
    expect(resolved).toBeUndefined();

    notifyMqttConnected();
    await flush();
    expect(resolved).toBe(true);
  });
});

describe('network recovery', () => {
  it('runs one recovery loop for overlapping NetInfo events', async () => {
    initConnectionMonitor();
    // first event only initializes the current state
    await mockNet.listener({ isConnected: true, type: 'wifi' });
    BackgroundTimer.setTimeout.mockClear();

    // network drops; handler starts a recovery loop and waits for its timer
    const firstEvent = mockNet.listener({
      isConnected: false,
      type: 'wifi',
    });
    await flush();
    const timersAfterFirst = BackgroundTimer.setTimeout.mock.calls.length;
    expect(timersAfterFirst).toBe(1);

    // second event while the first recovery is still pending (e.g. wifi -> none)
    const secondEvent = mockNet.listener({
      isConnected: false,
      type: 'none',
    });
    await flush();
    expect(BackgroundTimer.setTimeout.mock.calls.length).toBe(timersAfterFirst);

    // network returns; the shared recovery loop completes and clears the modal
    const iceListener = jest.fn();
    addConnectionListener('ice', iceListener);
    mockNet.listener({ isConnected: true, type: 'wifi' });
    await flush();

    jest.advanceTimersByTime(1000);
    await flush();

    await expect(Promise.all([firstEvent, secondEvent])).resolves.toBeDefined();
    expect(iceListener).toHaveBeenCalledTimes(1);
    expect(mockSetNetWIP).toHaveBeenCalledWith(true);
    expect(mockSetNetWIP).toHaveBeenLastCalledWith(false);
  });

  it('tears the session down after a long outage', async () => {
    initConnectionMonitor();
    await mockNet.listener({ isConnected: true, type: 'wifi' });

    const pending = mockNet.listener({ isConnected: false, type: 'wifi' });
    await flush();

    for (let i = 0; i < 25; i++) {
      jest.advanceTimersByTime(1000);
      await flush();
    }
    await pending;

    expect(mockExitRoom).toHaveBeenCalledWith('no-network');
    expect(mockTerminateApp).toHaveBeenCalled();
  });

  it('keeps waiting through a long in-room outage and restarts media when back', async () => {
    initConnectionMonitor();
    mockInRoom.isInRoom = true;
    await mockNet.listener({ isConnected: true, type: 'wifi' });

    const offlineEvent = mockNet.listener({
      isConnected: false,
      type: 'wifi',
    });
    await flush();

    // 60 seconds offline: the old code gave up after 20 s and left the room.
    for (let i = 0; i < 60; i++) {
      jest.advanceTimersByTime(1000);
      await flush();
    }
    expect(mockExitRoom).not.toHaveBeenCalled();
    expect(mockTerminateApp).not.toHaveBeenCalled();
    expect(mockSetNetWIP).toHaveBeenCalledWith(true);

    const iceListener = jest.fn();
    addConnectionListener('ice', iceListener);
    mockMqtt.mq.connected = true;
    const onlineEvent = mockNet.listener({ isConnected: true, type: 'wifi' });
    await flush();
    jest.advanceTimersByTime(1000);
    await flush();

    await Promise.all([offlineEvent, onlineEvent]);
    expect(iceListener).toHaveBeenCalledTimes(1);
    expect(mockSetNetWIP).toHaveBeenLastCalledWith(false);
    expect(mockExitRoom).not.toHaveBeenCalled();
  });

  it('restarts ICE when MQTT reconnects (e.g. after a VPN IP change)', async () => {
    initConnectionMonitor();
    const iceListener = jest.fn();
    addConnectionListener('ice', iceListener);

    await notifyConnectionRestored();

    expect(iceListener).toHaveBeenCalledTimes(1);
  });
});
