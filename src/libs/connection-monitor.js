import NetInfo from '@react-native-community/netinfo';
import BackgroundTimer from '../services/BackgroundTimer';
import logger from '../services/logger';
import { rejectTimeoutPromise, sleep } from '../tools';
import { useInRoomStore } from '../zustand/inRoom';
import { AppInitStates, useInitsStore } from '../zustand/inits';
import { useSettingsStore } from '../zustand/settings';
import mqtt from './mqtt';
import { CONNECTION } from './sentry/constants';
import {
  addFinishSpan,
  addSpan,
  finishSpan,
  finishTransaction,
  startTransaction,
} from './sentry/sentryHelper';

export const NET_INFO_STATE_CONNECTED = 'CONNECTED';
export const NET_INFO_STATE_DISCONNECTED = 'DISCONNECTED';

const NAMESPACE = 'ConnectionMonitor';
// Seconds without network before the app gives up and tears the session down.
// Used only when the user is NOT in a room. In a room (broadcast or ten) the
// app keeps trying for as long as it takes: a mobile outage on the road can
// last 30 minutes or more.
const MAX_CONNECTION_TIMEOUT = 20;
// While offline, do not hammer the broker every second. The delay doubles up
// to the maximum so a 30-minute outage does not drain the battery.
const MQTT_RECONNECT_MIN_INTERVAL_MS = 2000;
const MQTT_RECONNECT_MAX_INTERVAL_MS = 15000;

let netInfoUnsubscribe,
  iceRestartListeners,
  timeout,
  currentState,
  disconnectedSeconds,
  wip,
  restartPromise,
  listenersPromise,
  lastMqttReconnectAt,
  mqttReconnectStep;
const waitConnectionListeners = [];

const isInRoom = () => useInRoomStore.getState().isInRoom === true;

export const initConnectionMonitor = () => {
  logger.debug(NAMESPACE, 'initConnectionMonitor');
  iceRestartListeners = {};
  netInfoUnsubscribe = null;
  timeout = null;
  disconnectedSeconds = 0;
  currentState = null;
  restartPromise = null;
  listenersPromise = null;
  lastMqttReconnectAt = 0;
  mqttReconnectStep = 0;

  startTransaction(CONNECTION, 'Connection Monitor', 'connection.monitor');

  netInfoUnsubscribe = NetInfo.addEventListener(async state => {
    const networkStateSpan = addSpan(
      CONNECTION,
      'connectionMonitor.networkState',
      {
        netConnected: isNetConnected(state),
        type: state.type,
      }
    );

    wip = true;
    logger.debug(NAMESPACE, 'Network state:', state);

    if (!currentState) {
      currentState = state;
      logger.debug(NAMESPACE, 'First network state');
      useInitsStore.getState().setNetIsOn(isNetConnected(state));
      finishSpan(networkStateSpan, 'ok', NAMESPACE);
      return;
    }

    if (!isNetConnected(state)) {
      currentState = state;
      logger.info(NAMESPACE, 'Network disconnected', state.type);
      await waitConnectionRestart();

      if (!isNetConnected()) {
        onNoNetwork();
        finishSpan(networkStateSpan, 'net_error', NAMESPACE);
      }
      finishSpan(networkStateSpan, 'ok', NAMESPACE);
      wip = false;
      return;
    }

    const isSame = isSameNetwork(state);
    logger.debug(NAMESPACE, 'isSameNetwork', isSame);
    if (!isSame) {
      logger.info(
        NAMESPACE,
        `Network changed: ${currentState.type} -> ${state.type}`
      );
    }
    currentState = state;
    if (!isSame) {
      await waitConnectionRestart();

      if (!isNetConnected()) {
        onNoNetwork();
        finishSpan(networkStateSpan, 'net_error', NAMESPACE);
        wip = false;
        return;
      }
    }

    logger.debug(NAMESPACE, 'Network connected', state, currentState);
    useInitsStore.getState().setMqttIsOn(mqtt.mq?.connected);
    disconnectedSeconds = 0;
    finishSpan(networkStateSpan, 'ok', NAMESPACE);
    wip = false;
  });
};

const isSameNetwork = newState => {
  if (newState.isConnected !== currentState.isConnected) {
    return false;
  }

  if (currentState.type !== newState.type) {
    logger.debug(
      NAMESPACE,
      `Network type changed: ${currentState.type} -> ${newState.type}`
    );
    return false;
  }

  const currentIp = currentState.details?.ipAddress;
  const newIp = newState?.details?.ipAddress;

  if (!currentIp && !newIp) {
    logger.debug(NAMESPACE, 'Both states have no IP address');
    return true;
  }

  if (!currentIp || !newIp) {
    logger.debug(NAMESPACE, `IP address changed: ${!!currentIp} -> ${!!newIp}`);
    return false;
  }

  const currentIps = Array.isArray(currentIp) ? currentIp : [currentIp];
  const newIps = Array.isArray(newIp) ? newIp : [newIp];

  const hasCommonIp = currentIps.some(ip => newIps.includes(ip));

  logger.debug(NAMESPACE, `hasCommonIp: ${hasCommonIp}`);
  return hasCommonIp;
};

// Single-flight: several NetInfo events can arrive during one outage (Wi-Fi
// off, mobile data up, etc.). Concurrent recovery loops share `timeout` and
// `disconnectedSeconds` and could clear each other's timer, leaving the
// network-unstable modal and the restart pending forever.
const waitConnectionRestart = () => {
  if (!restartPromise) {
    restartPromise = doWaitConnectionRestart().finally(() => {
      restartPromise = null;
    });
  }
  return restartPromise;
};

const doWaitConnectionRestart = async () => {
  const restartSpan = addSpan(
    CONNECTION,
    'connectionMonitor.waitConnectionRestart'
  );
  logger.debug(NAMESPACE, 'waitICERestart');
  const connected = await waitAndRestart();
  callWaitConnectionListeners(connected);
  if (!connected) {
    finishSpan(restartSpan, 'internal_error', NAMESPACE);
    return;
  }

  try {
    await callListeners();
    finishSpan(restartSpan, 'ok', NAMESPACE);
  } catch (e) {
    logger.error(NAMESPACE, 'Error calling iceRestartListeners', e);
    finishSpan(restartSpan, 'internal_error', NAMESPACE);
    useInRoomStore.getState().restartRoom();
  }
};

export const waitAndRestart = async () => {
  const span = addSpan(CONNECTION, 'connectionMonitor.waitAndRestart');
  logger.debug(NAMESPACE, 'waitAndRestart');
  useSettingsStore.getState().setNetWIP(true);

  try {
    await monitorNetInfo();
    logger.debug(NAMESPACE, 'monitorNetInfo success');
  } catch (e) {
    logger.error(NAMESPACE, 'Error in monitorNetInfo', e);
    finishSpan(span, 'net_error', NAMESPACE);
    await onNoNetwork();
    return false;
  }

  useInitsStore.getState().setNetIsOn(true);

  try {
    await monitorMqtt();
    logger.debug(NAMESPACE, 'monitorMqtt success');
  } catch (e) {
    logger.error(NAMESPACE, 'Error in monitorMqtt', e);
    finishSpan(span, 'mqtt_error', NAMESPACE);
    await onNoNetwork();
    return false;
  }

  disconnectedSeconds = 0;
  useSettingsStore.getState().setNetWIP(false);
  finishSpan(span, 'ok', NAMESPACE);
  return true;
};

const onNoNetwork = async () => {
  logger.info(NAMESPACE, 'onNoNetwork', {
    disconnectedSeconds,
    netConnected: isNetConnected(),
    mqttConnected: mqtt.mq?.connected,
  });

  try {
    await rejectTimeoutPromise(
      useInRoomStore.getState().exitRoom('no-network'),
      5000
    );
  } catch (e) {
    logger.error(NAMESPACE, 'Error in exitRoom', e);
  }

  try {
    await useInitsStore.getState().terminateApp();
    // terminateApp() always lands on NOT_JOINED; mark this specific teardown as
    // DISCONNECTED so setNetIsOn's reconnect check re-triggers initApp() once
    // network actually comes back (see zustand/inits.js setNetIsOn).
    useInitsStore.getState().setAppInitState(AppInitStates.DISCONNECTED);
  } catch (e) {
    logger.debug(NAMESPACE, 'Error in terminateApp', e);
  }

  const _netIsOn = isNetConnected();
  useInitsStore.getState().setMqttIsOn(false);
  useSettingsStore.getState().setNetWIP(false);
  useInitsStore.getState().setNetIsOn(_netIsOn);
  wip = false;

};

const monitorNetInfo = async () => {
  logger.debug(NAMESPACE, 'monitorNetInfo');
  BackgroundTimer.clearTimeout(timeout);

  disconnectedSeconds++;

  if (isNetConnected()) {
    return true;
  }

  logger.debug(NAMESPACE, 'monitorNetInfo run timeout', disconnectedSeconds);
  if (disconnectedSeconds > MAX_CONNECTION_TIMEOUT && !isInRoom()) {
    throw new Error('Network disconnected');
  }
  return new Promise(resolve => {
    timeout = BackgroundTimer.setTimeout(() => {
      logger.debug(NAMESPACE, 'monitorNetInfo timeout');
      resolve(monitorNetInfo());
    }, 1000);
  });
};

const monitorMqtt = async () => {
  logger.debug(NAMESPACE, 'monitorMqtt');
  BackgroundTimer.clearTimeout(timeout);

  if (disconnectedSeconds > MAX_CONNECTION_TIMEOUT && !isInRoom()) {
    throw new Error('MQTT disconnected');
  }
  disconnectedSeconds++;

  if (!mqtt.mq) {
    logger.debug(NAMESPACE, 'MQTT not initialized, setting timeout');
    await sleep(1000);
    return await monitorMqtt();
  }

  logger.debug(NAMESPACE, 'MQTT connected', mqtt.mq.connected);
  if (mqtt.mq.connected) {
    lastMqttReconnectAt = 0;
    mqttReconnectStep = 0;
    return true;
  }
  logger.debug(
    NAMESPACE,
    'monitorMqtt run timeout promise',
    disconnectedSeconds
  );
  return new Promise(resolve => {
    logger.debug(NAMESPACE, 'monitorMqtt run timeout', mqtt.mq?.connected);
    timeout = BackgroundTimer.setTimeout(() => {
      logger.debug(NAMESPACE, 'monitorMqtt timeout', mqtt.mq?.connected);
      if (mqtt.mq?.connected) {
        return resolve(true);
      }
      const now = Date.now();
      const interval = Math.min(
        MQTT_RECONNECT_MAX_INTERVAL_MS,
        MQTT_RECONNECT_MIN_INTERVAL_MS *
          Math.pow(2, Math.min(3, mqttReconnectStep))
      );
      if (now - lastMqttReconnectAt < interval) {
        return resolve(monitorMqtt());
      }
      lastMqttReconnectAt = now;
      mqttReconnectStep += 1;
      mqttReconnect()
        .catch(e => {
          logger.error(NAMESPACE, 'mqtt reconnect error', e);
        })
        .then(() => {
          logger.debug(NAMESPACE, 'mqtt reconnect done', disconnectedSeconds);
        })
        .finally(() => {
          resolve(monitorMqtt());
        });
    }, 1000);
  });
};

const mqttReconnect = async () => {
  if (!mqtt.mq) {
    logger.debug(NAMESPACE, 'mqtt not initialized, skipping reconnect');
    return;
  }
  if (mqtt.mq.connected) {
    logger.debug(NAMESPACE, 'mqtt already connected, skipping reconnect');
    return true;
  }

  if (mqtt.mq.reconnecting) {
    logger.debug(NAMESPACE, 'mqtt reconnect already in progress, skipping');
    return;
  }

  logger.debug(NAMESPACE, 'mqtt reconnect triggered');

  try {
    await mqtt.reconnect();
  } catch (e) {
    logger.error(NAMESPACE, 'mqtt reconnect error', e);
    throw e;
  }
};

const callListeners = async () => {
  // Several triggers can ask for an ICE restart at the same time (NetInfo
  // change plus MQTT reconnect). Two parallel SDP exchanges on one peer
  // connection can break signaling, so share one run.
  if (listenersPromise) {
    logger.debug(NAMESPACE, 'callListeners already running, waiting');
    return listenersPromise;
  }
  logger.debug(NAMESPACE, 'callListeners', Object.keys(iceRestartListeners));
  listenersPromise = (async () => {
    for (const key in iceRestartListeners) {
      try {
        logger.debug(NAMESPACE, 'calling listener', key);
        await iceRestartListeners[key]();
      } catch (error) {
        logger.error(NAMESPACE, 'Error in listener', key, error);
      }
    }
  })().finally(() => {
    listenersPromise = null;
  });
  return listenersPromise;
};

// Called when MQTT reconnects after a drop (VPN switch, Wi-Fi <-> mobile,
// long outage). The IP that the old ICE candidates use may be gone, so every
// active peer connection gets a fresh ICE restart even when NetInfo reported
// no network change.
export const notifyConnectionRestored = async () => {
  if (!iceRestartListeners) return;
  if (Object.keys(iceRestartListeners).length === 0) return;
  logger.info(NAMESPACE, 'notifyConnectionRestored, restarting ICE');
  try {
    await callListeners();
  } catch (e) {
    logger.error(NAMESPACE, 'Error in notifyConnectionRestored', e);
  }
};

// Called when MQTT reconnects on its own (no NetInfo change). Without this,
// waitConnection() callers hang forever even though the client is connected.
export const notifyMqttConnected = () => {
  if (waitConnectionListeners.length === 0) return;
  logger.debug(
    NAMESPACE,
    'notifyMqttConnected',
    waitConnectionListeners.length
  );
  const listeners = waitConnectionListeners.splice(0, waitConnectionListeners.length);
  listeners.forEach(listener => listener(true));
};

export const waitConnection = async () => {
  if (isNetConnected() && mqtt.mq?.connected) {
    return true;
  }
  logger.debug(
    NAMESPACE,
    'waitConnection not connected, waiting for connection'
  );
  return new Promise(resolve => {
    waitConnectionListeners.push(connected => {
      logger.debug(NAMESPACE, 'waitConnection listener', connected);
      if (!connected) {
        const netConnected = isNetConnected();
        logger.debug(NAMESPACE, 'called waitConnection: ', netConnected);

        addFinishSpan(CONNECTION, 'connectionMonitor.waitConnection', {
          netConnected,
          mqttConnected: mqtt.mq?.connected,
          NAMESPACE,
        });
      }
      resolve(connected);
    });
  });
};

const callWaitConnectionListeners = connected => {
  logger.debug(NAMESPACE, 'callWaitConnectionListeners', connected);

  if (!connected) {
    clearWaitConnectionListeners();
    return;
  }

  if (disconnectedSeconds < MAX_CONNECTION_TIMEOUT - 1) {
    waitConnectionListeners.forEach(listener => listener(true));
  } else {
    waitConnectionListeners.forEach(listener => listener(false));
  }
  waitConnectionListeners.length = 0;
};

export const addConnectionListener = (key, listener) => {
  logger.debug(NAMESPACE, 'addListener', key);
  iceRestartListeners[key] = listener;
};

export const removeConnectionListener = key => {
  logger.debug(NAMESPACE, 'removeListener', key);
  if (iceRestartListeners[key]) {
    delete iceRestartListeners[key];
  }
};

export const clearWaitConnectionListeners = () => {
  logger.debug(NAMESPACE, 'clearWaitConnectionListeners');
  waitConnectionListeners.forEach(resolve => resolve(false));
  waitConnectionListeners.length = 0;
};

export const removeConnectionMonitor = () => {
  finishTransaction(CONNECTION, 'ok', NAMESPACE);

  iceRestartListeners = {};
  clearWaitConnectionListeners();
  if (netInfoUnsubscribe) {
    netInfoUnsubscribe();
    netInfoUnsubscribe = null;
  }
  BackgroundTimer.clearTimeout(timeout);
  timeout = null;
  restartPromise = null;
  listenersPromise = null;
};

const isNetConnected = (state = currentState) => {
  if (!state) {
    return false;
  }

  return state.isConnected;
};
