# GalaxyRN: найденные ошибки и исправления (24–28.12.2026)

Версия кода: 2.9.1, исходный коммит `507cdde`.
Все правки ниже — в одном локальном коммите `716e11f` на ветке `master`.
Окружение: React Native, Android (Java 17), WebRTC `org.jitsi:webrtc:124.+`,
MQTT (`mqtt@5.15.2` с патчами), Janus (streaming / videoroom), Zustand.

Ниже каждая ошибка описана отдельно: симптом, где, причина, исправление и
код (diff). Номера тестов и проверок — в конце документа.

---

## 1. Запрос к Janus мог ждать ответа вечно

**Симптом:** потеря связи или смерть сессии Janus навсегда блокирует
трансляцию или вход в комнату. Выход и повторный вход не помогают, помогает
только закрытие приложения.

**Где:** `src/libs/janus-mqtt.js`, `transaction()`, `_cleanupTransactions()`.

**Причина:** у запроса к Janus (`join`, `attach`, `configure`, `watch` и др.) не
было таймаута. Если сообщение терялось или сессия умирала, промис не
завершался, а вместе с ним навсегда оставались флаги `shidurWIP` и
`restartWIP`. При ошибке `mqtt.send()` или неподключённой сессии промис тоже
не завершался. При закрытии сессии ожидающие запросы не отклонялись.

**Исправление:**
- таймаут 10 с на каждую транзакцию (`TRANSACTION_TIMEOUT_MS`);
- ошибка при `mqtt.send()` (undefined/reject) и при неподключённой сессии;
- при закрытии сессии все ожидающие запросы отклоняются с ошибкой;
- ответ, ошибка и таймаут снимают таймер.

```diff
--- a/src/libs/janus-mqtt.js
+++ b/src/libs/janus-mqtt.js
@@ -19,6 +19,9 @@
 const NAMESPACE = 'JanusMqtt';
 const KEEPALIVE_TIMEOUT_MS = 5 * 1000;
 const KEEPALIVE_FAILURES_TO_REPORT = 3;
+const TRANSACTION_TIMEOUT_MS = 10 * 1000;
@@ -258,12 +261,12 @@
   transaction = async (type, payload, replyType = 'ack') => {
     if (!type) {
       logger.error(NAMESPACE, 'Missing transaction type');
-      return;
+      throw new Error('Missing transaction type');
     }
     if (!(await waitConnection())) {
       logger.warn(NAMESPACE, 'Connection unavailable in transaction');
-      return;
+      throw new Error('Connection unavailable');
     }
@@ -275,6 +278,7 @@
         logger.warn(NAMESPACE, 'Janus is not connected', {
           status: 'not_connected',
           NAMESPACE,
         });
+        reject(new Error('Janus is not connected'));
         return;
       }
@@ -291,16 +295,27 @@
-        this.transactions[request.transaction] = {
+        let timer = null;
+        const entry = {
           resolve: result => {
+            if (timer) BackgroundTimer.clearTimeout(timer);
             resolve(result);
           },
           reject: error => {
+            if (timer) BackgroundTimer.clearTimeout(timer);
             reject(error);
           },
           replyType,
           request,
         };
+        this.transactions[request.transaction] = entry;
+
+        timer = BackgroundTimer.setTimeout(() => {
+          if (this.transactions[request.transaction] !== entry) return;
+          delete this.transactions[request.transaction];
+          logger.warn(NAMESPACE, 'transaction timeout', type, transactionId);
+          reject(new Error(`Janus transaction timeout: ${type}`));
+        }, TRANSACTION_TIMEOUT_MS);
@@ -308,12 +323,26 @@
-        mqtt.send(
-          JSON.stringify(request),
-          false,
-          this.txTopic,
-          this.rxTopic + '/' + this.user.id
-        );
+        Promise.resolve(
+          mqtt.send(
+            JSON.stringify(request),
+            false,
+            this.txTopic,
+            this.rxTopic + '/' + this.user.id
+          )
+        )
+          .then(result => {
+            if (result === undefined && this.transactions[transactionId] === entry) {
+              delete this.transactions[transactionId];
+              entry.reject(new Error(`Failed to send Janus transaction: ${type}`));
+            }
+          })
+          .catch(error => {
+            if (this.transactions[transactionId] === entry) {
+              delete this.transactions[transactionId];
+              entry.reject(error || new Error('Failed to send Janus transaction'));
+            }
+          });
@@ -401,28 +430,44 @@
   _cleanupTransactions = () => {
     logger.debug(NAMESPACE, '_cleanupTransactions');
     this.clearKeepAliveTimer();
+    const pending = Object.values(this.transactions || {});
     this.transactions = {};
     this.sessionId = null;
     this.isConnected = false;
+    pending.forEach(transaction => {
+      try {
+        transaction?.reject && transaction.reject(new Error('Janus session closed'));
+      } catch (e) {
+        logger.debug(NAMESPACE, '_cleanupTransactions reject error', e);
+      }
+    });
   };
```

---

## 2. Ожидание соединения не просыпалось после переподключения MQTT

**Симптом:** MQTT переподключился сам (keepalive, рестарт брокера), но
операции, которые ждали сеть (`waitConnection()`), висят вечно.

**Где:** `src/libs/connection-monitor.js`, `src/libs/mqtt.js`.

**Причина:** `waitConnection()` разрешался только по событию NetInfo
(смена сети). Событие `connect` клиента MQTT этого не делало.

**Исправление:** при `connect` клиент MQTT вызывает `notifyMqttConnected()`;
все ожидающие сразу разрешаются.

```diff
--- a/src/libs/connection-monitor.js
+++ b/src/libs/connection-monitor.js
@@ -364,6 +409,19 @@
+// Called when MQTT reconnects on its own (no NetInfo change). Without this,
+// waitConnection() callers hang forever even though the client is connected.
+export const notifyMqttConnected = () => {
+  if (waitConnectionListeners.length === 0) return;
+  logger.debug(
+    NAMESPACE,
+    'notifyMqttConnected',
+    waitConnectionListeners.length
+  );
+  const listeners = waitConnectionListeners.splice(0, waitConnectionListeners.length);
+  listeners.forEach(listener => listener(true));
+};
--- a/src/libs/mqtt.js
+++ b/src/libs/mqtt.js
@@ -15,7 +15,11 @@
-import { waitConnection } from './connection-monitor';
+import {
+  notifyConnectionRestored,
+  notifyMqttConnected,
+  waitConnection,
+} from './connection-monitor';
@@ -260,11 +268,26 @@
       this.wasConnected = true;
+      if (this.reconnectTimer) {
+        BackgroundTimer.clearTimeout(this.reconnectTimer);
+        this.reconnectTimer = null;
+      }
+      notifyMqttConnected();
       finishSpan(connectSpan, 'ok', NAMESPACE);
     });
```

---

## 3. Потеря медиа не замечалась (ICE и keepalive)

**Симптом:** звук пропал, а сеть в телефоне не менялась (слабый сигнал, потеря
пакетов, смерть сессии на сервере). Приложение ничего не восстанавливает.
Keepalive только писал предупреждения.

**Где:** `src/libs/subscriber-plugin.js`, `src/libs/publisher-plugin.js`,
`src/libs/streaming-plugin.js`, `src/libs/janus-mqtt.js`.

**Причина:** обработчики `iceconnectionstatechange` и `iceFailed` от Janus
только писали в лог.

**Исправление:**
- при ICE `failed`, `disconnected`, `closed` через 3 с запускается
  `iceRestart()` (если соединение не восстановилось само);
- `iceFailed` от Janus тоже запускает восстановление (раньше был
  закомментирован вызов `pluginHandle.iceFailed()`);
- через 8 с после рестарта ICE проверяется результат: если ICE всё ещё не
  поднялся, плагин отсоединяется и перезапускает поток/фиды;
- после 3 неудачных keepalive подряд сессия Janus считается мёртвой и
  перезапускается (`_onOffline()`);
- таймеры восстановления очищаются при `detach()`.

```diff
--- a/src/libs/janus-mqtt.js
+++ b/src/libs/janus-mqtt.js
@@ -541,8 +608,7 @@
-      //TODO: Add iceFailed to plugin handle
-      // pluginHandle.iceFailed && pluginHandle.iceFailed();
+      pluginHandle.iceFailed && pluginHandle.iceFailed();
       finishSpan(iceFailedSpan, 'ok', NAMESPACE);
@@ -345,12 +381,27 @@
       this.keepAliveFailures = (this.keepAliveFailures || 0) + 1;
-      if (this.keepAliveFailures === KEEPALIVE_FAILURES_TO_REPORT) {
-        logger.error(
-          NAMESPACE,
-          `keepAlive error x${this.keepAliveFailures}`,
-          err
-        );
+      if (this.keepAliveFailures >= KEEPALIVE_FAILURES_TO_REPORT) {
+        if (this.keepAliveFailures === KEEPALIVE_FAILURES_TO_REPORT) {
+          logger.error(
+            NAMESPACE,
+            `keepAlive error x${this.keepAliveFailures}`,
+            err
+          );
+          // Several missed keepalives in a row mean the Janus session is dead
+          // (e.g. MQTT looks connected but the session expired). Recover it:
+          // otherwise audio stays silent until the app is killed.
+          if (this.isConnected) {
+            this._onOffline();
+          }
+        } else {
+          logger.warn(
+            NAMESPACE,
+            'keepAlive error',
+            this.keepAliveFailures,
+            err?.message
+          );
+        }
       } else {
         logger.warn(
```

Пример — `subscriber-plugin.js` (в `publisher-plugin.js` и
`streaming-plugin.js` то же самое; в publisher — с `restartFeeds`, в
streaming — с `restartShidur`):

```diff
--- a/src/libs/subscriber-plugin.js
+++ b/src/libs/subscriber-plugin.js
@@ -1,4 +1,5 @@
 import { RTCPeerConnection, RTCSessionDescription } from 'react-native-webrtc';
+import BackgroundTimer from '../services/BackgroundTimer';
@@ -16,6 +17,10 @@
 const NAMESPACE = 'SubscriberPlugin';
+// Wait a bit before reacting to 'disconnected' (it often recovers by itself),
+// and check after an ICE restart that media really reconnected.
+const ICE_RECOVERY_DELAY_MS = 3000;
+const ICE_VERIFY_DELAY_MS = 8000;
@@ -27,6 +32,8 @@
     this.isDestroyed = false;
+    this.recoverTimer = null;
+    this.verifyTimer = null;
@@ -181,6 +186,63 @@
+  scheduleIceRecovery = (reason = 'ice-state') => {
+    if (this.isDestroyed || this.recoverTimer) return;
+    logger.info(NAMESPACE, 'Scheduling ICE recovery', reason);
+    this.recoverTimer = BackgroundTimer.setTimeout(() => {
+      this.recoverTimer = null;
+      if (this.isDestroyed || !this.pc) return;
+      const iceState = this.pc.iceConnectionState;
+      const connState = this.pc.connectionState;
+      if (
+        iceState === 'connected' ||
+        iceState === 'completed' ||
+        connState === 'connected'
+      ) {
+        return;
+      }
+      this.iceRestart();
+    }, ICE_RECOVERY_DELAY_MS);
+  };
+
+  clearRecoveryTimers = () => {
+    if (this.recoverTimer) {
+      BackgroundTimer.clearTimeout(this.recoverTimer);
+      this.recoverTimer = null;
+    }
+    if (this.verifyTimer) {
+      BackgroundTimer.clearTimeout(this.verifyTimer);
+      this.verifyTimer = null;
+    }
+  };
+
+  verifyIceAfterRestart = () => {
+    if (this.verifyTimer) {
+      BackgroundTimer.clearTimeout(this.verifyTimer);
+    }
+    this.verifyTimer = BackgroundTimer.setTimeout(() => {
+      this.verifyTimer = null;
+      if (this.isDestroyed || !this.pc) return;
+      const iceState = this.pc.iceConnectionState;
+      if (
+        iceState === 'failed' ||
+        iceState === 'disconnected' ||
+        iceState === 'closed'
+      ) {
+        logger.warn(NAMESPACE, 'ICE did not recover, restarting feeds', iceState);
+        this.detach();
+        useFeedsStore.getState().restartFeeds();
+      }
+    }, ICE_VERIFY_DELAY_MS);
+  };
+
   iceRestart = async () => {
@@ -222,6 +280,7 @@
       await this.configure();
       logger.info(NAMESPACE, 'ICE restart completed successfully');
       finishSpan(iceRestartSpan, 'ok', NAMESPACE);
+      this.verifyIceAfterRestart();
@@ -332,6 +393,24 @@
       const iceState = this.pc?.iceConnectionState;
       logger.info(NAMESPACE, 'ICE connection state changed:', iceState);
+      if (iceState === 'connected' || iceState === 'completed') {
+        if (this.recoverTimer) {
+          BackgroundTimer.clearTimeout(this.recoverTimer);
+          this.recoverTimer = null;
+        }
+        if (this.verifyTimer) {
+          BackgroundTimer.clearTimeout(this.verifyTimer);
+          this.verifyTimer = null;
+        }
+      } else if (
+        iceState === 'failed' ||
+        iceState === 'disconnected' ||
+        iceState === 'closed'
+      ) {
+        // No NetInfo event is needed for this: media can die while the network
+        // interface stays up. Recover without waiting for a user action.
+        this.scheduleIceRecovery(`ice-${iceState}`);
+      }
@@ -381,6 +460,7 @@
   iceFailed = () => {
     addFinishSpan(CONNECTION, 'subscriber.iceFailed', { NAMESPACE });
+    this.scheduleIceRecovery('janus-ice-failed');
   };
@@ -423,6 +503,7 @@
     addFinishSpan(CONNECTION, 'subscriber.detach', { NAMESPACE });
     this.isDestroyed = true;
+    this.clearRecoveryTimers();
```

В `publisher-plugin.js` дополнительно слушается `connectionstatechange`:
при `failed` вызывается `scheduleIceRecovery('connection-failed')`.
В `streaming-plugin.js` при ответе рестарта ICE без JSEP — `detach()` и
`restartShidur()`.

---

## 4. Гонка между закрытием приложения и повторной инициализацией

**Симптом:** после возврата сети приложение остаётся без MQTT до перезапуска.

**Где:** `src/zustand/inits.js`, `src/libs/connection-monitor.js`.

**Причина:** `terminateApp()` не ждал `abortMqtt()`. Новый `initApp()` мог
получить старый полузакрытый клиент, а старый `abortMqtt()` потом обнулял
клиент. `onNoNetwork()` не ждал `terminateApp()`.

**Исправление:**
- `terminateApp()` асинхронный и ждёт `abortMqtt()`;
- `initApp()` ждёт завершения teardown-а и отменяется по счётчику поколений
  `initGeneration`;
- `onNoNetwork()` ждёт `terminateApp()`;
- `terminateApp()` работает и во время `wip` (раньше выходил сразу).

```diff
--- a/src/zustand/inits.js
+++ b/src/zustand/inits.js
@@ -33,6 +33,15 @@
+// Generation of the current initApp() run. terminateApp() bumps it to cancel
+// an in-flight init, and initApp waits for a pending teardown to finish so the
+// new MQTT client is never built on top of a dying one.
+let initGeneration = 0;
+let terminatePromise = null;
@@ -65,25 +74,42 @@
     set({ wip: true });
+    const generation = ++initGeneration;
@@
     try {
+      if (terminatePromise) {
+        try {
+          await terminatePromise;
+        } catch (e) {
+          logger.debug(NAMESPACE, 'initApp awaiting terminateApp error', e);
+        }
+      }
+      if (generation !== initGeneration) return;
+
       logger.debug(NAMESPACE, 'startForeground');
       await GxyUIStateBridge.startForeground();
+      if (generation !== initGeneration) return;
@@
       await useMyStreamStore.getState().myInit();
+      if (generation !== initGeneration) return;
       await get().initMQTT();
+      if (generation !== initGeneration) return;
       get().setAppInitState(AppInitStates.READY);
@@
-      get().setAppInitState(AppInitStates.NOT_JOINED);
+      if (generation === initGeneration) {
+        get().setAppInitState(AppInitStates.NOT_JOINED);
+      }
@@
-  terminateApp: () => {
-    logger.debug(NAMESPACE, 'terminateApp', get().appInitState);
-    if (!(get().appInitState === AppInitStates.READY) || get().wip) return;
-
-    get().terminateServices();
-    useAudioDevicesStore.getState().abortAudioDevices();
-    GxyUIStateBridge.stopForeground();
-    useMyStreamStore.getState().myAbort();
-    get().abortMqtt();
-    useShidurStore.getState().clearPrefetchedSrvServer();
+  terminateApp: async () => {
+    logger.debug(NAMESPACE, 'terminateApp', get().appInitState, get().wip);
+    if (get().appInitState !== AppInitStates.READY && !get().wip) return;
+
+    initGeneration++;
+    const work = (async () => {
+      get().terminateServices();
+      useAudioDevicesStore.getState().abortAudioDevices();
+      GxyUIStateBridge.stopForeground();
+      useMyStreamStore.getState().myAbort();
+      await get().abortMqtt();
+      useShidurStore.getState().clearPrefetchedSrvServer();
+    })();
+    const pending = work.finally(() => {
+      if (terminatePromise === pending) terminatePromise = null;
+    });
+    terminatePromise = pending;
+    try {
+      await pending;
+    } catch (e) {
+      logger.debug(NAMESPACE, 'terminateApp error', e);
+    }
     get().setAppInitState(AppInitStates.NOT_JOINED);
   },
--- a/src/libs/connection-monitor.js
+++ b/src/libs/connection-monitor.js
@@ -209,7 +241,7 @@
   try {
-    useInitsStore.getState().terminateApp();
+    await useInitsStore.getState().terminateApp();
```

---

## 5. Несколько событий NetInfo запускали несколько циклов восстановления

**Симптом:** окно «Нестабильное соединение» может остаться на экране,
перезапуск ICE не выполняется, восстановление зависает.

**Где:** `src/libs/connection-monitor.js`.

**Причина:** при обрыве Wi-Fi приходит несколько событий подряд, каждое
запускало свой цикл ожидания. Циклы делили одну переменную `timeout` и
сбрасывали таймеры друг друга.

**Исправление:**
- цикл `waitConnectionRestart()` — один (single-flight, `restartPromise`);
- `callListeners()` — один запуск (`listenersPromise`), слушатели вызываются
  последовательно с `await`;
- `removeConnectionMonitor()` сбрасывает `restartPromise`, `listenersPromise`
  и `currentState`;
- `mqttReconnect()` не падает, если `mqtt.mq` ещё не создан.

```diff
--- a/src/libs/connection-monitor.js
+++ b/src/libs/connection-monitor.js
@@ -19,22 +19,23 @@
+  wip,
+  restartPromise,
+  listenersPromise,
+  lastMqttReconnectAt,
+  mqttReconnectStep;
@@
   disconnectedSeconds = 0;
+  currentState = null;
+  restartPromise = null;
+  listenersPromise = null;
+  lastMqttReconnectAt = 0;
+  mqttReconnectStep = 0;
@@ -136,7 +155,20 @@
-const waitConnectionRestart = async () => {
+// Single-flight: several NetInfo events can arrive during one outage (Wi-Fi
+// off, mobile data up, etc.). Concurrent recovery loops share `timeout` and
+// `disconnectedSeconds` and could clear each other's timer, leaving the
+// network-unstable modal and the restart pending forever.
+const waitConnectionRestart = () => {
+  if (!restartPromise) {
+    restartPromise = doWaitConnectionRestart().finally(() => {
+      restartPromise = null;
+    });
+  }
+  return restartPromise;
+};
+
+const doWaitConnectionRestart = async () => {
@@
-    callListeners();
+    await callListeners();
@@ -315,17 +364,57 @@
 const callListeners = async () => {
+  // Several triggers can ask for an ICE restart at the same time (NetInfo
+  // change plus MQTT reconnect). Two parallel SDP exchanges on one peer
+  // connection can break signaling, so share one run.
+  if (listenersPromise) {
+    logger.debug(NAMESPACE, 'callListeners already running, waiting');
+    return listenersPromise;
+  }
   logger.debug(NAMESPACE, 'callListeners', Object.keys(iceRestartListeners));
-  for (const key in iceRestartListeners) {
-    try {
-      logger.debug(NAMESPACE, 'calling listener', key);
-      iceRestartListeners[key]();
-    } catch (error) {
-      logger.error(NAMESPACE, 'Error in listener', key, error);
+  listenersPromise = (async () => {
+    for (const key in iceRestartListeners) {
+      try {
+        logger.debug(NAMESPACE, 'calling listener', key);
+        await iceRestartListeners[key]();
+      } catch (error) {
+        logger.error(NAMESPACE, 'Error in listener', key, error);
+      }
     }
+  })().finally(() => {
+    listenersPromise = null;
+  });
+  return listenersPromise;
+};
@@ -397,6 +486,8 @@
   BackgroundTimer.clearTimeout(timeout);
   timeout = null;
+  restartPromise = null;
+  listenersPromise = null;
 };
@@ -294,6 +339,10 @@
 const mqttReconnect = async () => {
+  if (!mqtt.mq) {
+    logger.debug(NAMESPACE, 'mqtt not initialized, skipping reconnect');
+    return;
+  }
@@ -276,9 +310,11 @@
-      if (mqtt.mq.connected) {
+      if (mqtt.mq?.connected) {
         return resolve(true);
       }
```

---

## 6. Старый `destroy()` отписывал топики новой сессии

**Симптом:** «в комнате, все на месте, звука нет» после повторного входа.

**Где:** `src/libs/janus-mqtt.js`.

**Причина:** `destroy()` ограничен таймаутом 5 с. Если старый `destroy()` не
успевал, он продолжал работать в фоне и после входа новой сессии доходил до
`_cleanupMqtt()` и отписывал `rxTopic`, `stTopic`, `rxTopic/<user>` — топики
новой сессии.

**Исправление:** учёт владельца топиков по серверу (`activeBySrv`, `Map`).
Отписаться может только текущий владелец; старая сессия снимает только свои
слушатели. Владелец ставится при `init()` и при `reconnectMqtt()`.

```diff
--- a/src/libs/janus-mqtt.js
+++ b/src/libs/janus-mqtt.js
@@ -19,6 +19,9 @@
+// Which JanusMqtt instance currently owns the MQTT topics of a given server.
+// A timed-out destroy() of an old instance can finish after a new instance has
+// already subscribed to the same topics; it must not unsubscribe them.
+const activeBySrv = new Map();
@@ -72,6 +81,7 @@
     }
 
+    activeBySrv.set(this.srv, this);
     logger.debug(NAMESPACE, 'init this.srv', this.srv);
@@ -800,6 +830,7 @@
         mqtt.mq.removeListener(this.sessionId, this.onMessage);
         mqtt.mq.on(this.sessionId, this.onMessage);
       }
+      activeBySrv.set(this.srv, this);
@@ -401,28 +452,44 @@
   _cleanupMqtt = async () => {
     logger.debug(NAMESPACE, '_cleanupMqtt');
-    try {
-      await Promise.all([
-        mqtt.exit(this.rxTopic + '/' + this.user.id),
-        mqtt.exit(this.rxTopic),
-        mqtt.exit(this.stTopic),
-      ]);
-      logger.debug(NAMESPACE, '_cleanupMqtt mqtt topics exited');
-    } catch (e) {
-      logger.error(NAMESPACE, 'Error exiting MQTT topics:', e);
+    const isOwner = activeBySrv.get(this.srv) === this;
+    if (isOwner) {
+      activeBySrv.delete(this.srv);
+      try {
+        await Promise.all([
+          mqtt.exit(this.rxTopic + '/' + this.user.id),
+          mqtt.exit(this.rxTopic),
+          mqtt.exit(this.stTopic),
+        ]);
+        logger.debug(NAMESPACE, '_cleanupMqtt mqtt topics exited');
+      } catch (e) {
+        logger.error(NAMESPACE, 'Error exiting MQTT topics:', e);
+      }
+    } else {
+      logger.debug(NAMESPACE, '_cleanupMqtt skipped unsubscribing, not owner');
     }
 
     try {
-      mqtt.mq.removeListener(this.srv, this.onMessage);
-      if (this.sessionId)
-        mqtt.mq.removeListener(this.sessionId, this.onMessage);
+      if (mqtt.mq) {
+        mqtt.mq.removeListener(this.srv, this.onMessage);
+        if (this.sessionId)
+          mqtt.mq.removeListener(this.sessionId, this.onMessage);
+      }
     } catch (e) {
       logger.error(NAMESPACE, 'Error removing MQTT listeners:', e);
     }
```

---

## 7. Ошибка MQTT 135, потеря повтора переподключения, лимит попыток

**Симптом:** пользователя выкидывает из комнаты, приложение остаётся без MQTT.

**Где:** `src/libs/mqtt.js`.

**Причина:**
- код 135 «Not authorized» не включал принудительное обновление токена
  (только 134), переподключение снова отправляло отклонённый токен;
- ошибка `kc.getValidToken()` не запускала новое переподключение
  (`reconnectPeriod: 0`, новых `close` нет);
- `close` запускал переподключение без задержки — лимит 20 попыток
  исчерпывался за секунды (`exitRoom('mqtt-max-reconnect')`).

**Исправление:**
- 135 включает `forceTokenRefresh`;
- при ошибке переподключения планируется повтор (`scheduleReconnect()`);
- задержка переподключения растёт: 1,5 с … до 30 с (степень 2, максимум 32×);
- лимит попыток убран (нужно для долгих обрывов, см. п. 11);
- таймер переподключения один, снимается при `connect` и `end()`;
- счётчик попыток сбрасывается при успешном подключении.

```diff
--- a/src/libs/mqtt.js
+++ b/src/libs/mqtt.js
@@ -24,7 +28,10 @@
 const mqttTimeout = 5 * 60;
 const mqttKeepalive = 15;
-const MAX_RECONNECT_ATTEMPTS = 20;
+// Keep reconnecting for as long as the app runs: on the road the network can
+// be gone for 30 minutes or more. The delay doubles up to the maximum.
+const RECONNECT_BACKOFF_BASE_MS = 1500;
+const RECONNECT_BACKOFF_MAX_MS = 30000;
@@ -45,6 +52,7 @@
     this.clientId = null;
+    this.reconnectTimer = null;
@@ -284,7 +311,7 @@
       logger.debug(NAMESPACE, 'mqtt on close, scheduling reconnect');
-      this.reconnect();
+      this.scheduleReconnect();
@@ -296,6 +323,9 @@
       if (data?.reasonCode === 135) {
         logger.warn(NAMESPACE, 'Not authorized', data);
+        // Same as 134: the broker rejected the token, so reconnect must
+        // refresh it instead of resending the same rejected one.
+        this.forceTokenRefresh = true;
       }
@@ -425,16 +455,7 @@
     this.reconnectAttempts += 1;
-    if (this.reconnectAttempts > MAX_RECONNECT_ATTEMPTS) {
-      logger.warn(
-        NAMESPACE,
-        'reconnect: exceeded max reconnect attempts, leaving room',
-        this.reconnectAttempts
-      );
-      this.reconnectAttempts = 0;
-      useInRoomStore.getState().exitRoom('mqtt-max-reconnect');
-      return;
-    }
+    logger.debug(NAMESPACE, 'reconnect attempt', this.reconnectAttempts);
@@ -455,14 +476,36 @@
     } catch (error) {
       logger.error(NAMESPACE, 'reconnect error', error);
       finishSpan(reconnectSpan, 'internal_error', NAMESPACE);
+      // Without a retry nothing triggers another attempt until the network
+      // changes: the client stays dead while the app looks connected.
+      this.scheduleReconnect();
     } finally {
       this.reconnecting = false;
     }
   };
 
+  scheduleReconnect = delay => {
+    if (this.reconnectTimer || !this.mq) return;
+    if (!delay) {
+      delay = Math.min(
+        RECONNECT_BACKOFF_MAX_MS,
+        RECONNECT_BACKOFF_BASE_MS *
+          Math.pow(2, Math.min(5, this.reconnectAttempts))
+      );
+    }
+    this.reconnectTimer = BackgroundTimer.setTimeout(() => {
+      this.reconnectTimer = null;
+      this.reconnect();
+    }, delay);
+  };
+
   end = async () => {
     const endSpan = addSpan(CONNECTION, 'mqtt.end');
     logger.debug(NAMESPACE, 'start of mqttend', this.mq);
+    if (this.reconnectTimer) {
+      BackgroundTimer.clearTimeout(this.reconnectTimer);
+      this.reconnectTimer = null;
+    }
```

---

## 8. `ReferenceError` после успешной публикации фидов

**Симптом:** после каждого успешного входа в видеокомнату и после публикации
запускается цикл перезапуска фидов и показывается экран «Повторить».

**Где:** `src/zustand/feeds.js`, конец `initPublisher()`.

**Причина:** строка `attempts = 0;` присваивала значение необъявленной
переменной. В строгом режиме ES-модуля это `ReferenceError`.

**Исправление:** строка удалена (в `feeds.js` счётчик `attempts` не нужен,
он есть в `inRoom.js`).

```diff
--- a/src/zustand/feeds.js
+++ b/src/zustand/feeds.js
@@ -281,7 +283,6 @@
       isGroup: false,
     });
     logger.debug(NAMESPACE, 'videoroom published', streams);
-    attempts = 0;
   },
```

---

## 9. Дополнительные мелкие исправления

| Что | Где | Почему |
| --- | --- | --- |
| `configure()` пробрасывает ошибку, `handleJsep()` ожидается, `param \|\| {}` | `subscriber-plugin.js` | ошибка настройки не глоталась; без защиты был бы `TypeError` |
| `trickle`-кандидаты не дают необработанных ошибок | `subscriber-plugin.js`, `publisher-plugin.js`, `streaming-plugin.js` | `.catch(error => logger.debug(...))` |
| `onTrack` не падает, если фид уже удалён | `feeds.js` | `if (!state.feedById[id]) return;` |
| `cleanFeeds()` защищён от параллельного запуска, сбрасывает `waitRestart` при выходе | `feeds.js` | флаг `exitWIP` не сбрасывался при ошибке |
| `restartRoom()` ограничен 45 с и всегда снимает `restartWIP` | `inRoom.js` | зависание при неподнятом входе |
| `initShidur` ограничен 15 с, `shidurWIP` снимается при ошибке | `shidur.js` | блокировка навсегда |
| Удалён мёртвый код с неопределённой функцией `get()` в `initStream` | `shidur.js` | `get()` не существует в области модуля |

```diff
--- a/src/libs/subscriber-plugin.js
+++ b/src/libs/subscriber-plugin.js
@@ -174,15 +181,16 @@
     } catch (error) {
       logger.error(NAMESPACE, 'configure failed', error);
+      throw error;
     }
-    const { json } = param;
+    const { json } = param || {};
     if (json?.jsep) {
       logger.debug(NAMESPACE, 'Got jsep: ', json.jsep);
-      this.handleJsep(json.jsep);
+      await this.handleJsep(json.jsep);
     }
     return param;
   };
@@ -306,7 +365,9 @@
       if (candidate) {
-        return this.transaction('trickle', { candidate });
+        return this.transaction('trickle', { candidate }).catch(error =>
+          logger.debug(NAMESPACE, 'trickle error', error?.message)
+        );
       }
```

```diff
--- a/src/zustand/feeds.js
+++ b/src/zustand/feeds.js
@@ -309,6 +310,8 @@
           produce(state => {
+            // The feed may already be gone after a restart/unsubscribe.
+            if (!state.feedById[id]) return;
             state.feedById[id].vOn = !!url;
```

```diff
--- a/src/zustand/shidur.js
+++ b/src/zustand/shidur.js
@@ -75,12 +93,6 @@
 const initStream = async (media, _janusStream) => {
   if (!janus) return [];
   try {
-    _janusStream.onStatus = async (srv, status) => {
-      logger.warn(NAMESPACE, 'janus status: ', status);
-      if (status === 'offline') {
-        get().restartShidur();
-      }
-    };
     await janus.attach(_janusStream);
@@ -350,11 +366,16 @@
     try {
-      await Promise.all([get().initVideoHandle(), get().initAudioHandles()]);
+      await rejectTimeoutPromise(
+        Promise.all([get().initVideoHandle(), get().initAudioHandles()]),
+        15000
+      );
       set({ shidurWIP: false });
       finishSpan(span, 'ok', NAMESPACE);
     } catch (error) {
       logger.error(NAMESPACE, 'Error during initShidur:', error);
+      // Release the WIP flag so restartShidur() is not blocked forever.
       set({ shidurWIP: false });
```

---

## 10. Смена VPN (IP и страна) останавливает трансляцию навсегда

**Симптом:** при работе через VPN сменился IP или страна — трансляция
прекращается и сама не восстанавливается. (Проверено на реальном устройстве:
восстановление работает.)

**Где:** `src/libs/mqtt.js`, `src/libs/connection-monitor.js`,
`src/libs/janus-mqtt.js`, `src/zustand/shidur.js`, `src/zustand/feeds.js`,
`src/zustand/inRoom.js`.

**Причина:**
- NetInfo при смене VPN-сервера часто не видит смену сети (тип `vpn`,
  IP туннеля тот же) — рестарт ICE не запускался;
- MQTT переподключался, но обработчик `connect` только переподписывал топики;
  старые ICE-кандидаты указывали на старый IP;
- после 3 неудач `restartShidur` и 4 неудач `restartFeeds` восстановление
  прекращалось и показывало панель «Повторить»;
- `reconnectMqtt()` у Janus не проверял, жива ли сессия Janus после простоя.

**Исправление:**
- `notifyConnectionRestored()` — при каждом переподключении MQTT после
  разрыва ICE перезапускается на всех активных соединениях;
- параллельные запросы рестарта ICE объединены (см. п. 5);
- `JanusMqtt.reconnectMqtt()` сразу шлёт keepalive: если сессия умерла — сразу
  `_onOffline()`;
- `restartShidur` и `restartFeeds` повторяют попытки сами, с задержкой
  2–30 с, без лимита (панель «Повторить» появляется после нескольких неудач
  и исчезает сама).

```diff
--- a/src/libs/mqtt.js
+++ b/src/libs/mqtt.js
@@ -260,11 +268,30 @@
       if (this.wasConnected) {
-        useShidurStore.getState().reconnectMqtt();
-        useFeedsStore.getState().reconnectMqtt();
+        // MQTT came back after a drop (VPN switch, Wi-Fi <-> mobile, long
+        // outage). Resubscribe first, then restart ICE on every active peer
+        // connection: old candidates point to the old network.
+        const resubscribe = async () => {
+          try {
+            await useShidurStore.getState().reconnectMqtt();
+          } catch (e) {
+            logger.error(NAMESPACE, 'shidur reconnectMqtt error', e);
+          }
+          try {
+            await useFeedsStore.getState().reconnectMqtt();
+          } catch (e) {
+            logger.error(NAMESPACE, 'feeds reconnectMqtt error', e);
+          }
+        };
+        resubscribe().finally(() => notifyConnectionRestored());
       }
--- a/src/libs/connection-monitor.js
+++ b/src/libs/connection-monitor.js
@@ -315,17 +364,57 @@
+// Called when MQTT reconnects after a drop (VPN switch, Wi-Fi <-> mobile,
+// long outage). The IP that the old ICE candidates use may be gone, so every
+// active peer connection gets a fresh ICE restart even when NetInfo reported
+// no network change.
+export const notifyConnectionRestored = async () => {
+  if (!iceRestartListeners) return;
+  if (Object.keys(iceRestartListeners).length === 0) return;
+  logger.info(NAMESPACE, 'notifyConnectionRestored, restarting ICE');
+  try {
+    await callListeners();
+  } catch (e) {
+    logger.error(NAMESPACE, 'Error in notifyConnectionRestored', e);
+  }
 };
--- a/src/libs/janus-mqtt.js
+++ b/src/libs/janus-mqtt.js
@@ -764,8 +830,30 @@
         mqtt.mq.removeListener(this.sessionId, this.onMessage);
         mqtt.mq.on(this.sessionId, this.onMessage);
       }
+      activeBySrv.set(this.srv, this);
     } catch (e) {
       logger.error(NAMESPACE, 'Error re-adding MQTT listeners:', e);
     }
+
+    // The MQTT link is back, but the Janus session may have expired while we
+    // were offline (long outage, VPN switch). Check it right away instead of
+    // waiting for several missed keepalives and for media to die first.
+    try {
+      await rejectTimeoutPromise(
+        this.transaction('keepalive', null, 'ack'),
+        KEEPALIVE_TIMEOUT_MS
+      );
+      this.keepAliveFailures = 0;
+      logger.debug(NAMESPACE, 'reconnectMqtt session is alive');
+    } catch (e) {
+      logger.warn(
+        NAMESPACE,
+        'reconnectMqtt: Janus session is dead, restarting',
+        e?.message || e
+      );
+      if (this.isConnected) {
+        this._onOffline();
+      }
+    }
   }
 }
--- a/src/zustand/shidur.js
+++ b/src/zustand/shidur.js
@@ -756,10 +774,10 @@
-  reconnectMqtt: () => {
+  reconnectMqtt: async () => {
     logger.debug(NAMESPACE, 'reconnectMqtt', !!janus);
     if (janus) {
-      janus.reconnectMqtt();
+      await janus.reconnectMqtt();
       logger.info(NAMESPACE, 'reconnectMqtt janus');
     }
   },
--- a/src/zustand/feeds.js
+++ b/src/zustand/feeds.js
@@ -642,7 +669,7 @@
       try {
-        janus.reconnectMqtt();
+        await janus.reconnectMqtt();
       } catch (error) {
         logger.error(NAMESPACE, 'Error reconnecting mqtt', error);
       }
```

Повторы `restartShidur` и `restartFeeds` — код в п. 11.

---

## 11. Долгий обрыв связи (до 30 минут)

**Симптом:** связь пропала надолго — приложение быстро перестаёт работать,
нужно вручную входить в комнату или перезапускать приложение.

**Где:** `src/libs/connection-monitor.js`, `src/libs/mqtt.js`,
`src/zustand/inRoom.js`, `src/zustand/feeds.js`, `src/zustand/shidur.js`.

**Причина:**
- `connection-monitor` через 20 с без сети вызывал `onNoNetwork()` (выход из
  комнаты и `terminateApp()`);
- `mqtt.js` после 20 попыток вызывал `exitRoom()` и прекращал работу;
- `restartRoom()` при ошибке входа сразу выходил из комнаты;
- переподключение MQTT запускалось каждую секунду без задержки.

**Исправление:**
- в комнате монитор ждёт сеть и MQTT без ограничения по времени
  (`&& !isInRoom()`); вне комнаты выход через 20 с сохранён;
- в комнате переподключение MQTT идёт без лимита, с интервалом 2–15 с
  (`MQTT_RECONNECT_MIN_INTERVAL_MS` / `MAX`, степень 2);
- `restartRoom()` повторяет вход сам: до 30 с задержки, таймаут входа 45 с,
  остановка при реальном выходе из комнаты (`roomExitCount`);
- `restartShidur()` и `restartFeeds()` повторяют попытки сами, задержка
  2–30 с, `restartToken` останавливает старый цикл фидов после выхода;
- таймаут `janus.init()` в `initFeeds` увеличен с 3 до 10 с.

```diff
--- a/src/libs/connection-monitor.js
+++ b/src/libs/connection-monitor.js
@@ -19,22 +19,41 @@
 const NAMESPACE = 'ConnectionMonitor';
+// Seconds without network before the app gives up and tears the session down.
+// Used only when the user is NOT in a room. In a room (broadcast or ten) the
+// app keeps trying for as long as it takes: a mobile outage on the road can
+// last 30 minutes or more.
 const MAX_CONNECTION_TIMEOUT = 20;
+// While offline, do not hammer the broker every second. The delay doubles up
+// to the maximum so a 30-minute outage does not drain the battery.
+const MQTT_RECONNECT_MIN_INTERVAL_MS = 2000;
+const MQTT_RECONNECT_MAX_INTERVAL_MS = 15000;
+const isInRoom = () => useInRoomStore.getState().isInRoom === true;
@@ -237,7 +269,7 @@
-  if (disconnectedSeconds > MAX_CONNECTION_TIMEOUT) {
+  if (disconnectedSeconds > MAX_CONNECTION_TIMEOUT && !isInRoom()) {
     throw new Error('Network disconnected');
@@ -252,7 +284,7 @@
-  if (disconnectedSeconds > MAX_CONNECTION_TIMEOUT) {
+  if (disconnectedSeconds > MAX_CONNECTION_TIMEOUT && !isInRoom()) {
     throw new Error('MQTT disconnected');
@@ -265,6 +297,8 @@
   if (mqtt.mq.connected) {
+    lastMqttReconnectAt = 0;
+    mqttReconnectStep = 0;
     return true;
@@ -276,9 +310,20 @@
       if (mqtt.mq?.connected) {
         return resolve(true);
       }
+      const now = Date.now();
+      const interval = Math.min(
+        MQTT_RECONNECT_MAX_INTERVAL_MS,
+        MQTT_RECONNECT_MIN_INTERVAL_MS *
+          Math.pow(2, Math.min(3, mqttReconnectStep))
+      );
+      if (now - lastMqttReconnectAt < interval) {
+        return resolve(monitorMqtt());
+      }
+      lastMqttReconnectAt = now;
+      mqttReconnectStep += 1;
       mqttReconnect()
--- a/src/zustand/inRoom.js
+++ b/src/zustand/inRoom.js
@@ -36,6 +36,9 @@
 let attempts = 0;
 let restartWIP = false;
 let exitWIP = false;
+// Incremented on every completed exitRoom. A background join retry stops when
+// the room is left for real.
+let roomExitCount = 0;
@@ -180,8 +183,10 @@
     finishTransaction(ROOM_SESSION, 'ok', NAMESPACE);
 
+    attempts = 0;
     exitWIP = false;
     set({ isInRoom: false });
+    roomExitCount += 1;
     useSettingsStore.setState({ isPIPMode: false });
@@ -238,12 +243,28 @@
     const _isPlay = useShidurStore.getState().isPlay;
     try {
       await get().exitRoom('restart');
-      await get().joinRoom(_isPlay);
-    } catch (error) {
-      await get().exitRoom('restart-error');
-      logger.error(NAMESPACE, 'Error restarting room', error);
+      const exitMark = roomExitCount;
+      let failures = 0;
+      // A mobile network can be gone for a long time. Keep trying to get back
+      // into the room until it works or until the room is left for real.
+      while (exitMark === roomExitCount) {
+        try {
+          // This is one automatic recovery sequence, not the user tapping the
+          // Join button again and again.
+          attempts = 0;
+          await rejectTimeoutPromise(get().joinRoom(_isPlay), 45000);
+          return;
+        } catch (error) {
+          failures++;
+          logger.error(NAMESPACE, 'Error restarting room', error, failures);
+          await sleep(
+            Math.min(30000, 3000 * Math.pow(2, Math.min(3, failures)))
+          );
+        }
+      }
+    } finally {
+      restartWIP = false;
     }
-    restartWIP = false;
   },
--- a/src/zustand/feeds.js
+++ b/src/zustand/feeds.js
@@ -8,7 +8,7 @@
-import { deepClone, rejectTimeoutPromise } from '../tools';
+import { deepClone, rejectTimeoutPromise, sleep } from '../tools';
@@ -31,6 +31,8 @@
 let restartCount = 0;
+// Bumped when the room is really left; a background restart loop stops then.
+let restartToken = 0;
@@ -127,7 +129,7 @@
-      await rejectTimeoutPromise(janus.init(), 3000);
+      await rejectTimeoutPromise(janus.init(), 10000);
@@ -498,23 +501,34 @@
     if (restartWIP || exitWIP) return;
-    if (restartCount > 3) {
-      restartCount = 0;
-      set({ waitRestart: true });
-      return;
-    }
     restartWIP = true;
+    const token = restartToken;
     try {
-      await get().cleanFeeds(true);
-      await get().initFeeds();
-      restartCount = 0;
-    } catch (error) {
-      logger.error(NAMESPACE, 'Error restarting feeds', error);
-      restartCount++;
+      while (token === restartToken) {
+        try {
+          await get().cleanFeeds(true);
+          if (token !== restartToken) break;
+          await get().initFeeds();
+          if (token !== restartToken) break;
+          restartCount = 0;
+          set({ waitRestart: false });
+          break;
+        } catch (error) {
+          logger.error(NAMESPACE, 'Error restarting feeds', error);
+          restartCount++;
+          if (restartCount > 3) {
+            // Show the retry panel, but keep trying in the background: a
+            // mobile outage can last 30 minutes and nobody should need to tap.
+            set({ waitRestart: true });
+          }
+          await sleep(
+            Math.min(30000, 2000 * Math.pow(2, Math.min(4, restartCount)))
+          );
+        }
+      }
+    } finally {
       restartWIP = false;
-      await get().restartFeeds();
     }
-    restartWIP = false;
   },
@@ -525,21 +539,34 @@
   cleanFeeds: async (isRestart = false) => {
     logger.debug(NAMESPACE, 'cleanFeeds', isRestart);
-    if (janus) {
-      logger.info(NAMESPACE, 'cleanFeeds janus');
-      try {
-        await rejectTimeoutPromise(janus.destroy(), 5000);
-      } catch (error) {
-        logger.error(NAMESPACE, 'Error destroying janus', error);
-      }
-      janus = null;
+    if (!isRestart) {
+      restartToken += 1;
     }
+    exitWIP = true;
+    try {
+      if (janus) {
+        logger.info(NAMESPACE, 'cleanFeeds janus');
+        try {
+          await rejectTimeoutPromise(janus.destroy(), 5000);
+        } catch (error) {
+          logger.error(NAMESPACE, 'Error destroying janus', error);
+        }
+        janus = null;
+      }
 
-    videoroom = null;
-    subscriber = null;
-    _subscriberJoined = false;
-    set({ feedById: {}, feedIds: [] });
-    useScreenShareStore.getState().reset(isRestart);
+      videoroom = null;
+      subscriber = null;
+      _subscriberJoined = false;
+      if (!isRestart) {
+        restartCount = 0;
+        set({ feedById: {}, feedIds: [], waitRestart: false });
+      } else {
+        set({ feedById: {}, feedIds: [] });
+      }
+      useScreenShareStore.getState().reset(isRestart);
+    } finally {
+      exitWIP = false;
+    }
   },
--- a/src/zustand/shidur.js
+++ b/src/zustand/shidur.js
@@ -46,6 +46,24 @@
 let attempts = 0;
+let retryTimer = null;
+
+const clearRetryTimer = () => {
+  if (retryTimer) {
+    BackgroundTimer.clearTimeout(retryTimer);
+    retryTimer = null;
+  }
+};
+
+// Keep retrying in the background: on a mobile network an outage can last
+// 30 minutes and the driver cannot tap anything to bring the sound back.
+const scheduleRestartRetry = delay => {
+  if (retryTimer) return;
+  retryTimer = BackgroundTimer.setTimeout(() => {
+    retryTimer = null;
+    useShidurStore.getState().restartShidur();
+  }, delay);
+};
@@ -268,6 +280,8 @@
   cleanJanus: async () => {
     const span = addSpan(ROOM_SESSION, 'shidur.cleanJanus', { NAMESPACE });
+    clearRetryTimer();
+    attempts = 0;
@@ -313,7 +327,9 @@
   prepareShidur: async (isPlay = get().isPlay) => {
     addFinishSpan(ROOM_SESSION, 'shidur.prepareShidur', { NAMESPACE });
-    set({ isPlay, cleanWIP: false, shidurWIP: false });
+    clearRetryTimer();
+    attempts = 0;
+    set({ isPlay, cleanWIP: false, shidurWIP: false, withRestart: false });
@@ -503,32 +523,30 @@
+    clearRetryTimer();
     set({ shidurWIP: true });
 
     try {
-      if (attempts > 3) {
-        logger.error(NAMESPACE, 'Failed to restart shidur', attempts);
-        attempts = 0;
-        set({ shidurWIP: false, withRestart: true });
-        return;
-      }
       const isPlay = get().isPlay;
       logger.debug(NAMESPACE, 'restartShidur', isPlay);
       await get().cleanJanus();
       set({ isPlay });
       await get().initShidur();
       attempts = 0;
+      set({ shidurWIP: false, withRestart: false });
     } catch (error) {
       attempts++;
-      set({ shidurWIP: false });
-      get().restartShidur();
       logger.error(NAMESPACE, 'Error during restartShidur:', error);
-      return;
+      // Show the retry panel after a few failures, but keep retrying by itself.
+      set({ shidurWIP: false, withRestart: attempts > 3 });
+      scheduleRestartRetry(
+        Math.min(30000, 2000 * Math.pow(2, Math.min(4, attempts)))
+      );
     }
-    set({ shidurWIP: false });
   },
 
   retryShidurAfterWait: async () => {
+    clearRetryTimer();
     set({ withRestart: false });
     await get().restartShidur();
   },
```

---

## 12. После звонка звук идёт на динамик телефона вместо Bluetooth-гарнитуры

**Симптом:** слушали трансляцию через Bluetooth-гарнитуру. Во время короткого
звонка приложение вышло из комнаты. После звонка звук пошёл на динамик
телефона.

**Где:** `AudioDeviceModule.java`, `AudioFocusManager.java`,
`src/zustand/inits.js`.

**Причина:**
- после конца звонка приложение один раз запрашивало звук и один раз выбирало
  устройство. Система ещё не отдала звук, гарнитура ещё не готова — выбор
  падал на динамик, повтора не было;
- выбранное устройство не запоминалось между выходом и входом в комнату;
- при очень коротком звонке `ON_END_CALL` мог прийти раньше, чем закончился
  выход из комнаты, и вход в комнату не происходил.

**Исправление:**
- модуль звука запоминает выбранную группу (`preferredGroupType`: гарнитура,
  Bluetooth или выбор пользователя) и восстанавливает её, когда она снова
  доступна;
- после возврата в комнату выбор повторяется через 0,4, 1,2 и 2,5 с
  (`DEVICE_REAPPLY_DELAYS_MS`, `scheduleDeviceReapply`);
- если система отказала в устройстве (`setCommunicationDevice() == false`) или
  в аудиофокусе — запрос повторяется (до 5 попыток, шаг 0,8 с × номер);
- при выходе из комнаты приложение освобождает устройство связи
  (`clearCommunicationDevice()`) и снимает таймеры;
- вход в комнату после звонка ждёт завершения выхода (`callExitPromise`).

```diff
--- a/android/app/src/main/java/com/galaxy_mobile/audioManager/AudioDeviceModule.java
+++ b/android/app/src/main/java/com/galaxy_mobile/audioManager/AudioDeviceModule.java
@@ -31,6 +33,16 @@
     private String prevGroupType = "";
+    // Group that was in use before (headset / Bluetooth / explicit user choice).
+    // Kept across room exits and phone calls so the sound comes back to the
+    // same device once it is available again.
+    private String preferredGroupType = "";
+    private boolean audioActive = false;
+    private final Handler mainHandler = new Handler(Looper.getMainLooper());
+    // Right after a phone call the system is still releasing call audio and
+    // the Bluetooth SCO link needs time to come back.
+    private static final int[] DEVICE_REAPPLY_DELAYS_MS = { 400, 1200, 2500 };
+    private Runnable reapplyRunnable = null;
@@ -58,6 +70,10 @@
     public void cleanup() {
+        audioActive = false;
+        if (reapplyRunnable != null) {
+            mainHandler.removeCallbacks(reapplyRunnable);
+        }
@@ -72,14 +88,19 @@
     public void requestAudioFocus() {
         GxyLogger.d(TAG, "requestAudioFocus()");
+        audioActive = true;
         try {
             if (audioFocusManager != null) {
                 audioFocusManager.requestAudioFocus();
             }
-            processAudioDevices(null, false);
+            processAudioDevices(null, false, true);
         } catch (Exception e) {
             GxyLogger.e(TAG, "Error requesting audio focus: " + e.getMessage(), e);
         }
+        // Re-apply the device selection a few times: after a phone call the
+        // Bluetooth headset is often not ready for audio right away and the
+        // first selection lands on the phone speaker.
+        scheduleDeviceReapply();
     }
@@ -87,6 +108,10 @@
     public void abandonAudioFocus() {
         GxyLogger.d(TAG, "abandonAudioFocus()");
+        audioActive = false;
+        if (reapplyRunnable != null) {
+            mainHandler.removeCallbacks(reapplyRunnable);
+        }
@@ -94,6 +119,38 @@
+        // Release our communication device request so a phone call (or any
+        // other app) is not affected by our routing.
+        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
+            try {
+                AudioManager audioManager = getAudioManager();
+                if (audioManager != null) {
+                    audioManager.clearCommunicationDevice();
+                    GxyLogger.d(TAG, "clearCommunicationDevice() done");
+                }
+            } catch (Exception e) {
+                GxyLogger.e(TAG, "Error clearing communication device: " + e.getMessage(), e);
+            }
+        }
+    }
+
+    private void scheduleDeviceReapply() {
+        if (!audioActive) {
+            return;
+        }
+        if (reapplyRunnable == null) {
+            reapplyRunnable = () -> {
+                if (!audioActive) {
+                    return;
+                }
+                GxyLogger.d(TAG, "reapplyAudioDevice()");
+                processAudioDevices(null, false, true);
+            };
+        }
+        mainHandler.removeCallbacks(reapplyRunnable);
+        for (int delay : DEVICE_REAPPLY_DELAYS_MS) {
+            mainHandler.postDelayed(reapplyRunnable, delay);
+        }
+    }
@@ -131,8 +188,24 @@
             if (deviceId != null) {
                 selectedDevice = findDeviceById(devices, deviceId);
             }
-
-            AudioDeviceGroup selectedGroup;
+            boolean explicitChoice = selectedDevice != null;
+
+            AudioDeviceGroup selectedGroup = null;
+
+            // When no device is given, prefer the group that was in use before
+            // (e.g. a Bluetooth headset used before a phone call) as soon as it
+            // is available again.
+            if (!explicitChoice) {
+                selectedGroup = findPreferredGroup(devices);
+                if (selectedGroup != null) {
+                    selectedDevice = AudioHelper.getDeviceByGroup(devices, selectedGroup);
+                    if (selectedDevice == null) {
+                        selectedGroup = null;
+                    } else {
+                        GxyLogger.d(TAG, "Selected preferred group: " + selectedGroup.getType());
+                    }
+                }
+            }
@@ -152,13 +225,26 @@
-            } else {
+            } else if (explicitChoice) {
                 GxyLogger.d(TAG, "Selected device by id: " + selectedDevice);
                 selectedGroup = AudioHelper.getGroupByDeviceType(selectedDevice.getType());
             }
+
+            if (explicitChoice
+                    || BLUETOOTH_GROUP.getType().equals(selectedGroup.getType())
+                    || AudioHelper.HEADPHONES_GROUP.getType().equals(selectedGroup.getType())) {
+                preferredGroupType = selectedGroup.getType();
+            }
@@ -218,6 +304,22 @@
+    private AudioDeviceGroup findPreferredGroup(AudioDeviceInfo[] devices) {
+        if (preferredGroupType == null || preferredGroupType.isEmpty()) {
+            return null;
+        }
+        for (AudioDeviceGroup group : AudioHelper.ALL_DEVICE_GROUPS) {
+            if (!group.getType().equals(preferredGroupType)) {
+                continue;
+            }
+            if (AudioHelper.getDeviceByGroup(devices, group) != null) {
+                return group;
+            }
+            return null;
+        }
+        return null;
+    }
@@ -276,7 +378,13 @@
             if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
-                audioManager.setCommunicationDevice(device);
+                boolean ok = audioManager.setCommunicationDevice(device);
+                GxyLogger.d(TAG, "setCommunicationDevice(" + device.getType() + ") result: " + ok);
+                if (!ok && audioActive) {
+                    // The system refused the device (e.g. Bluetooth SCO is not
+                    // ready right after a call). Try again shortly.
+                    scheduleDeviceReapply();
+                }
--- a/android/app/src/main/java/com/galaxy_mobile/audioManager/AudioFocusManager.java
+++ b/android/app/src/main/java/com/galaxy_mobile/audioManager/AudioFocusManager.java
@@ -15,10 +17,22 @@
     private static final int USAGE_TYPE = AudioAttributes.USAGE_VOICE_COMMUNICATION;
 
+    // A phone call that just ended may still hold audio focus for a moment.
+    private static final int MAX_FOCUS_RETRIES = 5;
     private final Context context;
     private final AudioManager audioManager;
+    private final Handler handler = new Handler(Looper.getMainLooper());
     private AudioFocusRequest audioFocusRequest;
     private boolean hasAudioFocus = false;
+    private boolean wantFocus = false;
+    private int focusRetryCount = 0;
+    private final Runnable retryRunnable = () -> {
+        if (!wantFocus || hasAudioFocus) {
+            return;
+        }
+        GxyLogger.i(TAG, "retrying requestAudioFocus, attempt " + focusRetryCount);
+        requestAudioFocusInternal();
+    };
@@ -29,6 +43,13 @@
     public boolean requestAudioFocus() {
+        wantFocus = true;
+        focusRetryCount = 0;
+        handler.removeCallbacks(retryRunnable);
+        return requestAudioFocusInternal();
+    }
+
+    private boolean requestAudioFocusInternal() {
@@ -54,14 +75,35 @@
             hasAudioFocus = (result == AudioManager.AUDIOFOCUS_REQUEST_GRANTED);
+            if (hasAudioFocus) {
+                focusRetryCount = 0;
+            } else {
+                scheduleFocusRetry();
+            }
             return hasAudioFocus;
         } catch (Exception e) {
             GxyLogger.e(TAG, "Error requesting audio focus", e);
+            scheduleFocusRetry();
             return false;
         }
     }
 
-    public void abandonAudioFocus() {   
+    private void scheduleFocusRetry() {
+        if (!wantFocus || hasAudioFocus) {
+            return;
+        }
+        if (focusRetryCount >= MAX_FOCUS_RETRIES) {
+            return;
+        }
+        focusRetryCount++;
+        handler.removeCallbacks(retryRunnable);
+        handler.postDelayed(retryRunnable, 800L * focusRetryCount);
+    }
+
+    public void abandonAudioFocus() {
+        wantFocus = false;
+        focusRetryCount = 0;
+        handler.removeCallbacks(retryRunnable);
@@ -85,6 +127,9 @@
         hasAudioFocus = focusChange == AudioManager.AUDIOFOCUS_GAIN;
+        if (hasAudioFocus) {
+            focusRetryCount = 0;
+        }
     }
--- a/src/zustand/inits.js
+++ b/src/zustand/inits.js
@@ -33,6 +33,15 @@
+// Exit started when a phone call begins. ON_END_CALL waits for it, otherwise a
+// short call would end while the room is still being closed and the app would
+// not rejoin at all.
+let callExitPromise = null;
@@ -233,11 +275,19 @@
           logger.debug(NAMESPACE, 'Processing ON_START_CALL');
           _isPlay = useShidurStore.getState().isPlay;
           logger.debug(NAMESPACE, 'ON_START_CALL exitRoom');
-          useInRoomStore.getState().exitRoom('phone-call');
+          callExitPromise = useInRoomStore.getState().exitRoom('phone-call');
           logger.debug(NAMESPACE, 'ON_START_CALL processing completed');
         } else if (data.state === 'ON_END_CALL') {
           logger.debug(NAMESPACE, 'Processing ON_END_CALL');
-          useInRoomStore.getState().safeJoinRoom(_isPlay);
+          if (callExitPromise) {
+            try {
+              await callExitPromise;
+            } catch (e) {
+              logger.error(NAMESPACE, 'Error waiting for call exit', e);
+            }
+            callExitPromise = null;
+          }
+          await useInRoomStore.getState().safeJoinRoom(_isPlay);
           logger.debug(NAMESPACE, 'ON_END_CALL processing completed');
```

---

## 13. В фоне и в PiP приложение не восстанавливает связь, трансляцию и комнату

**Симптом:** приложение свёрнуто или работает в PiP (на переднем плане
навигатор). После потери интернета связь, трансляция и комната не
восстанавливаются. На переднем плане восстановление идёт сразу.

**Где:** `.yarn/patches/whatwg-fetch-npm-3.6.20-a6f79b98c4.patch`,
`package.json` (`resolutions`), `yarn.lock`.

**Причина:**
- в фоне и в PiP React Native останавливает JS-таймеры
  (`JavaTimerManager.onHostPause`);
- `fetch` построен на `whatwg-fetch`, который завершал запрос только внутри
  `setTimeout(..., 0)` (ответ, ошибка, таймаут, отмена);
- `restartShidur`, `restartFeeds`, `restartRoom` получают сервер через
  `fetch` и ждали вечно, хотя ответ уже пришёл;
- нативные таймеры (`BackgroundTimer`) и MQTT работали, но цикл
  восстановления не мог пройти дальше запроса сервера.

**Исправление:** `whatwg-fetch` 3.6.20 пропатчен через yarn patch (`resolutions`
в `package.json`): `resolve` и `reject` вызываются прямо в обработчиках
`XMLHttpRequest`, без `setTimeout`. Остальное поведение `fetch` не изменено.

```diff
--- a/.yarn/patches/whatwg-fetch-npm-3.6.20-a6f79b98c4.patch (новый файл)
+++ b/.yarn/patches/whatwg-fetch-npm-3.6.20-a6f79b98c4.patch
@@ -557,27 +557,21 @@ (dist/fetch.umd.js)
         options.url = 'responseURL' in xhr ? xhr.responseURL : options.headers.get('X-Request-URL');
         var body = 'response' in xhr ? xhr.response : xhr.responseText;
-        setTimeout(function() {
-          resolve(new Response(body, options));
-        }, 0);
+        // GalaxyRN: resolve directly. A setTimeout(..., 0) never fires while the
+        // app is in background, so the fetch promise hung until foreground.
+        resolve(new Response(body, options));
       };
 
       xhr.onerror = function() {
-        setTimeout(function() {
-          reject(new TypeError('Network request failed'));
-        }, 0);
+        reject(new TypeError('Network request failed'));
       };
 
       xhr.ontimeout = function() {
-        setTimeout(function() {
-          reject(new TypeError('Network request timed out'));
-        }, 0);
+        reject(new TypeError('Network request timed out'));
       };
 
       xhr.onabort = function() {
-        setTimeout(function() {
-          reject(new exports.DOMException('Aborted', 'AbortError'));
-        }, 0);
+        reject(new exports.DOMException('Aborted', 'AbortError'));
       };
```

То же самое в `fetch.js` патча:

```diff
@@ -551,27 +551,21 @@ (fetch.js)
       var body = 'response' in xhr ? xhr.response : xhr.responseText
-      setTimeout(function() {
-        resolve(new Response(body, options))
-      }, 0)
+      // GalaxyRN: resolve directly. A setTimeout(..., 0) never fires while the
+      // app is in background, so the fetch promise hung until foreground.
+      resolve(new Response(body, options))
     }
 
     xhr.onerror = function() {
-      setTimeout(function() {
-        reject(new TypeError('Network request failed'))
-      }, 0)
+      reject(new TypeError('Network request failed'))
     }
 
     xhr.ontimeout = function() {
-      setTimeout(function() {
-        reject(new TypeError('Network request timed out'))
-      }, 0)
+      reject(new TypeError('Network request timed out'))
     }
 
     xhr.onabort = function() {
-      setTimeout(function() {
-        reject(new DOMException('Aborted', 'AbortError'))
-      }, 0)
+      reject(new DOMException('Aborted', 'AbortError'))
     }
```

```diff
--- a/package.json
+++ b/package.json
@@ -90,6 +90,7 @@
   "resolutions": {
     "mqtt@5.15.2": "patch:...",
     "qs@npm:~6.15.1": "^6.16.0",
-    "fast-xml-parser@npm:^4.4.1": "^5.7.0"
+    "fast-xml-parser@npm:^4.4.1": "^5.7.0",
+    "whatwg-fetch@npm:^3.0.0": "patch:whatwg-fetch@npm%3A3.6.20#~/.yarn/patches/whatwg-fetch-npm-3.6.20-a6f79b98c4.patch"
   }
 }
```

---

## 14. Тихий пропуск звука после выключения Bluetooth-наушников

**Симптом (28.12, 05:39–05:55 МСК):** наушники Redmi Buds 4 Lite отключились,
звук пропал. Приложение считало, что всё в порядке: поток активен, ошибок нет,
плеер `piid 1255` запущен (underruns 0), громкость и фокус в порядке. Звук
вернулся только после перезапуска трансляции в 05:55:20.

**Где:** `AudioDeviceManager.java`, `AudioDeviceModule.java`.

**Причина:**
- 05:39:22 наушники отключились, система перевела звонковый маршрут на
  earpiece;
- 05:42:50 пользователь выключил и в 05:42:52 снова включил Bluetooth на
  телефоне (наушники уже выключены);
- `AudioDeviceManager.handleBluetoothStateChange` на `STATE_ON` вызвал
  `startBluetoothSco()` без проверки, что гарнитура подключена;
- система записала приложению маршрут `bt_sco` с пустым адресом
  (`setCommunicationRouteForClient for pid:14547 device: bt_sco addr:`), при
  этом реальный активный маршрут был `earpiece`/`speaker`;
- `AudioDeviceModule.processAudioDevices` видел, что
  `getCommunicationDevice()` уже равен выбранному устройству (система сама
  перевела его на earpiece), и не вызывал `setCommunicationDevice()`. Маршрут
  приложения оставался на `bt_sco`, звук уходил в никуда.

**Исправление:**
- `enableBluetoothSco()` вызывает `startBluetoothSco()` только если гарнитура
  подключена: есть выход `TYPE_BLUETOOTH_SCO` или профиль HEADSET в
  `STATE_CONNECTED`; иначе — лог `No Bluetooth headset connected, skip
  startBluetoothSco()`;
- `disableBluetoothSco()` всегда вызывает `stopBluetoothSco()`, чтобы снять
  и несостоявшийся запрос SCO;
- `processAudioDevices()` для любого не-Bluetooth устройства всегда вызывает
  `setCommunicationDevice()`, даже если система уже на нём — это заменяет
  оставшийся маршрут `bt_sco` на реальное устройство.

```diff
--- a/android/app/src/main/java/com/galaxy_mobile/audioManager/AudioDeviceManager.java
+++ b/android/app/src/main/java/com/galaxy_mobile/audioManager/AudioDeviceManager.java
@@ -219,12 +219,40 @@
+    private boolean hasBluetoothHeadset() {
+        try {
+            if (audioManager != null) {
+                for (AudioDeviceInfo device : audioManager.getDevices(AudioManager.GET_DEVICES_OUTPUTS)) {
+                    if (device.getType() == AudioDeviceInfo.TYPE_BLUETOOTH_SCO) {
+                        return true;
+                    }
+                }
+            }
+            BluetoothAdapter adapter = BluetoothAdapter.getDefaultAdapter();
+            if (adapter != null && adapter.getState() == BluetoothAdapter.STATE_ON) {
+                return adapter.getProfileConnectionState(BluetoothProfile.HEADSET)
+                        == BluetoothProfile.STATE_CONNECTED;
+            }
+        } catch (Exception e) {
+            GxyLogger.e(TAG, "hasBluetoothHeadset() error", e);
+        }
+        return false;
+    }
+
     private void enableBluetoothSco() {
         SentrySpanHelper span = SentrySpanHelper.start("audio.bluetooth.enable_sco")
                 .setDescription("Enable Bluetooth SCO");
 
         try {
             if (audioManager != null) {
+                // startBluetoothSco() without a connected headset makes the system
+                // keep a bt_sco route with an empty address for this client, and
+                // the app stays silent until the route is set again.
+                if (!hasBluetoothHeadset()) {
+                    GxyLogger.d(TAG, "No Bluetooth headset connected, skip startBluetoothSco()");
+                    span.finish(SpanStatus.FAILED_PRECONDITION);
+                    return;
+                }
                 audioManager.startBluetoothSco();
             }
             span.finishOk();
@@ -240,8 +268,11 @@
 
         try {
             if (audioManager != null) {
+                // stopBluetoothSco() always: it also releases a SCO request that
+                // failed to start, otherwise the client route stays on bt_sco.
+                audioManager.stopBluetoothSco();
                 if (audioManager.isBluetoothScoOn()) {
-                    audioManager.stopBluetoothSco();
+                    audioManager.setBluetoothScoOn(false);
                 }
             }
             span.finishOk();
--- a/android/app/src/main/java/com/galaxy_mobile/audioManager/AudioDeviceModule.java
+++ b/android/app/src/main/java/com/galaxy_mobile/audioManager/AudioDeviceModule.java
@@ -225,8 +236,14 @@
             if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                 AudioDeviceInfo currentDevice = getAudioManager().getCommunicationDevice();
-                if (currentDevice == null || selectedDevice.getId() != currentDevice.getId()) {
+                // getCommunicationDevice() shows the device the system has active now,
+                // not the client route. After Bluetooth SCO the client route can stay
+                // on bt_sco with an empty address, and the sound goes silent. Set the
+                // device again for every non-Bluetooth choice to replace that route.
+                boolean nonBluetooth = !BLUETOOTH_GROUP.getType().equals(selectedGroup.getType());
+                if (force || nonBluetooth || currentDevice == null
+                        || selectedDevice.getId() != currentDevice.getId()) {
                     setAudioDevice(selectedDevice);
                 }
             } else {
```

**Проверка на устройстве (диагностическая сборка, logcat + `dumpsys audio`):**
- 06:51 (без исправления): после «наушники отключились → Bluetooth на
  телефоне выключен и включён» приложение вызвало `startBluetoothSco()` без
  наушников; маршрут стал `bt_sco`, но через 2 с вернулся на `speaker` —
  звук не пропал;
- 06:56 (только первая часть): `startBluetoothSco()` без наушников уже
  пропускается, но маршрут остался `bt_sco` с 06:56:20, так как
  `setCommunicationDevice()` не был вызван — точная копия состояния из
  05:44–05:52;
- 06:59 (полное исправление): после отключения наушников приложение выбрало
  earpiece и вызвало `setCommunicationDevice(1) result: true`; при включении
  Bluetooth — `No Bluetooth headset connected, skip startBluetoothSco()`;
  затем speaker, `setCommunicationDevice(2) result: true`, маршрут приложения
  и активный маршрут — `speaker`, плеер `piid 1407` работает. Пользователь
  подтвердил: звук был на месте.

---

## Тесты и проверки

- `yarn test` — 7 наборов, 62 теста, все прошли.
- Новые наборы:
  - `__tests__/janusMqtt.test.js` — таймаут транзакции, ошибка отправки,
    неподключённая сессия, очистка ожиданий, keepalive → offline,
    отсутствие отписки чужой сессии;
  - `__tests__/connectionMonitor.test.js` — пробуждение `waitConnection`,
    один цикл восстановления, снятие модального окна, перезапуск ICE по
    переподключению MQTT, 60 с без сети в комнате (выхода нет, после возврата
    медиа перезапускается), teardown после 20 с вне комнаты;
  - `__tests__/backgroundFetch.test.js` — при остановленных JS-таймерах
    `fetch` завершается (ответ, ошибка сети, таймаут, отмена) без `setTimeout`.
- Сборка release APK: `BUILD SUCCESSFUL`, APK установлен на телефон
  (versionName 2.9.1, `lastUpdateTime` 28.12 07:02).
- Проверено на устройстве: смена VPN/сети/стран (восстановление звука и
  потока), выключение Bluetooth-наушников (п. 14).
- Не проверялось на устройстве: долгий обрыв 30 минут (п. 11), звонок с
  Bluetooth-гарнитурой (п. 12), фон/PiP (п. 13) — для них только unit-тесты
  и сборка.

## Прочее (не баги, для сборки под Windows)

- `package.json`: `bundle:android` создаёт каталоги через Node (вместо
  `mkdir -p`), `release:android` использует `gradlew.bat` и `assembleRelease`;
- `metro.config.js`: `watchFolders` закомментирован;
- `compile.cmd` — скрипт сборки release APK (JDK 17, Android SDK,
  `SENTRY_DISABLE_AUTO_UPLOAD=true`), не входит в коммит.
