package com.galaxy_mobile.audioManager;

import android.content.Context;
import android.media.AudioDeviceInfo;
import android.media.AudioManager;
import android.os.Build;
import android.os.Handler;
import android.os.Looper;
import com.galaxy_mobile.logger.GxyLogger;
import androidx.annotation.Nullable;

import com.facebook.fbreact.specs.NativeAudioDeviceModuleSpec;
import com.facebook.proguard.annotations.DoNotStrip;
import com.facebook.react.bridge.Arguments;
import com.facebook.react.bridge.ReactApplicationContext;
import com.facebook.react.bridge.ReactMethod;
import com.facebook.react.bridge.UiThreadUtil;
import com.facebook.react.bridge.WritableMap;
import com.facebook.react.module.annotations.ReactModule;
import com.galaxy_mobile.permissions.PermissionAware;

import java.util.Arrays;

import static com.galaxy_mobile.audioManager.AudioHelper.BUILTIN_EARPIECE_GROUP;
import static com.galaxy_mobile.audioManager.AudioHelper.BUILTIN_SPEAKER_GROUP;
import static com.galaxy_mobile.audioManager.AudioHelper.BLUETOOTH_GROUP;

@ReactModule(name = AudioDeviceModule.NAME)
public class AudioDeviceModule extends NativeAudioDeviceModuleSpec implements PermissionAware {
    private static final String TAG = "AudioDeviceModule";

    private final ReactApplicationContext reactContext;
    private AudioDeviceManager audioDeviceManager = null;
    private AudioFocusManager audioFocusManager = null;
    private String prevGroupType = "";
    // Group that was in use before (headset / Bluetooth / explicit user choice).
    // Kept across room exits and phone calls so the sound comes back to the
    // same device once it is available again.
    private String preferredGroupType = "";
    private boolean audioActive = false;
    private final Handler mainHandler = new Handler(Looper.getMainLooper());
    // Right after a phone call the system is still releasing call audio and
    // the Bluetooth SCO link needs time to come back.
    private static final int[] DEVICE_REAPPLY_DELAYS_MS = { 400, 1200, 2500 };
    private Runnable reapplyRunnable = null;

    public AudioDeviceModule(ReactApplicationContext reactContext) {
        super(reactContext);
        this.reactContext = reactContext;
    }

    @Override
    public void onPermissionsGranted() {
        initializeAfterPermissions();
    }

    public void initializeAfterPermissions() {
        GxyLogger.d(TAG, "initializeAfterPermissions() called");

        UpdateAudioDeviceCallback callback = () -> handleDevicesChange(null);
        UiThreadUtil.runOnUiThread(() -> {
            try {
                audioDeviceManager = new AudioDeviceManager(this.reactContext, callback);
            } catch (Exception e) {
                GxyLogger.e(TAG, "Error initializing AudioDeviceManager: " + e.getMessage(), e);
            }
        });

        audioFocusManager = new AudioFocusManager(this.reactContext);
    }

    public void cleanup() {
        audioActive = false;
        if (reapplyRunnable != null) {
            mainHandler.removeCallbacks(reapplyRunnable);
        }
        try {
            audioDeviceManager.cleanup();
            audioFocusManager.cleanup();
            GxyLogger.d(TAG, "Audio cleanup completed");
        } catch (Exception e) {
            GxyLogger.e(TAG, "Error in cleanup(): " + e.getMessage(), e);
        }
    }

    @Override
    @ReactMethod
    @DoNotStrip
    public void requestAudioFocus() {
        GxyLogger.d(TAG, "requestAudioFocus()");
        audioActive = true;
        try {
            if (audioFocusManager != null) {
                audioFocusManager.requestAudioFocus();
            }
            processAudioDevices(null, false, true);
        } catch (Exception e) {
            GxyLogger.e(TAG, "Error requesting audio focus: " + e.getMessage(), e);
        }
        // Re-apply the device selection a few times: after a phone call the
        // Bluetooth headset is often not ready for audio right away and the
        // first selection lands on the phone speaker.
        scheduleDeviceReapply();
    }

    @Override
    @ReactMethod
    @DoNotStrip
    public void abandonAudioFocus() {
        GxyLogger.d(TAG, "abandonAudioFocus()");
        audioActive = false;
        if (reapplyRunnable != null) {
            mainHandler.removeCallbacks(reapplyRunnable);
        }
        try {
            if (audioFocusManager != null) {
                audioFocusManager.abandonAudioFocus();
            }
        } catch (Exception e) {
            GxyLogger.e(TAG, "Error abandoning audio focus: " + e.getMessage(), e);
        }
        // Release our communication device request so a phone call (or any
        // other app) is not affected by our routing.
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            try {
                AudioManager audioManager = getAudioManager();
                if (audioManager != null) {
                    audioManager.clearCommunicationDevice();
                    GxyLogger.d(TAG, "clearCommunicationDevice() done");
                }
            } catch (Exception e) {
                GxyLogger.e(TAG, "Error clearing communication device: " + e.getMessage(), e);
            }
        }
    }

    private void scheduleDeviceReapply() {
        if (!audioActive) {
            return;
        }
        if (reapplyRunnable == null) {
            reapplyRunnable = () -> {
                if (!audioActive) {
                    return;
                }
                GxyLogger.d(TAG, "reapplyAudioDevice()");
                processAudioDevices(null, false, true);
            };
        }
        mainHandler.removeCallbacks(reapplyRunnable);
        for (int delay : DEVICE_REAPPLY_DELAYS_MS) {
            mainHandler.postDelayed(reapplyRunnable, delay);
        }
    }

    @Override
    @ReactMethod
    @DoNotStrip
    public void initAudioDevices() {
        GxyLogger.d(TAG, "initAudioDevices() on thread: " + Thread.currentThread().getName());
        processAudioDevices(null, true, false);
    }

    @Override
    @ReactMethod
    @DoNotStrip
    public void handleDevicesChange(@Nullable Double deviceId) {
        Integer intDeviceId = deviceId == null ? null : deviceId.intValue();
        GxyLogger.d(TAG,
                "handleDevicesChange() deviceId: " + intDeviceId + " on thread: " + Thread.currentThread().getName());
        processAudioDevices(intDeviceId, false, false);
    }

    private void processAudioDevices(Integer deviceId, boolean isInitialize, boolean force) {
        GxyLogger.d(TAG, "processAudioDevices() deviceId: " + deviceId);
        try {
            AudioManager audioManager = getAudioManager();
            if (audioManager == null)
                return;

            AudioDeviceInfo[] devices = getAvailableAudioDevices(audioManager);
            if (devices == null || devices.length == 0) {
                GxyLogger.w(TAG, "No audio devices found");
                return;
            }

            AudioDeviceInfo selectedDevice = null;
            if (deviceId != null) {
                selectedDevice = findDeviceById(devices, deviceId);
            }
            boolean explicitChoice = selectedDevice != null;

            AudioDeviceGroup selectedGroup = null;

            // When no device is given, prefer the group that was in use before
            // (e.g. a Bluetooth headset used before a phone call) as soon as it
            // is available again.
            if (!explicitChoice) {
                selectedGroup = findPreferredGroup(devices);
                if (selectedGroup != null) {
                    selectedDevice = AudioHelper.getDeviceByGroup(devices, selectedGroup);
                    if (selectedDevice == null) {
                        selectedGroup = null;
                    } else {
                        GxyLogger.d(TAG, "Selected preferred group: " + selectedGroup.getType());
                    }
                }
            }

            // If no device found by ID, select default
            if (selectedDevice == null) {
                selectedGroup = selectDefaultGroup(devices);
                // If the previous group type is Bluetooth, select the built-in earpiece group
                if (prevGroupType.equals(BLUETOOTH_GROUP.getType())
                        && selectedGroup.getType().equals(BUILTIN_SPEAKER_GROUP.getType())) {
                    selectedGroup = BUILTIN_EARPIECE_GROUP;
                } else if (selectedGroup.getType().equals(BUILTIN_EARPIECE_GROUP.getType())
                        && isInitialize) {
                    // If the default device is a built-in earpiece and the module is initialized,
                    // select the speaker
                    selectedGroup = BUILTIN_SPEAKER_GROUP;
                }
                GxyLogger.d(TAG, "Selected default group: " + selectedGroup.getType());

                selectedDevice = AudioHelper.getDeviceByGroup(devices, selectedGroup);

                GxyLogger.d(TAG, "Selected default device: " + selectedDevice);
            } else if (explicitChoice) {
                GxyLogger.d(TAG, "Selected device by id: " + selectedDevice);
                selectedGroup = AudioHelper.getGroupByDeviceType(selectedDevice.getType());
            }

            if (explicitChoice
                    || BLUETOOTH_GROUP.getType().equals(selectedGroup.getType())
                    || AudioHelper.HEADPHONES_GROUP.getType().equals(selectedGroup.getType())) {
                preferredGroupType = selectedGroup.getType();
            }

            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                AudioDeviceInfo currentDevice = getAudioManager().getCommunicationDevice();
                // getCommunicationDevice() shows the device the system has active now,
                // not the client route. After Bluetooth SCO the client route can stay
                // on bt_sco with an empty address, and the sound goes silent. Set the
                // device again for every non-Bluetooth choice to replace that route.
                boolean nonBluetooth = !BLUETOOTH_GROUP.getType().equals(selectedGroup.getType());
                if (force || nonBluetooth || currentDevice == null
                        || selectedDevice.getId() != currentDevice.getId()) {
                    setAudioDevice(selectedDevice);
                }
            } else {
                setAudioDevice(selectedDevice);
            }

            WritableMap data = Arguments.createMap();
            for (AudioDeviceInfo device : devices) {
                AudioDeviceGroup group = AudioHelper.getGroupByDeviceType(device.getType());
                WritableMap deviceMap = Arguments.createMap();
                deviceMap.putString("type", group.getType());
                deviceMap.putString("priority", String.valueOf(group.getPriority()));
                deviceMap.putInt("id", device.getId());
                deviceMap.putBoolean("active", device.getId() == selectedDevice.getId());
                data.putMap(group.getType(), deviceMap);
                GxyLogger.d(TAG, "Device type: " + device.getType());
            }

            GxyLogger.d(TAG, "sendDeviceUpdateToClient() result: " + data);
            prevGroupType = selectedGroup.getType();
            GxyLogger.d(TAG, "prevGroupType updated: " + prevGroupType);

            if (mEventEmitterCallback != null) {
                try {
                    emitUpdateAudioDevice(data);
                } catch (Exception e) {
                    GxyLogger.e(TAG, "Error sending event to client: " + e.getMessage(), e);
                }
            } else {
                GxyLogger.d(TAG, "No JS listener registered for updateAudioDevice yet, skipping emit");
            }
        } catch (Exception e) {
            GxyLogger.e(TAG, "Error processing audio devices: " + e.getMessage(), e);
        }
    }

    private AudioManager getAudioManager() {
        AudioManager audioManager = ((AudioManager) this.reactContext.getSystemService(Context.AUDIO_SERVICE));
        if (audioManager == null) {
            GxyLogger.e(TAG, "Could not get AudioManager service");
        }
        return audioManager;
    }

    private AudioDeviceInfo[] getAvailableAudioDevices(AudioManager audioManager) {
        AudioDeviceInfo[] result = null;
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            result = audioManager.getAvailableCommunicationDevices().toArray(new AudioDeviceInfo[0]);
        } else {
            result = audioManager.getDevices(AudioManager.GET_DEVICES_OUTPUTS);
        }
        return Arrays.stream(result)
                .filter(device -> device.getType() != AudioDeviceInfo.TYPE_TELEPHONY)
                // Drop types we have no group for (e.g. TYPE_REMOTE_SUBMIX, TYPE_DOCK on the
                // pre-S getDevices() path) - otherwise they'd be reported to JS as "earpiece".
                .filter(device -> AudioHelper.isSupportedType(device.getType()))
                .toArray(AudioDeviceInfo[]::new);
    }

    private AudioDeviceGroup findPreferredGroup(AudioDeviceInfo[] devices) {
        if (preferredGroupType == null || preferredGroupType.isEmpty()) {
            return null;
        }
        for (AudioDeviceGroup group : AudioHelper.ALL_DEVICE_GROUPS) {
            if (!group.getType().equals(preferredGroupType)) {
                continue;
            }
            if (AudioHelper.getDeviceByGroup(devices, group) != null) {
                return group;
            }
            return null;
        }
        return null;
    }

    private AudioDeviceGroup selectDefaultGroup(AudioDeviceInfo[] devices) {
        AudioDeviceGroup result = BUILTIN_EARPIECE_GROUP;
        try {
            for (AudioDeviceInfo device : devices) {
                AudioDeviceGroup group = AudioHelper.getGroupByDeviceType(device.getType());
                if (group.getPriority() > result.getPriority()) {
                    result = group;
                }
            }
            if (!result.getType().equals(BLUETOOTH_GROUP.getType())) {
                return result;
            }

            return result;
        } catch (Exception e) {
            GxyLogger.e(TAG, "Error selecting default group: " + e.getMessage(), e);
            return BUILTIN_EARPIECE_GROUP;
        }
    }

    private AudioDeviceInfo findDeviceById(AudioDeviceInfo[] devices, Integer deviceId) {
        AudioDeviceInfo selected = null;
        if (deviceId != null) {
            for (AudioDeviceInfo device : devices) {
                if (deviceId == device.getId()) {
                    selected = device;
                    break;
                }
            }
        }

        return selected;
    }

    private AudioDeviceInfo findDeviceByType(AudioDeviceInfo[] devices, int deviceType) {
        for (AudioDeviceInfo device : devices) {
            if (device.getType() == deviceType) {
                return device;
            }
        }
        return null;
    }

    private void setAudioDevice(AudioDeviceInfo device) {
        try {
            GxyLogger.d(TAG, "setAudioDevice() device: " + device);
            if (device == null) {
                GxyLogger.e(TAG, "Cannot set null audio device");
                return;
            }

            AudioManager audioManager = getAudioManager();
            if (audioManager == null)
                return;

            AudioModeKeeper.enterCommunication(audioManager);

            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                boolean ok = audioManager.setCommunicationDevice(device);
                GxyLogger.d(TAG, "setCommunicationDevice(" + device.getType() + ") result: " + ok);
                if (!ok && audioActive) {
                    // The system refused the device (e.g. Bluetooth SCO is not
                    // ready right after a call). Try again shortly.
                    scheduleDeviceReapply();
                }
            } else {
                setAudioDeviceOld(audioManager, device);
            }
            GxyLogger.d(TAG, "setAudioDevice() after setCommunicationDevice()");
        } catch (Exception e) {
            GxyLogger.e(TAG, "Error setting audio device: " + e.getMessage(), e);
        }
    }

    private void setAudioDeviceOld(AudioManager audioManager, AudioDeviceInfo device) {
        try {
            AudioDeviceGroup group = AudioHelper.getGroupByDeviceType(device.getType());
            GxyLogger.d(TAG, "setAudioDeviceOld() device group: " + group.getType());

            if (group.getType().equals(BLUETOOTH_GROUP.getType())) {
                GxyLogger.d(TAG, "Setting audio to Bluetooth");
                audioManager.startBluetoothSco();
                audioManager.setBluetoothScoOn(true);
                audioManager.setSpeakerphoneOn(false);
            } else if (group.getType().equals(BUILTIN_SPEAKER_GROUP.getType())) {
                GxyLogger.d(TAG, "Setting audio to Speaker");
                audioManager.stopBluetoothSco();
                audioManager.setBluetoothScoOn(false);
                audioManager.setSpeakerphoneOn(true);
            } else { // Earpiece, wired headset etc.
                GxyLogger.d(TAG, "Setting audio to Earpiece/other");
                audioManager.stopBluetoothSco();
                audioManager.setBluetoothScoOn(false);
                audioManager.setSpeakerphoneOn(false);
            }
        } catch (Exception e) {
            GxyLogger.e(TAG, "Error in setAudioDeviceOld: " + e.getMessage(), e);
        }
    }
}
